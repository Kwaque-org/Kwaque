// The engine at its scale points: its fitting, a start over the largest catalog
// its lease allows, and reads on the budgets a broker plans. Their stores are a
// few hundred segments, which a test of its own holds in memory.
#include "src/base/units.h"
#include "src/broker/storage_plan.h"
#include "src/bytes/allocation_profile.h"
#include "src/config/bootstrap_config.h"
#include "src/resource/resource_config.h"
#include "src/resource/workload_class.h"
#include "src/runtime/testing/allocation_failures.h"
#include "src/simulation/fake_file.h"
#include "src/simulation/fake_file_test_support.h"
#include "src/simulation/tests/local_store_fixture.h"
#include "src/simulation/virtual_time.h"
#include "src/storage/local_engine_fitting.h"
#include "src/storage/tests/engine_budgets.h"
#include "src/storage/tests/local_engine_contract.h"

#include <seastar/core/coroutine.hh>
#include <seastar/core/future.hh>
#include <seastar/coroutine/maybe_yield.hh>
#include <seastar/testing/test_case.hh>
#include <seastar/testing/thread_test_case.hh>

#include <boost/test/unit_test.hpp>

#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <exception>
#include <optional>
#include <stdexcept>
#include <type_traits>
#include <utility>

namespace {
using namespace kwaque;
using namespace kwaque::simulation::testing::local_store_fixture;
namespace contract = storage::testing::local_engine_contract;

// An engine's scale point: the shard's memory, and the writable segments and
// the restart catalog its fitting gives.
struct scale_point final {
    std::uint64_t memory;
    std::uint32_t writable, catalog;
};

// The engine fitted at the least memory it fits and at 1, 2 and 4 GiB a shard,
// with the appends taking all the foreground class its readers leave: W, C and
// a start at C within its lease; their figures where they were measured. A MiB
// less than the least is refused; with KWAQUE_FULL_SWEEPS every MiB from the
// classes' least is tried, and none from the least to 1 GiB is refused.
SEASTAR_TEST_CASE(local_engine_fake_fit_scale_points) {
    co_await with_store_classes(
      [](
        auto& files,
        auto& owner,
        auto& /*spec*/,
        auto& manager,
        auto /*drive*/,
        auto& /*timer*/) -> seastar::future<> {
          const auto at = [&manager](std::uint64_t memory) {
              return contract::fit_at_point<
                simulation::monotonic_clock,
                std::remove_cvref_t<decltype(files)>,
                std::remove_cvref_t<decltype(owner)>>(
                manager, take(broker::shard_classes(byte_count{memory})));
          };
          const auto least = contract::smallest_point<
            simulation::monotonic_clock,
            std::remove_cvref_t<decltype(files)>,
            std::remove_cvref_t<decltype(owner)>>(
            manager, [](byte_count memory) {
                return take(broker::shard_classes(memory));
            });
          if constexpr (storage::testing::measured_layout)
              BOOST_CHECK_EQUAL(least, contract::measured_smallest_point);
          for (const auto& point :
               {scale_point{least, 5, 576},
                scale_point{1_GiB, 722, 8192},
                scale_point{2_GiB, 1024, 8192},
                scale_point{4_GiB, 1024, 8192}}) {
              const auto row = at(point.memory);
              contract::print_scale_row(row);
              BOOST_REQUIRE(row.fitted.has_value());
              const auto& made = row.fitted->table;
              if constexpr (storage::testing::measured_layout) {
                  BOOST_CHECK_EQUAL(made.maximum_writable, point.writable);
                  BOOST_CHECK_EQUAL(
                    made.maximum_restart_catalog, point.catalog);
              }
              BOOST_CHECK_LT(
                made.listed_unsealed(), made.maximum_restart_catalog);
              BOOST_CHECK_LE(row.held, row.lease);
          }
          const auto below = at(least - 1_MiB);
          contract::print_scale_row(below);
          BOOST_CHECK(!below.fitted);
          if (std::getenv("KWAQUE_FULL_SWEEPS") == nullptr) co_return;
          for (auto memory
               = resource::resource_config::minimum_total_memory().value();
               memory <= 1_GiB;
               memory += 1_MiB) {
              BOOST_CHECK_MESSAGE(
                at(memory).fitted.has_value() == (memory >= least),
                "a shard of " << memory / 1_MiB << " MiB "
                              << (memory >= least ? "was refused" : "fits"));
              co_await seastar::coroutine::maybe_yield();
          }
      },
      {.resource_total_memory = byte_count{16_GiB}});
}

// A start over a catalog of C entries, 2W of them with tails, at the smallest
// point, watched by `watch`; W and C at most `most` when it is given.
template<typename Watch = contract::unwatched_start>
seastar::future<> start_at_catalog(
  Watch watch = {}, std::optional<contract::catalog_bound> most = {}) {
    return with_store_classes(
      [watch, most](
        auto& files,
        auto& owner,
        auto& spec,
        auto& manager,
        auto drive,
        auto& timer) {
          const auto classes_of = [](byte_count memory) {
              return take(broker::shard_classes(memory));
          };
          return contract::start_at_catalog<simulation::monotonic_clock>(
            files,
            owner,
            spec,
            manager,
            classes_of(
              byte_count{contract::smallest_point<
                simulation::monotonic_clock,
                std::remove_cvref_t<decltype(files)>,
                std::remove_cvref_t<decltype(owner)>>(manager, classes_of)}),
            drive,
            timer,
            watch,
            most);
      },
      catalog_scale_options());
}

SEASTAR_TEST_CASE(local_engine_fake_start_at_catalog_smallest_point) {
    co_await start_at_catalog();
}

// The swept window around that start: its second phase begins at the first read
// after its plan's tables are made, when what is left of the catalog is what
// the merge walks.
struct swept_start final {
    runtime::testing::allocation_window* window;
    simulation::fake_file_system* files{nullptr};

    template<typename Engine>
    void opened(
      simulation::fake_file_system& on,
      const Engine& engine,
      std::uint32_t entries) {
        files = &on;
        simulation::fake_file_test_access::observe_reads(
          on,
          [window = window, &engine, entries](
            simulation::fake_object_id, std::uint64_t, std::size_t) noexcept {
              if (engine.start_remaining() < entries) window->divide();
          });
        window->open();
    }
    void closed() {
        window->close();
        if (files) simulation::fake_file_test_access::observe_reads(*files, {});
    }
    [[nodiscard]] bool failed() const noexcept {
        return window->failures() != 0;
    }
};

// One allocation of that start fails a round, over its inventory and over its
// merge, its tail writes and its publications: the start closes what it made,
// its lease and every budget hold nothing after the stop, and the store leaves
// no file open. A round makes the store of its catalog again, so a change fails
// 8 points of each phase over a catalog of 64; with KWAQUE_FULL_SWEEPS the
// catalog is the point's own, and 64 of each are failed. A phase's points lie
// one in each of as many strides of it, at the run's offset within them
// (KWAQUE_SWEEP_OFFSET), so the points a run fails move with the offset.
SEASTAR_THREAD_TEST_CASE(local_engine_fake_start_at_catalog_allocations) {
    if (!runtime::testing::allocation_failures_available) {
        BOOST_TEST_MESSAGE("this build cannot fail an allocation");
        return;
    }
    using runtime::testing::allocation_window;
    const bool full = std::getenv("KWAQUE_FULL_SWEEPS") != nullptr;
    const auto most = full ? std::nullopt
                           : std::optional{contract::catalog_bound{4, 64}};
    const auto swept = runtime::testing::sweep_allocation_failures(
      full ? 64 : 8, [most](allocation_window& window) {
          try {
              start_at_catalog(swept_start{&window}, most).get();
          } catch (const std::exception& failed) {
              window.close();
              BOOST_ERROR(
                "failing allocation " << window.at() << ": " << failed.what());
          }
          BOOST_CHECK_LE(window.failures(), 1U);
      });
    runtime::testing::print_sweep("a start over its catalog", swept);
    // Both phases have points, and every point chosen failed.
    BOOST_CHECK_GT(swept.divided, 0U);
    BOOST_CHECK_GT(swept.points, swept.divided);
    BOOST_CHECK_EQUAL(swept.failed, swept.chosen.size());
    BOOST_CHECK_EQUAL(swept.leaks, 0U);
}

// Runs `body` on the budgets that a broker plans for a shard of `memory` bytes,
// or of the least whose plan holds, whose topics may be given batches of
// `batch` bytes.
template<typename Body>
seastar::future<> on_the_plan(
  std::optional<std::uint64_t> memory,
  byte_count batch,
  Body body,
  bytes::allocation_charge_fn charge = bytes::charge) {
    co_await with_store_classes(
      [memory, batch, charge, &body](
        auto& files,
        auto& owner,
        auto& spec,
        auto& manager,
        auto drive,
        auto& timer) -> seastar::future<> {
          using fitting = storage::local_engine_fitting<
            std::remove_cvref_t<decltype(files)>,
            std::remove_cvref_t<decltype(owner)>,
            simulation::monotonic_clock>;
          constexpr auto descriptors
            = storage::testing::shipped_shard_descriptors;
          const auto cut = storage::testing::manager_cut(manager, charge);
          auto asked = contract::production_configuration({});
          asked.metadata.charge = charge;
          // The fake device keeps every file in memory.
          asked.wal.capacity_bytes = byte_count{
            batch.value() < 4_MiB ? 8_MiB : 32_MiB};
          asked.wal.preallocation_bytes = {};
          asked.writer.preallocation_bytes = {};
          asked.writer.preallocation_extension_bytes = {};
          asked.maximum_batch_bytes = batch;
          const auto journal = take(
            broker::journal_configuration(config::bootstrap_config{}, 1));
          auto total = memory;
          if (!total)
              total = take(
                        co_await broker::least_planned_memory<fitting>(
                          cut,
                          asked,
                          journal,
                          descriptors,
                          resource::resource_config::minimum_total_memory(),
                          byte_count{1_GiB}))
                        .value()
                        .value();
          const auto plan = broker::plan_shard<fitting>(
            cut,
            take(broker::shard_classes(byte_count{*total})),
            asked,
            journal,
            descriptors);
          if (!plan)
              throw std::runtime_error(broker::describe_refusal(plan.error()));
          std::printf(
            "on the plan of %llu MiB\n",
            static_cast<unsigned long long>(*total / 1_MiB));
          const storage::testing::engine_budgets budgets{
            manager,
            {.appends = plan->limits.appends,
             .readers = plan->limits.readers,
             .metadata = plan->limits.metadata,
             .maintenance = plan->limits.maintenance,
             .shared = plan->shared},
            charge};
          const auto streams = cut(
            resource::workload_class::foreground_protocol,
            {.tasks = 65536, .bytes = plan->later_users, .handles = 1});
          co_await body(
            files, owner, spec, budgets, *streams, plan->asked, drive, timer);
      },
      catalog_scale_options());
}

// A shard on the budgets its broker plans for it, at the least memory whose
// plan holds and at 1 GiB, reads its sealed segments back.
seastar::future<> read_on_the_plan(std::optional<std::uint64_t> memory) {
    return on_the_plan(
      memory, storage::default_shard_batch_bytes, [](auto&&... shared) {
          return contract::reads_on_the_plan<simulation::monotonic_clock>(
            shared...);
      });
}

// The largest batch there is, on the least shard that a broker plans for it,
// by the prices of this build's allocator and of the system's.
SEASTAR_TEST_CASE(local_engine_fake_largest_batch_on_the_least_plan) {
    for (const auto charge : {&bytes::charge, &bytes::system_charge})
        for (const bool in_wal : {true, false})
            co_await on_the_plan(
              std::nullopt,
              byte_count{8'388'808},
              [in_wal](
                auto& files,
                auto& owner,
                auto& spec,
                auto& budgets,
                auto& streams,
                auto& asked,
                auto drive,
                auto& timer) {
                  return contract::largest_batch_round_trip<
                    simulation::monotonic_clock>(
                    files,
                    owner,
                    spec,
                    budgets,
                    streams,
                    asked,
                    drive,
                    timer,
                    in_wal);
              },
              charge);
}

SEASTAR_TEST_CASE(local_engine_fake_reads_on_the_least_plan) {
    co_await read_on_the_plan(std::nullopt);
}

SEASTAR_TEST_CASE(local_engine_fake_reads_on_the_plan_of_a_gibibyte) {
    co_await read_on_the_plan(1_GiB);
}
} // namespace
