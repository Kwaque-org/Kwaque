#include "src/base/units.h"
#include "src/bytes/allocation_profile.h"
#include "src/codec/cooperative.h"
#include "src/codec/limits.h"
#include "src/codec/tests/allocation_observer.h"
#include "src/resource/resource_config.h"
#include "src/resource/resource_manager.h"
#include "src/resource/resource_registry.h"
#include "src/runtime/file.h"
#include "src/runtime/production/file.h"
#include "src/runtime/testing/test_directory.h"
#include "src/storage/footer_format.h"
#include "src/storage/local_generation.h"
#include "src/storage/local_paths.h"
#include "src/storage/local_store_config.h"
#include "src/storage/local_types.h"
#include "src/storage/metrics.h"
#include "src/storage/page_cache.h"
#include "src/storage/page_ref.h"
#include "src/storage/placement_statistics.h"
#include "src/storage/segment_run.h"
#include "src/storage/shard_objects.h"
#include "src/storage/sparse_index.h"
#include "src/storage/sparse_index_owner.h"
#include "src/storage/tests/completion_contract.h"
#include "src/storage/tests/local_metadata_fixture.h"
#include "src/storage/tests/local_publication_contract.h"
#include "src/storage/tests/local_reader_contract.h"
#include "src/storage/tests/local_store_contract.h"
#include "src/storage/tests/sparse_index_test_support.h"
#include "src/storage/workload_budget.h"

#include <seastar/core/abort_source.hh>
#include <seastar/core/coroutine.hh>
#include <seastar/core/future.hh>
#include <seastar/core/memory.hh>
#include <seastar/core/metrics_api.hh>
#include <seastar/core/seastar.hh>
#include <seastar/core/with_scheduling_group.hh>
#include <seastar/testing/test_case.hh>
#include <seastar/util/tmp_file.hh>

#include <boost/test/unit_test.hpp>

#include <algorithm>
#include <array>
#include <cinttypes>
#include <cstdint>
#include <cstdio>
#include <exception>
#include <memory>
#include <optional>
#include <string_view>

namespace kwaque::storage {
// What the cache holds of a sealed index's root, made as a lookup makes it.
class sealed_sparse_index_test_access final {
public:
    template<typename Index>
    static bool cached(Index& index) {
        return static_cast<bool>(index.cached());
    }
};
} // namespace kwaque::storage

namespace {
using namespace kwaque;
using namespace kwaque::storage;
using codec::testing::allocation_observation;
using storage::testing::store_contract::take;

template<typename Func>
seastar::future<> with_budget(Func body) {
    auto config = resource::resource_config::from_total_memory(
      byte_count{seastar::memory::stats().total_memory()});
    BOOST_REQUIRE(config.has_value());
    resource::resource_registry registry;
    co_await registry.start(*config);
    resource::resource_manager manager{registry.handles()};
    std::exception_ptr failure;
    try {
        co_await manager.start();
        workload_budget budget{
          manager.acquire_workload(
            resource::workload_class::foreground_protocol),
          {.tasks = 64, .bytes = byte_count{16_MiB}, .handles = 16},
          bytes::charge};
        co_await seastar::futurize_invoke(body, budget);
        BOOST_CHECK_EQUAL(budget.snapshot().bytes, 0U);
    } catch (...) {
        failure = std::current_exception();
    }
    co_await manager.stop();
    co_await registry.stop();
    if (failure) std::rethrow_exception(failure);
}

// Under the system allocator nothing observes the allocations. `whole`: every
// native allocation was observed.
bool observed(
  const char* what,
  const allocation_observation& seen,
  std::uint64_t bound,
  bool whole = true) {
    std::printf(
      "%s: observed=%d complete=%d allocations=%" PRIu64
      " native_allocations=%" PRIu64 " frees=%" PRIu64 " peak=%" PRIu64
      " live=%" PRIu64 " largest=%" PRIu64 " bound=%" PRIu64 "\n",
      what,
      seen.observed,
      seen.complete,
      seen.allocations,
      seen.native_allocations,
      seen.frees,
      seen.peak_upper_bound,
      seen.live_upper_bound,
      seen.largest_allocation,
      bound);
    std::fflush(stdout);
    if (!seen.observed) return false;
    if (whole) BOOST_REQUIRE(seen.complete);
    return true;
}

sparse_index_context indexed() { return storage::testing::index::target(); }
segment_history_context history_of(const sparse_index_context& context) {
    return {
      context.segment(),
      context.alignment(),
      runtime::file_position{context.alignment().bytes().value()},
      {},
      {},
      context.profile()};
}
} // namespace

// A run feed, made with its copier waiting for work, allocates no more than
// the charge its owner prepays for it.
SEASTAR_TEST_CASE(segment_runs_allocate_within_their_object_charge) {
    co_await with_budget([](workload_budget& budget) -> seastar::future<> {
        auto cache = take(
          page_cache::make(budget, {.capacity = byte_count{1_MiB}}));
        const auto charge = take(segment_runs::object_charge(budget));
        std::unique_ptr<segment_runs> runs;
        // In the budget's own scheduling group the copier starts inside
        // make() and runs to its first suspension there.
        const auto seen = co_await seastar::with_scheduling_group(
          budget.scheduling_group(), [&budget, &cache, &runs] {
              codec::testing::begin_allocation_observation();
              runs = take(
                segment_runs::make(
                  *cache,
                  budget,
                  history_of(indexed()),
                  {.limits = {.charge = bytes::charge}}));
              return seastar::make_ready_future<allocation_observation>(
                codec::testing::end_allocation_observation());
          });
        take(co_await runs->close());
        runs.reset();
        co_await cache->stop();
        if (observed("run feed", seen, charge.value()))
            BOOST_CHECK_LE(seen.peak_upper_bound, charge.value());
    });
}

// The same from another scheduling group: the copier starts as a task of the
// budget's group, and has run to its first suspension once a later task of
// that group runs, whose own allocations are counted too.
SEASTAR_TEST_CASE(segment_runs_started_from_another_group_within_charge) {
    co_await with_budget([](workload_budget& budget) -> seastar::future<> {
        BOOST_REQUIRE(
          seastar::current_scheduling_group() != budget.scheduling_group());
        auto cache = take(
          page_cache::make(budget, {.capacity = byte_count{1_MiB}}));
        const auto charge = take(segment_runs::object_charge(budget));
        codec::testing::begin_allocation_observation();
        auto runs = take(
          segment_runs::make(
            *cache,
            budget,
            history_of(indexed()),
            {.limits = {.charge = bytes::charge}}));
        co_await seastar::with_scheduling_group(budget.scheduling_group(), [] {
            return seastar::make_ready_future<>();
        });
        const auto seen = codec::testing::end_allocation_observation();
        take(co_await runs->close());
        runs.reset();
        co_await cache->stop();
        if (observed("run feed from another group", seen, charge.value()))
            BOOST_CHECK_LE(seen.peak_upper_bound, charge.value());
    });
}

// A sealed index, made and holding what the cache keeps of a root of the
// most pages an index of this shard has, allocates no more than the charge
// its owner prepays for it.
SEASTAR_TEST_CASE(sealed_index_allocates_within_its_object_charge) {
    co_await with_budget([](workload_budget& budget) -> seastar::future<> {
        using index_type = sealed_sparse_index<
          runtime::production::file_system,
          storage::testing::store_contract::ownership_input>;
        auto cache = take(
          page_cache::make(budget, {.capacity = byte_count{1_MiB}}));
        runtime::production::file_system files;
        const auto spec = storage::testing::store_contract::specification(
          take(runtime::file_path::make("/kwaque/unread")), {1, 1});
        const std::array specs{spec};
        storage::testing::store_contract::ownership_input owner{specs};
        sparse_index_residency residency{2};
        sparse_index_rebuild_limit rebuilds;
        const auto context = indexed();
        const auto root = take(
          local_root_reference::make(
            local_root_kind::index,
            local_object_sequence::make(7).value(),
            runtime::file_position{},
            context.alignment().bytes(),
            page_count::make(index_type::maximum_root_pages).value(),
            codec::immutable_object_digest{codec::content_digest{}}));
        const auto charge = take(index_type::object_charge(budget));
        codec::testing::begin_allocation_observation();
        auto index = take(
          index_type::make(
            files,
            owner,
            spec,
            0,
            history_of(context),
            context,
            {},
            root,
            std::nullopt,
            residency,
            rebuilds,
            budget,
            budget,
            storage::testing::store_contract::limits(),
            {.metadata = storage::testing::store_contract::limits()},
            codec::limits::defaults(),
            cache.get()));
        const bool held = sealed_sparse_index_test_access::cached(*index);
        const auto seen = codec::testing::end_allocation_observation();
        take(co_await index->close());
        index.reset();
        co_await cache->stop();
        BOOST_REQUIRE(held);
        if (observed("sealed index", seen, charge.value()))
            BOOST_CHECK_LE(seen.peak_upper_bound, charge.value());
    });
}

// An open sealed generation with a retry summary and an index keeps no more
// than the budget is charged for as long as it is open: what its opening read
// and decoded with went back.
SEASTAR_TEST_CASE(open_generation_keeps_within_its_charge) {
    co_await with_budget([](workload_budget& budget) -> seastar::future<> {
        co_await seastar::tmp_dir::do_with(
          runtime::testing::test_directory_template(),
          seastar::coroutine::lambda(
            [&budget](seastar::tmp_dir& directory) -> seastar::future<> {
                namespace contract = storage::testing::reader_contract;
                const auto root = directory.get_path() / "store";
                co_await seastar::recursive_touch_directory(root.string());
                const auto status = co_await seastar::file_stat(
                  root.string(), seastar::follow_symlink::no);
                const auto spec
                  = storage::testing::store_contract::specification(
                    take(runtime::file_path::make(root.string())),
                    {status.device_id, status.inode_number},
                    68);
                const std::array specs{spec};
                storage::testing::store_contract::ownership_input owner{specs};
                runtime::production::file_system files;
                seastar::abort_source abort;
                codec::cooperative_work work{codec::limits::defaults(), abort};
                const storage::testing::direct_driver drive;
                co_await contract::seed_segment(
                  files, owner, spec, budget, work, drive);
                const auto published = take(
                  take(local_paths::make(spec.root))
                    .segment_file(
                      0,
                      {contract::segment().segment(),
                       contract::segment().generation()},
                      local_segment_file::published));
                co_await storage::testing::store_contract::write_bytes(
                  files,
                  published,
                  storage::testing::local_fixture::read(
                    "publication_all_roots"),
                  drive);
                const auto contexts = contract::contexts();
                const local_generation_expectation expected{
                  storage::testing::publication_contract::generation(3),
                  contract::sealed_publication(),
                  contract::descriptor(),
                  contract::origin(),
                  contexts};
                const auto before = budget.snapshot();
                codec::testing::begin_allocation_observation();
                auto generation = co_await local_generation_owner::open(
                  files,
                  owner,
                  spec,
                  0,
                  expected,
                  budget,
                  storage::testing::store_contract::limits(),
                  work);
                const auto seen = codec::testing::end_allocation_observation();
                const auto held = budget.snapshot();
                BOOST_REQUIRE(generation.has_value());
                const auto charged = held.bytes - before.bytes;
                // One page each: the static charge holds the most.
                const auto most = take(
                  local_sealed_generation_charge(budget, maximum_object_pages));
                BOOST_CHECK_LE(charged, most.bytes.value());
                BOOST_CHECK_EQUAL(held.tasks - before.tasks, most.tasks);
                BOOST_CHECK_EQUAL(held.handles - before.handles, most.handles);
                take(co_await (*generation)->close());
                generation->reset();
                if (observed("open generation", seen, charged, false))
                    BOOST_CHECK_LE(seen.live_upper_bound, charged);
            }));
    });
}

// Registering the storage metrics, all of those a broker's shard 0 does,
// allocates no more than the headroom counts for each family and each series.
SEASTAR_TEST_CASE(storage_metrics_register_within_their_bound) {
    co_await with_budget([](workload_budget& budget) -> seastar::future<> {
        const std::array<const workload_budget*, 1> budgets{&budget};
        codec::testing::begin_allocation_observation();
        storage_metrics metrics{
          budgets,
          {.devices = metric_devices,
           .placement = []() noexcept { return local_append_statistics{}; },
           .tail_reads = []() noexcept { return std::uint64_t{0}; },
           .share = [](std::size_t) noexcept { return std::uint64_t{0}; },
           .space = []() noexcept { return space_metric_values{}; },
           .device_state = [](std::size_t) noexcept { return std::int64_t{0}; },
           .device_reading =
             [](std::size_t) noexcept { return device_reading{}; },
           .sample_failures = []() noexcept { return std::uint64_t{0}; }}};
        metrics.start();
        const auto seen = codec::testing::end_allocation_observation();
        std::uint64_t families = 0, series = 0, longest = 0;
        for (const auto& [name, family] :
             seastar::metrics::impl::get_value_map()) {
            if (!std::string_view{name.data(), name.size()}.starts_with(
                  "storage_"))
                continue;
            ++families;
            series += family.size();
            longest = std::max<std::uint64_t>(longest, name.size());
        }
        metrics.stop();
        const auto bound = families * storage_metric_family_bytes
                           + series * storage_metric_series_bytes;
        std::printf(
          "metrics: families=%" PRIu64 " series=%" PRIu64 "\n",
          families,
          series);
        std::uint64_t described = 0;
        for (const auto& descriptor : metric_descriptors())
            if (descriptor.group == "storage") ++described;
        BOOST_REQUIRE_EQUAL(families, described);
        BOOST_REQUIRE_LE(families, storage_metric_budget().families);
        if (observed("metrics registration", seen, bound, false)) {
            // What the observer cannot see are the allocations the C++
            // library makes for a string inside itself: registration's
            // copies of a metric's full name, each at most the longest.
            BOOST_REQUIRE_LE(seen.allocations, seen.native_allocations);
            const auto unseen = seen.native_allocations - seen.allocations;
            const auto most
              = seen.peak_upper_bound
                + unseen * bytes::charge(byte_count{longest + 1}).value();
            std::printf(
              "metrics registration: unseen=%" PRIu64 " longest=%" PRIu64
              " most=%" PRIu64 "\n",
              unseen,
              longest,
              most);
            BOOST_CHECK_LE(most, bound);
        }
        co_return;
    });
}
