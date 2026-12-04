#include "src/base/units.h"
#include "src/broker/storage_directories.h"
#include "src/resource/resource_registry.h"
#include "src/runtime/production/clocks.h"
#include "src/runtime/production/file.h"
#include "src/runtime/testing/test_directory.h"
#include "src/storage/tests/local_installation_contract.h"
#include "src/storage/tests/segment_qualification_contract.h"
#include "src/storage/tests/segment_reader_contract.h"
#include "src/storage/tests/segment_writer_contract.h"
#include "src/storage/tests/sparse_index_contract.h"

#include <seastar/core/memory.hh>
#include <seastar/core/preempt.hh>
#include <seastar/core/seastar.hh>
#include <seastar/core/thread.hh>
#include <seastar/testing/test_case.hh>
#include <seastar/util/defer.hh>
#include <seastar/util/later.hh>
#include <seastar/util/tmp_file.hh>

#include <boost/test/unit_test.hpp>

namespace {
using namespace kwaque;
using storage::testing::store_contract::take;
struct native_driver final {
    template<typename T>
    seastar::future<T> lifecycle(seastar::future<T> operation) const {
        return operation;
    }
};
template<typename Func>
seastar::future<> with_installation(
  std::uint8_t device,
  Func function,
  byte_count budget_bytes = byte_count{8_MiB},
  resource::workload_class classification = resource::workload_class::metadata,
  std::uint32_t budget_tasks = 16) {
    auto config = resource::resource_config::from_total_memory(
                    byte_count{seastar::memory::stats().total_memory()})
                    .value();
    resource::resource_registry registry;
    co_await registry.start(config);
    resource::resource_manager manager{registry.handles()};
    std::exception_ptr first;
    try {
        co_await manager.start();
        co_await seastar::tmp_dir::do_with(
          runtime::testing::test_directory_template(),
          seastar::coroutine::lambda(
            [&manager,
             &function,
             device,
             budget_bytes,
             classification,
             budget_tasks](seastar::tmp_dir& directory) -> seastar::future<> {
                const auto root = directory.get_path() / "store";
                co_await seastar::recursive_touch_directory(root.string());
                const auto status = co_await seastar::file_stat(
                  root.string(), seastar::follow_symlink::no);
                const auto spec
                  = storage::testing::store_contract::specification(
                    take(runtime::file_path::make(root.string())),
                    {status.device_id, status.inode_number},
                    device);
                const std::array specs{spec};
                auto ownership = take(
                  co_await broker::storage_directories::acquire(specs));
                runtime::production::file_system files;
                storage::workload_budget budget{
                  manager.acquire_workload(classification),
                  {.tasks = budget_tasks, .bytes = budget_bytes, .handles = 32},
                  bytes::testing::charge};
                co_await function(
                  files, *ownership, spec, budget, native_driver{});
                BOOST_CHECK_EQUAL(budget.snapshot().tasks, 0U);
                BOOST_CHECK_EQUAL(budget.snapshot().bytes, 0U);
                BOOST_CHECK_EQUAL(budget.snapshot().handles, 0U);
            }));
    } catch (...) {
        first = std::current_exception();
    }
    co_await manager.stop();
    co_await registry.stop();
    if (first) std::rethrow_exception(first);
}
} // namespace

SEASTAR_TEST_CASE(local_fixture_buffer_yields_from_coroutine) {
    co_await seastar::yield();
    BOOST_REQUIRE(!seastar::thread::running_in_thread());
    auto pending = [] {
        seastar::internal::preemption_monitor requested{};
        requested.head.store(1, std::memory_order_relaxed);
        const auto* previous = seastar::internal::get_need_preempt_var();
        auto restore = seastar::defer([previous] noexcept {
            seastar::internal::set_need_preempt_var(previous);
        });
        seastar::internal::set_need_preempt_var(&requested);
        // Restore the real monitor before letting the reactor run the child.
        return storage::testing::installation_contract::buffer_async(
          std::string(8192, 'x'), 67);
    }();
    const bool suspended = !pending.available();
    auto value = co_await std::move(pending);
    BOOST_CHECK(suspended);
    BOOST_CHECK(value.content_equals(std::string(8192, 'x')));
    BOOST_CHECK_EQUAL(value.fragment_count(), (8192U + 66U) / 67U);
}

SEASTAR_TEST_CASE(local_installation_native_allocation) {
    co_await with_installation(
      51,
      [](auto& files, auto& owner, const auto& spec, auto& budget, auto drive) {
          return storage::testing::installation_contract::allocation(
            files, owner, spec, budget, drive);
      });
}

SEASTAR_TEST_CASE(local_installation_native_descriptors) {
    co_await with_installation(
      68,
      [](auto& files, auto& owner, const auto& spec, auto& budget, auto drive) {
          return storage::testing::installation_contract::descriptors(
            files, owner, spec, budget, drive);
      });
}

SEASTAR_TEST_CASE(local_installation_native_checkpoint_bundle) {
    co_await with_installation(
      51,
      [](auto& files, auto& owner, const auto& spec, auto& budget, auto drive) {
          return storage::testing::installation_contract::checkpoint_bundle(
            files, owner, spec, budget, drive);
      });
}

SEASTAR_TEST_CASE(local_installation_native_segment_bundles) {
    co_await with_installation(
      68,
      [](auto& files, auto& owner, const auto& spec, auto& budget, auto drive) {
          return storage::testing::installation_contract::segment_bundles(
            files, owner, spec, budget, drive);
      });
}

SEASTAR_TEST_CASE(local_installation_native_maximum_bundle) {
    co_await with_installation(
      68,
      [](auto& files, auto& owner, const auto& spec, auto& budget, auto drive) {
          return storage::testing::installation_contract::maximum_bundle(
            files, owner, spec, budget, drive);
      });
}

SEASTAR_TEST_CASE(segment_writer_native_creation) {
    co_await with_installation(
      68,
      [](auto& files, auto& owner, const auto& spec, auto& budget, auto drive) {
          return storage::testing::segment_writer_contract::creation<
            runtime::production::monotonic_clock>(
            files, owner, spec, budget, drive);
      },
      byte_count{18_MiB},
      resource::workload_class::foreground_protocol);
}

SEASTAR_TEST_CASE(segment_writer_native_admission) {
    co_await with_installation(
      68,
      [](auto& files, auto& owner, const auto& spec, auto& budget, auto drive) {
          return storage::testing::segment_writer_contract::admission<
            runtime::production::monotonic_clock>(
            files, owner, spec, budget, drive);
      },
      byte_count{18_MiB},
      resource::workload_class::foreground_protocol);
}

SEASTAR_TEST_CASE(segment_writer_native_reserved_publication) {
    co_await with_installation(
      68,
      [](auto& files, auto& owner, const auto& spec, auto& budget, auto drive) {
          return storage::testing::segment_writer_contract::
            reserved_publication(files, owner, spec, budget, drive);
      },
      byte_count{18_MiB},
      resource::workload_class::foreground_protocol);
}

SEASTAR_TEST_CASE(segment_writer_native_execution) {
    co_await with_installation(
      68,
      [](auto& files, auto& owner, const auto& spec, auto& budget, auto drive) {
          return storage::testing::segment_writer_contract::execution<
            runtime::production::monotonic_clock>(
            files, owner, spec, budget, drive);
      },
      byte_count{48_MiB},
      resource::workload_class::foreground_protocol,
      64);
}

SEASTAR_TEST_CASE(segment_writer_native_barriers) {
    co_await with_installation(
      68,
      [](auto& files, auto& owner, const auto& spec, auto& budget, auto drive) {
          return storage::testing::segment_writer_contract::execution<
            runtime::production::monotonic_clock>(
            files, owner, spec, budget, drive, true);
      },
      byte_count{48_MiB},
      resource::workload_class::foreground_protocol,
      64);
}

SEASTAR_TEST_CASE(segment_writer_native_grouped_execution) {
    co_await with_installation(
      68,
      [](auto& files, auto& owner, const auto& spec, auto& budget, auto drive) {
          return storage::testing::segment_writer_contract::grouped_execution<
            runtime::production::monotonic_clock>(
            files, owner, spec, budget, drive);
      },
      byte_count{48_MiB},
      resource::workload_class::foreground_protocol,
      64);
}

SEASTAR_TEST_CASE(segment_writer_native_held_runs) {
    co_await with_installation(
      68,
      [](auto& files, auto& owner, const auto& spec, auto& budget, auto drive) {
          return storage::testing::segment_writer_contract::held_runs<
            runtime::production::monotonic_clock>(
            files, owner, spec, budget, drive);
      },
      byte_count{48_MiB},
      resource::workload_class::foreground_protocol,
      64);
}

SEASTAR_TEST_CASE(segment_writer_native_held_closes) {
    co_await with_installation(
      68,
      [](auto& files, auto& owner, const auto& spec, auto& budget, auto drive) {
          return storage::testing::segment_writer_contract::held_closes<
            runtime::production::monotonic_clock>(
            files, owner, spec, budget, drive);
      },
      byte_count{48_MiB},
      resource::workload_class::foreground_protocol,
      64);
}

SEASTAR_TEST_CASE(segment_writer_native_packed_spans) {
    co_await with_installation(
      68,
      [](auto& files, auto& owner, const auto& spec, auto& budget, auto drive) {
          return storage::testing::segment_writer_contract::packed_spans<
            runtime::production::monotonic_clock>(
            files, owner, spec, budget, drive);
      },
      byte_count{48_MiB},
      resource::workload_class::foreground_protocol,
      64);
}

SEASTAR_TEST_CASE(segment_writer_native_append_order) {
    co_await with_installation(
      68,
      [](auto& files, auto& owner, const auto& spec, auto& budget, auto drive) {
          return storage::testing::segment_writer_contract::append_order<
            runtime::production::monotonic_clock>(
            files, owner, spec, budget, drive);
      },
      byte_count{48_MiB},
      resource::workload_class::foreground_protocol,
      64);
}

SEASTAR_TEST_CASE(segment_writer_native_certified_stamps) {
    co_await with_installation(
      68,
      [](auto& files, auto& owner, const auto& spec, auto& budget, auto drive) {
          return storage::testing::segment_writer_contract::certified_stamps<
            runtime::production::monotonic_clock>(
            files, owner, spec, budget, drive);
      },
      byte_count{48_MiB},
      resource::workload_class::foreground_protocol,
      64);
}

// Each policy in a store of its own.
SEASTAR_TEST_CASE(segment_writer_native_empty_segment_bound) {
    for (const auto policy :
         storage::testing::segment_writer_contract::empty_segment_policies)
        co_await with_installation(
          68,
          [policy](
            auto& files,
            auto& owner,
            const auto& spec,
            auto& budget,
            auto drive) {
              return storage::testing::segment_writer_contract::
                empty_segment_bound<runtime::production::monotonic_clock>(
                  files, owner, spec, budget, drive, policy);
          },
          byte_count{48_MiB},
          resource::workload_class::foreground_protocol,
          64);
}

SEASTAR_TEST_CASE(segment_writer_native_exact_fit) {
    co_await with_installation(
      68,
      [](auto& files, auto& owner, const auto& spec, auto& budget, auto drive) {
          return storage::testing::segment_writer_contract::exact_fit<
            runtime::production::monotonic_clock>(
            files, owner, spec, budget, drive);
      },
      byte_count{48_MiB},
      resource::workload_class::foreground_protocol,
      64);
}

// Each alignment in a store of its own. A 64-block group holds a reservation
// per child: two tasks per block.
SEASTAR_TEST_CASE(segment_writer_native_prepared_extent) {
    for (const std::uint64_t unit : {4096U, 8192U})
        co_await with_installation(
          68,
          [unit](
            auto& files,
            auto& owner,
            const auto& spec,
            auto& budget,
            auto drive) {
              return storage::testing::segment_writer_contract::prepared_extent<
                runtime::production::monotonic_clock>(
                files, owner, spec, budget, drive, unit);
          },
          byte_count{48_MiB},
          resource::workload_class::foreground_protocol,
          128);
}

// A forming set planned a batch at a time plans as a whole, natively, on
// fewer shapes than the fake runs.
SEASTAR_TEST_CASE(segment_writer_native_incremental_plan) {
    for (const std::uint64_t unit : {4096U, 8192U})
        co_await with_installation(
          68,
          [unit](
            auto& files,
            auto& owner,
            const auto& spec,
            auto& budget,
            auto drive) {
              return storage::testing::segment_writer_contract::
                incremental_plan<runtime::production::monotonic_clock>(
                  files, owner, spec, budget, drive, unit, 25, unit);
          },
          byte_count{48_MiB},
          resource::workload_class::foreground_protocol,
          128);
}

SEASTAR_TEST_CASE(sparse_index_native_active_feed) {
    co_await with_installation(
      68,
      [](auto& files, auto& owner, const auto& spec, auto& budget, auto drive) {
          return storage::testing::sparse_index_contract::active_feed<
            runtime::production::monotonic_clock>(
            files, owner, spec, budget, drive);
      },
      byte_count{48_MiB},
      resource::workload_class::foreground_protocol,
      64);
}

SEASTAR_TEST_CASE(sparse_index_native_sealed_index) {
    co_await with_installation(
      68,
      [](auto& files, auto& owner, const auto& spec, auto& budget, auto drive) {
          return storage::testing::sparse_index_contract::sealed_index<
            runtime::production::monotonic_clock>(
            files, owner, spec, budget, drive, false);
      },
      byte_count{48_MiB},
      resource::workload_class::foreground_protocol,
      64);
}

SEASTAR_TEST_CASE(sparse_index_native_empty_extent) {
    co_await with_installation(
      68,
      [](auto& files, auto& owner, const auto& spec, auto& budget, auto drive) {
          return storage::testing::sparse_index_contract::empty_extent<
            runtime::production::monotonic_clock>(
            files, owner, spec, budget, drive);
      },
      byte_count{48_MiB},
      resource::workload_class::foreground_protocol,
      64);
}

SEASTAR_TEST_CASE(sparse_index_native_index_named_after_seal) {
    co_await with_installation(
      68,
      [](auto& files, auto& owner, const auto& spec, auto& budget, auto drive) {
          return storage::testing::sparse_index_contract::sealed_index<
            runtime::production::monotonic_clock>(
            files, owner, spec, budget, drive, true);
      },
      byte_count{48_MiB},
      resource::workload_class::foreground_protocol,
      64);
}

SEASTAR_TEST_CASE(sparse_index_native_owed_index) {
    co_await with_installation(
      68,
      [](auto& files, auto& owner, const auto& spec, auto& budget, auto drive) {
          return storage::testing::sparse_index_contract::owed_index<
            runtime::production::monotonic_clock>(
            files, owner, spec, budget, drive);
      },
      byte_count{48_MiB},
      resource::workload_class::foreground_protocol,
      64);
}

SEASTAR_TEST_CASE(sparse_index_native_resident_roots) {
    co_await with_installation(
      68,
      [](auto& files, auto& owner, const auto& spec, auto& budget, auto drive) {
          return storage::testing::sparse_index_contract::resident_roots<
            runtime::production::monotonic_clock>(
            files, owner, spec, budget, drive);
      },
      byte_count{48_MiB},
      resource::workload_class::foreground_protocol,
      64);
}

#if !defined(SEASTAR_DEFAULT_ALLOCATOR)
SEASTAR_TEST_CASE(sparse_index_native_root_open_joined) {
    co_await with_installation(
      68,
      [](auto& files, auto& owner, const auto& spec, auto& budget, auto drive) {
          return storage::testing::sparse_index_contract::root_open_joined<
            runtime::production::monotonic_clock>(
            files, owner, spec, budget, drive);
      },
      byte_count{48_MiB},
      resource::workload_class::foreground_protocol,
      256);
}
#endif

SEASTAR_TEST_CASE(sparse_index_native_scanned_lookups) {
    co_await with_installation(
      68,
      [](auto& files, auto& owner, const auto& spec, auto& budget, auto drive) {
          return storage::testing::sparse_index_contract::scanned_lookups<
            runtime::production::monotonic_clock>(
            files, owner, spec, budget, drive);
      },
      byte_count{48_MiB},
      resource::workload_class::foreground_protocol,
      64);
}

SEASTAR_TEST_CASE(sparse_index_native_replaced_under_readers) {
    co_await with_installation(
      68,
      [](auto& files, auto& owner, const auto& spec, auto& budget, auto drive) {
          return storage::testing::sparse_index_contract::
            replaced_under_readers<runtime::production::monotonic_clock>(
              files, owner, spec, budget, drive);
      },
      byte_count{48_MiB},
      resource::workload_class::foreground_protocol,
      64);
}

SEASTAR_TEST_CASE(sparse_index_native_cached_lookups) {
    co_await with_installation(
      68,
      [](auto& files, auto& owner, const auto& spec, auto& budget, auto drive) {
          return storage::testing::sparse_index_contract::cached_lookups<
            runtime::production::monotonic_clock>(
            files, owner, spec, budget, drive);
      },
      byte_count{48_MiB},
      resource::workload_class::foreground_protocol,
      64);
}

SEASTAR_TEST_CASE(sparse_index_native_located_index) {
    co_await with_installation(
      68,
      [](auto& files, auto& owner, const auto& spec, auto& budget, auto drive) {
          return storage::testing::sparse_index_contract::located_index<
            runtime::production::monotonic_clock>(
            files, owner, spec, budget, drive);
      },
      byte_count{48_MiB},
      resource::workload_class::foreground_protocol,
      64);
}

SEASTAR_TEST_CASE(sparse_index_native_sealed_data) {
    co_await with_installation(
      68,
      [](auto& files, auto& owner, const auto& spec, auto& budget, auto drive) {
          return storage::testing::sparse_index_contract::sealed_data<
            runtime::production::monotonic_clock>(
            files, owner, spec, budget, drive);
      },
      byte_count{48_MiB},
      resource::workload_class::foreground_protocol,
      64);
}

SEASTAR_TEST_CASE(segment_writer_native_data_pins) {
    co_await with_installation(
      68,
      [](auto& files, auto& owner, const auto& spec, auto& budget, auto drive) {
          return storage::testing::segment_writer_contract::data_pins<
            runtime::production::monotonic_clock>(
            files, owner, spec, budget, drive);
      },
      byte_count{48_MiB},
      resource::workload_class::foreground_protocol,
      64);
}

SEASTAR_TEST_CASE(segment_reader_native_run_checks) {
    co_await with_installation(
      68,
      [](auto& files, auto& owner, const auto& spec, auto& budget, auto drive) {
          return storage::testing::segment_reader_contract::run_checks<
            runtime::production::monotonic_clock>(
            files, owner, spec, budget, drive);
      },
      byte_count{48_MiB},
      resource::workload_class::foreground_protocol,
      64);
}

SEASTAR_TEST_CASE(segment_reader_native_sealed_reads) {
    co_await with_installation(
      68,
      [](auto& files, auto& owner, const auto& spec, auto& budget, auto drive) {
          return storage::testing::segment_reader_contract::sealed_reads<
            runtime::production::monotonic_clock>(
            files, owner, spec, budget, drive);
      },
      byte_count{48_MiB},
      resource::workload_class::foreground_protocol,
      64);
}

SEASTAR_TEST_CASE(segment_reader_native_prefetched_runs) {
    co_await with_installation(
      68,
      [](auto& files, auto& owner, const auto& spec, auto& budget, auto drive) {
          return storage::testing::segment_reader_contract::prefetched_runs<
            runtime::production::monotonic_clock>(
            files, owner, spec, budget, drive);
      },
      byte_count{48_MiB},
      resource::workload_class::foreground_protocol,
      64);
}

SEASTAR_TEST_CASE(segment_reader_native_ahead_reads) {
    co_await with_installation(
      68,
      [](auto& files, auto& owner, const auto& spec, auto& budget, auto drive) {
          return storage::testing::segment_reader_contract::ahead_reads<
            runtime::production::monotonic_clock>(
            files, owner, spec, budget, drive);
      },
      byte_count{48_MiB},
      resource::workload_class::foreground_protocol,
      64);
}

SEASTAR_TEST_CASE(segment_reader_native_moved_sessions) {
    co_await with_installation(
      68,
      [](auto& files, auto& owner, const auto& spec, auto& budget, auto drive) {
          return storage::testing::segment_reader_contract::moved_sessions<
            runtime::production::monotonic_clock>(
            files, owner, spec, budget, drive);
      },
      byte_count{48_MiB},
      resource::workload_class::foreground_protocol,
      64);
}

SEASTAR_TEST_CASE(segment_reader_native_sealed_tail) {
    co_await with_installation(
      68,
      [](auto& files, auto& owner, const auto& spec, auto& budget, auto drive) {
          return storage::testing::segment_reader_contract::sealed_tail<
            runtime::production::monotonic_clock>(
            files, owner, spec, budget, drive);
      },
      byte_count{48_MiB},
      resource::workload_class::foreground_protocol,
      64);
}

SEASTAR_TEST_CASE(segment_reader_native_fed_tail) {
    co_await with_installation(
      68,
      [](auto& files, auto& owner, const auto& spec, auto& budget, auto drive) {
          return storage::testing::segment_reader_contract::fed_tail<
            runtime::production::monotonic_clock>(
            files, owner, spec, budget, drive);
      },
      byte_count{48_MiB},
      resource::workload_class::foreground_protocol,
      64);
}

SEASTAR_TEST_CASE(segment_reader_native_established_tail) {
    co_await with_installation(
      68,
      [](auto& files, auto& owner, const auto& spec, auto& budget, auto drive) {
          return storage::testing::segment_reader_contract::established_tail<
            runtime::production::monotonic_clock>(
            files, owner, spec, budget, drive);
      },
      byte_count{48_MiB},
      resource::workload_class::foreground_protocol,
      64);
}

SEASTAR_TEST_CASE(segment_reader_native_woken_tail) {
    co_await with_installation(
      68,
      [](auto& files, auto& owner, const auto& spec, auto& budget, auto drive) {
          return storage::testing::segment_reader_contract::woken_tail<
            runtime::production::monotonic_clock>(
            files, owner, spec, budget, drive);
      },
      byte_count{48_MiB},
      resource::workload_class::foreground_protocol,
      64);
}

SEASTAR_TEST_CASE(segment_reader_native_extended_session) {
    co_await with_installation(
      68,
      [](auto& files, auto& owner, const auto& spec, auto& budget, auto drive) {
          return storage::testing::segment_reader_contract::extended_session<
            runtime::production::monotonic_clock>(
            files, owner, spec, budget, drive);
      },
      byte_count{48_MiB},
      resource::workload_class::foreground_protocol,
      64);
}

SEASTAR_TEST_CASE(segment_reader_native_steady_tail) {
    co_await with_installation(
      68,
      [](auto& files, auto& owner, const auto& spec, auto& budget, auto drive) {
          return storage::testing::segment_reader_contract::steady_tail<
            runtime::production::monotonic_clock>(
            files, owner, spec, budget, drive);
      },
      byte_count{48_MiB},
      resource::workload_class::foreground_protocol,
      64);
}

SEASTAR_TEST_CASE(segment_reader_native_reported_before_made) {
    co_await with_installation(
      68,
      [](auto& files, auto& owner, const auto& spec, auto& budget, auto drive) {
          return storage::testing::segment_reader_contract::
            reported_before_made<runtime::production::monotonic_clock>(
              files, owner, spec, budget, drive);
      },
      byte_count{48_MiB},
      resource::workload_class::foreground_protocol,
      64);
}

SEASTAR_TEST_CASE(segment_reader_native_held_reads) {
    co_await with_installation(
      68,
      [](auto& files, auto& owner, const auto& spec, auto& budget, auto drive) {
          return storage::testing::segment_reader_contract::held_reads<
            runtime::production::monotonic_clock>(
            files, owner, spec, budget, drive);
      },
      byte_count{48_MiB},
      resource::workload_class::foreground_protocol,
      64);
}

SEASTAR_TEST_CASE(segment_reader_native_packed_reads) {
    co_await with_installation(
      68,
      [](auto& files, auto& owner, const auto& spec, auto& budget, auto drive) {
          return storage::testing::segment_reader_contract::packed_reads<
            runtime::production::monotonic_clock>(
            files, owner, spec, budget, drive);
      },
      byte_count{48_MiB},
      resource::workload_class::foreground_protocol,
      64);
}

SEASTAR_TEST_CASE(segment_reader_native_read_edges) {
    co_await with_installation(
      68,
      [](auto& files, auto& owner, const auto& spec, auto& budget, auto drive) {
          return storage::testing::segment_reader_contract::read_edges<
            runtime::production::monotonic_clock>(
            files, owner, spec, budget, drive);
      },
      byte_count{48_MiB},
      resource::workload_class::foreground_protocol,
      64);
}

SEASTAR_TEST_CASE(segment_reader_native_empty_reads) {
    co_await with_installation(
      68,
      [](auto& files, auto& owner, const auto& spec, auto& budget, auto drive) {
          return storage::testing::segment_reader_contract::empty_reads<
            runtime::production::monotonic_clock>(
            files, owner, spec, budget, drive);
      },
      byte_count{48_MiB},
      resource::workload_class::foreground_protocol,
      64);
}

SEASTAR_TEST_CASE(segment_reader_native_damaged_runs) {
    co_await with_installation(
      68,
      [](auto& files, auto& owner, const auto& spec, auto& budget, auto drive) {
          return storage::testing::segment_reader_contract::damaged_runs<
            runtime::production::monotonic_clock>(
            files, owner, spec, budget, drive);
      },
      byte_count{48_MiB},
      resource::workload_class::foreground_protocol,
      64);
}

SEASTAR_TEST_CASE(segment_reader_native_mixed_batches) {
    co_await with_installation(
      68,
      [](auto& files, auto& owner, const auto& spec, auto& budget, auto drive) {
          return storage::testing::segment_reader_contract::mixed_batches<
            runtime::production::monotonic_clock>(
            files, owner, spec, budget, drive);
      },
      byte_count{48_MiB},
      resource::workload_class::foreground_protocol,
      64);
}

SEASTAR_TEST_CASE(segment_reader_native_fed_bounds) {
    co_await with_installation(
      68,
      [](auto& files, auto& owner, const auto& spec, auto& budget, auto drive) {
          return storage::testing::segment_reader_contract::fed_bounds<
            runtime::production::monotonic_clock>(
            files, owner, spec, budget, drive);
      },
      byte_count{48_MiB},
      resource::workload_class::foreground_protocol,
      64);
}

SEASTAR_TEST_CASE(segment_reader_native_fed_limit) {
    co_await with_installation(
      68,
      [](auto& files, auto& owner, const auto& spec, auto& budget, auto drive) {
          return storage::testing::segment_reader_contract::fed_limit<
            runtime::production::monotonic_clock>(
            files, owner, spec, budget, drive);
      },
      byte_count{48_MiB},
      resource::workload_class::foreground_protocol,
      64);
}

SEASTAR_TEST_CASE(segment_reader_native_crowded_reads) {
    co_await with_installation(
      68,
      [](auto& files, auto& owner, const auto& spec, auto& budget, auto drive) {
          return storage::testing::segment_reader_contract::crowded_reads<
            runtime::production::monotonic_clock>(
            files,
            owner,
            spec,
            budget,
            drive,
            // This device does not count its reads.
            [] { return std::optional<std::uint64_t>{}; });
      },
      byte_count{48_MiB},
      resource::workload_class::foreground_protocol,
      64);
}

SEASTAR_TEST_CASE(sparse_index_native_paged_lookups) {
    co_await with_installation(
      68,
      [](auto& files, auto& owner, const auto& spec, auto& budget, auto drive) {
          return storage::testing::sparse_index_contract::paged_lookups<
            runtime::production::monotonic_clock>(
            files, owner, spec, budget, drive);
      },
      byte_count{48_MiB},
      resource::workload_class::foreground_protocol,
      64);
}

SEASTAR_TEST_CASE(segment_writer_native_preallocated_execution) {
    co_await with_installation(
      68,
      [](auto& files, auto& owner, const auto& spec, auto& budget, auto drive) {
          return storage::testing::segment_writer_contract::
            preallocated_execution<runtime::production::monotonic_clock>(
              files, owner, spec, budget, drive);
      },
      byte_count{48_MiB},
      resource::workload_class::foreground_protocol,
      64);
}

SEASTAR_TEST_CASE(segment_writer_native_zero_written_by_default) {
    co_await with_installation(
      68,
      [](auto& files, auto& owner, const auto& spec, auto& budget, auto drive) {
          return storage::testing::segment_writer_contract::
            zero_written_by_default<runtime::production::monotonic_clock>(
              files, owner, spec, budget, drive);
      },
      byte_count{48_MiB},
      resource::workload_class::foreground_protocol,
      64);
}

SEASTAR_TEST_CASE(segment_writer_native_concurrent_execution) {
    co_await with_installation(
      68,
      [](auto& files, auto& owner, const auto& spec, auto& budget, auto drive) {
          return storage::testing::segment_writer_contract::
            concurrent_execution<runtime::production::monotonic_clock>(
              files, owner, spec, budget, drive);
      },
      byte_count{48_MiB},
      resource::workload_class::foreground_protocol,
      64);
}

SEASTAR_TEST_CASE(segment_writer_native_extended_execution) {
    co_await with_installation(
      68,
      [](auto& files, auto& owner, const auto& spec, auto& budget, auto drive) {
          return storage::testing::segment_writer_contract::extended_execution<
            runtime::production::monotonic_clock>(
            files, owner, spec, budget, drive);
      },
      byte_count{48_MiB},
      resource::workload_class::foreground_protocol,
      64);
}

SEASTAR_TEST_CASE(segment_writer_native_abandoned_group) {
    co_await with_installation(
      68,
      [](auto& files, auto& owner, const auto& spec, auto& budget, auto drive) {
          return storage::testing::segment_writer_contract::abandoned_group<
            runtime::production::monotonic_clock>(
            files, owner, spec, budget, drive);
      },
      byte_count{48_MiB},
      resource::workload_class::foreground_protocol,
      64);
}

SEASTAR_TEST_CASE(segment_writer_native_close_preserves_borrowed_blocks) {
    co_await with_installation(
      68,
      [](auto& files, auto& owner, const auto& spec, auto& budget, auto drive) {
          return storage::testing::segment_writer_contract::abandoned_group<
            runtime::production::monotonic_clock>(
            files, owner, spec, budget, drive, true);
      },
      byte_count{48_MiB},
      resource::workload_class::foreground_protocol,
      64);
}

SEASTAR_TEST_CASE(segment_writer_native_seal) {
    co_await with_installation(
      68,
      [](auto& files, auto& owner, const auto& spec, auto& budget, auto drive) {
          return storage::testing::segment_writer_contract::seal_lifecycle<
            runtime::production::monotonic_clock>(
            files, owner, spec, budget, drive);
      },
      byte_count{48_MiB},
      resource::workload_class::foreground_protocol,
      64);
}

SEASTAR_TEST_CASE(segment_writer_native_empty_seal) {
    co_await with_installation(
      68,
      [](auto& files, auto& owner, const auto& spec, auto& budget, auto drive) {
          return storage::testing::segment_writer_contract::seal_lifecycle<
            runtime::production::monotonic_clock>(
            files, owner, spec, budget, drive, true);
      },
      byte_count{48_MiB},
      resource::workload_class::foreground_protocol,
      64);
}

SEASTAR_TEST_CASE(segment_writer_native_reserved_seal) {
    co_await with_installation(
      68,
      [](auto& files, auto& owner, const auto& spec, auto& budget, auto drive) {
          return storage::testing::segment_writer_contract::seal_lifecycle<
            runtime::production::monotonic_clock>(
            files, owner, spec, budget, drive, false, true);
      },
      byte_count{48_MiB},
      resource::workload_class::foreground_protocol,
      64);
}

SEASTAR_TEST_CASE(segment_writer_native_changed_seal_source) {
    co_await with_installation(
      68,
      [](auto& files, auto& owner, const auto& spec, auto& budget, auto drive) {
          return storage::testing::segment_writer_contract::seal_lifecycle<
            runtime::production::monotonic_clock>(
            files, owner, spec, budget, drive, false, false, true);
      },
      byte_count{48_MiB},
      resource::workload_class::foreground_protocol,
      64);
}

SEASTAR_TEST_CASE(segment_writer_native_immutable_empty_initial) {
    co_await with_installation(
      68,
      [](auto& files, auto& owner, const auto& spec, auto& budget, auto drive) {
          return storage::testing::segment_writer_contract::immutable_import<
            runtime::production::monotonic_clock>(
            files,
            owner,
            spec,
            budget,
            drive,
            storage::testing::segment_writer_contract::immutable_import_kind::
              empty_initial);
      },
      byte_count{48_MiB},
      resource::workload_class::foreground_protocol,
      64);
}

SEASTAR_TEST_CASE(segment_writer_native_immutable_sparse_rewrite) {
    co_await with_installation(
      68,
      [](auto& files, auto& owner, const auto& spec, auto& budget, auto drive) {
          return storage::testing::segment_writer_contract::immutable_import<
            runtime::production::monotonic_clock>(
            files,
            owner,
            spec,
            budget,
            drive,
            storage::testing::segment_writer_contract::immutable_import_kind::
              sparse_rewrite);
      },
      byte_count{48_MiB},
      resource::workload_class::foreground_protocol,
      64);
}

SEASTAR_TEST_CASE(segment_writer_native_immutable_dense_relocation) {
    co_await with_installation(
      68,
      [](auto& files, auto& owner, const auto& spec, auto& budget, auto drive) {
          return storage::testing::segment_writer_contract::immutable_import<
            runtime::production::monotonic_clock>(
            files,
            owner,
            spec,
            budget,
            drive,
            storage::testing::segment_writer_contract::immutable_import_kind::
              dense_relocation);
      },
      byte_count{48_MiB},
      resource::workload_class::foreground_protocol,
      64);
}

SEASTAR_TEST_CASE(segment_writer_native_immutable_removed_terminal) {
    co_await with_installation(
      68,
      [](auto& files, auto& owner, const auto& spec, auto& budget, auto drive) {
          return storage::testing::segment_writer_contract::immutable_import<
            runtime::production::monotonic_clock>(
            files,
            owner,
            spec,
            budget,
            drive,
            storage::testing::segment_writer_contract::immutable_import_kind::
              removed_terminal);
      },
      byte_count{48_MiB},
      resource::workload_class::foreground_protocol,
      64);
}

SEASTAR_TEST_CASE(segment_writer_native_immutable_empty_terminal) {
    co_await with_installation(
      68,
      [](auto& files, auto& owner, const auto& spec, auto& budget, auto drive) {
          return storage::testing::segment_writer_contract::immutable_import<
            runtime::production::monotonic_clock>(
            files,
            owner,
            spec,
            budget,
            drive,
            storage::testing::segment_writer_contract::immutable_import_kind::
              empty_terminal);
      },
      byte_count{48_MiB},
      resource::workload_class::foreground_protocol,
      64);
}

SEASTAR_TEST_CASE(segment_writer_native_unresolved_seal) {
    co_await with_installation(
      68,
      [](auto& files, auto& owner, const auto& spec, auto& budget, auto drive) {
          return storage::testing::segment_writer_contract::seal_lifecycle<
            runtime::production::monotonic_clock>(
            files, owner, spec, budget, drive, false, false, false, true);
      },
      byte_count{48_MiB},
      resource::workload_class::foreground_protocol,
      64);
}

SEASTAR_TEST_CASE(segment_writer_native_age) {
    co_await with_installation(
      68,
      [](auto& files, auto& owner, const auto& spec, auto& budget, auto drive) {
          return storage::testing::segment_qualification_contract::
            age_boundaries(files, owner, spec, budget, drive, false);
      },
      byte_count{48_MiB},
      resource::workload_class::foreground_protocol,
      64);
}

SEASTAR_TEST_CASE(segment_writer_native_age_overflow_restart) {
    co_await with_installation(
      68,
      [](auto& files, auto& owner, const auto& spec, auto& budget, auto drive) {
          return storage::testing::segment_qualification_contract::
            age_boundaries(files, owner, spec, budget, drive, true);
      },
      byte_count{48_MiB},
      resource::workload_class::foreground_protocol,
      64);
}

SEASTAR_TEST_CASE(segment_writer_native_completion_pressure) {
    co_await with_installation(
      68,
      [](auto& files, auto& owner, const auto& spec, auto& budget, auto drive) {
          return storage::testing::segment_qualification_contract::
            reserved_completion<runtime::production::monotonic_clock>(
              files, owner, spec, budget, drive);
      },
      byte_count{48_MiB},
      resource::workload_class::foreground_protocol,
      64);
}

SEASTAR_TEST_CASE(segment_writer_native_freeze_allocation_cuts) {
    for (std::size_t cut = 0; cut < 16; ++cut) {
        co_await with_installation(
          68,
          [cut](
            auto& files,
            auto& owner,
            const auto& spec,
            auto& budget,
            auto drive) {
              return storage::testing::segment_qualification_contract::
                freeze_allocation_cut<runtime::production::monotonic_clock>(
                  files, owner, spec, budget, drive, cut);
          },
          byte_count{48_MiB},
          resource::workload_class::foreground_protocol,
          64);
    }
}

SEASTAR_TEST_CASE(segment_writer_native_close_preflight) {
    co_await with_installation(
      68,
      [](auto& files, auto& owner, const auto& spec, auto& budget, auto drive) {
          return storage::testing::segment_qualification_contract::
            close_entered_preflight<runtime::production::monotonic_clock>(
              files, owner, spec, budget, drive, false);
      },
      byte_count{48_MiB},
      resource::workload_class::foreground_protocol,
      64);
}

SEASTAR_TEST_CASE(segment_writer_native_seal_preflight) {
    co_await with_installation(
      68,
      [](auto& files, auto& owner, const auto& spec, auto& budget, auto drive) {
          return storage::testing::segment_qualification_contract::
            close_entered_preflight<runtime::production::monotonic_clock>(
              files, owner, spec, budget, drive, true);
      },
      byte_count{48_MiB},
      resource::workload_class::foreground_protocol,
      64);
}

SEASTAR_TEST_CASE(
  segment_writer_native_preallocated_paged_seal_and_retained_results) {
    co_await with_installation(
      68,
      [](auto& files, auto& owner, const auto& spec, auto& budget, auto drive) {
          return storage::testing::segment_qualification_contract::
            paged_seal_and_retained_results<
              runtime::production::monotonic_clock>(
              files, owner, spec, budget, drive, true);
      },
      byte_count{48_MiB},
      resource::workload_class::foreground_protocol,
      64);
}

SEASTAR_TEST_CASE(segment_writer_native_paged_seal_and_retained_results) {
    co_await with_installation(
      68,
      [](auto& files, auto& owner, const auto& spec, auto& budget, auto drive) {
          return storage::testing::segment_qualification_contract::
            paged_seal_and_retained_results<
              runtime::production::monotonic_clock>(
              files, owner, spec, budget, drive);
      },
      byte_count{48_MiB},
      resource::workload_class::foreground_protocol,
      64);
}
