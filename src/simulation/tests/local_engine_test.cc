#include "src/bytes/test_allocation_profile.h"
#include "src/runtime/fault.h"
#include "src/runtime/testing/contracts/shard_timer.h"
#include "src/simulation/environment.h"
#include "src/simulation/fake_file.h"
#include "src/simulation/fake_file_test_support.h"
#include "src/simulation/fault_schedule.h"
#include "src/simulation/scheduler_driver.h"
#include "src/simulation/tests/local_store_fixture.h"
#include "src/simulation/virtual_time.h"
#include "src/storage/local_engine.h"
#include "src/storage/local_paths.h"
#include "src/storage/segment_lifecycle.h"
#include "src/storage/tests/local_append_contract.h"
#include "src/storage/tests/local_engine_contract.h"
#include "src/storage/tests/local_store_contract.h"
#include "src/storage/tests/wal_writer_contract.h"
#include "src/storage/workload_budget.h"

#include <seastar/testing/test_case.hh>

#include <boost/test/unit_test.hpp>

#include <algorithm>
#include <array>
#include <cstdint>
#include <cstdlib>
#include <exception>
#include <memory>
#include <new>
#include <optional>
#include <span>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

namespace {
using namespace kwaque;
using namespace kwaque::simulation;
using namespace kwaque::storage;
using namespace kwaque::storage::testing::store_contract;
using namespace kwaque::simulation::testing::local_store_fixture;

// Found by a run with nothing set to fail: creation order is deterministic, so
// a later environment makes the file the same object.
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
    // That next operation fails before its effect, with `detail`.
    [[nodiscard]] std::vector<fault_rule>
    fails(runtime::file_failure_detail detail) const {
        return {fails_at(1, point, object, writes + 1, detail)};
    }
    // That next write meets no space.
    [[nodiscard]] std::vector<fault_rule> no_space() const {
        return fails(runtime::file_failure_detail::no_space);
    }
};
// Answers every removal with `thrown`, when one is set.
class throwing_removals final {
public:
    using directory_cursor_type = fake_file_system::directory_cursor_type;
    explicit throwing_removals(fake_file_system& files)
      : files_(files) {}
    std::exception_ptr thrown;

    auto open(runtime::file_path path, runtime::file_open_options options) {
        return files_.open(std::move(path), options);
    }
    auto open_directory(runtime::file_path path) {
        return files_.open_directory(std::move(path));
    }
    auto exists(runtime::file_path path) {
        return files_.exists(std::move(path));
    }
    auto stat(runtime::file_path path) { return files_.stat(std::move(path)); }
    auto space(runtime::file_path path) {
        return files_.space(std::move(path));
    }
    auto
    list(runtime::file_path path, runtime::directory_listing_limits limits) {
        return files_.list(std::move(path), limits);
    }
    auto create_directories(runtime::file_path path) {
        return files_.create_directories(std::move(path));
    }
    seastar::future<runtime::result<void>>
    remove_file(runtime::file_path path) {
        if (thrown) std::rethrow_exception(thrown);
        return files_.remove_file(std::move(path));
    }
    auto remove_directory(runtime::file_path path) {
        return files_.remove_directory(std::move(path));
    }
    auto rename(
      runtime::file_path source,
      runtime::file_path destination,
      runtime::file_rename_policy policy) {
        return files_.rename(std::move(source), std::move(destination), policy);
    }
    auto sync_directory(runtime::file_path path) {
        return files_.sync_directory(std::move(path));
    }

private:
    fake_file_system& files_;
};
static_assert(runtime::file_system_backend<throwing_removals>);
// The WAL reads from a start's first write to its first write of the segment's
// data file; none when that span was not watched whole.
class wal_reads final {
public:
    explicit wal_reads(fake_file_system& files)
      : files_(&files)
      , seen_(std::make_shared<state>()) {}
    void watch(const local_device_spec& spec, const runtime::file_path& data) {
        auto& seen = *seen_;
        seen = {};
        seen.data = object_of(data.value());
        const auto buckets = take(take(local_paths::make(spec.root))
                                    .buckets(0, local_bucket_kind::wal));
        const auto under = take(
          fake_file_test_access::resolve(*files_, buckets.value()));
        for (const auto& bucket :
             take(fake_file_test_access::list(*files_, under))) {
            const auto directory = buckets.value() + "/" + bucket.name;
            for (const auto& entry : take(
                   fake_file_test_access::list(
                     *files_,
                     take(fake_file_test_access::resolve(*files_, directory)))))
                if (entry.name.ends_with(".wal"))
                    seen.wal.push_back(object_of(directory + "/" + entry.name));
        }
        BOOST_REQUIRE(!seen.wal.empty());
        fake_file_test_access::observe_reads(
          *files_,
          [seen = seen_](
            fake_object_id id, std::uint64_t, std::size_t) noexcept {
              if (!seen->begun || seen->ended) return;
              if (std::ranges::find(seen->wal, id.value()) != seen->wal.end())
                  ++seen->wal_reads;
              if (id.value() == seen->data) ++seen->data_reads;
          });
        fake_file_test_access::observe_writes(
          *files_,
          [seen = seen_](
            fake_object_id id, std::uint64_t, std::size_t) noexcept {
              seen->begun = true;
              if (id.value() == seen->data) seen->ended = true;
          });
    }
    [[nodiscard]] std::optional<std::uint64_t> reads() const {
        fake_file_test_access::observe_reads(*files_, {});
        fake_file_test_access::observe_writes(*files_, {});
        if (!seen_->ended || seen_->data_reads == 0) return std::nullopt;
        return seen_->wal_reads;
    }

private:
    struct state final {
        std::uint64_t data{0};
        std::vector<std::uint64_t> wal;
        std::uint64_t wal_reads{0}, data_reads{0};
        bool begun{false}, ended{false};
    };
    [[nodiscard]] std::uint64_t object_of(const std::string& path) const {
        return take(
                 fake_file_test_access::lookup(
                   *files_,
                   take(fake_file_test_access::resolve(*files_, path))))
          .value();
    }
    fake_file_system* files_;
    std::shared_ptr<state> seen_;
};
} // namespace

SEASTAR_TEST_CASE(local_engine_fake_started_and_restarted) {
    co_await with_reserved_store([](auto&&... shared) {
        return storage::testing::local_engine_contract::started_and_restarted<
          simulation::monotonic_clock>(shared...);
    });
}

SEASTAR_TEST_CASE(local_engine_fake_stopped_while_starting) {
    co_await with_reserved_store([](
                                   auto& files,
                                   auto& owner,
                                   auto& spec,
                                   auto& budget,
                                   auto& reserve,
                                   auto drive,
                                   auto& timer) {
        return storage::testing::local_engine_contract::stopped_while_starting<
          simulation::monotonic_clock>(
          files,
          owner,
          spec,
          budget,
          reserve,
          drive,
          timer,
          one_event{&drive.events});
    });
}

SEASTAR_TEST_CASE(local_engine_fake_prepared_restarted) {
    co_await with_reserved_store([](auto&&... shared) {
        return storage::testing::local_engine_contract::prepared_restarted<
          simulation::monotonic_clock>(shared...);
    });
}

SEASTAR_TEST_CASE(local_engine_fake_derived_segments) {
    co_await with_reserved_store([](auto&&... shared) {
        return storage::testing::local_engine_contract::derived_segments<
          simulation::monotonic_clock>(shared...);
    });
}

SEASTAR_TEST_CASE(local_engine_fake_decisions_retired_at_start) {
    co_await with_reserved_store(
      [](auto&&... shared) {
          return storage::testing::local_engine_contract::
            decisions_retired_at_start<simulation::monotonic_clock>(shared...);
      },
      {.long_run = true});
}

SEASTAR_TEST_CASE(local_engine_fake_recovered_sealed_while_running) {
    co_await with_reserved_store([](auto&&... shared) {
        return storage::testing::local_engine_contract::
          recovered_sealed_while_running<simulation::monotonic_clock>(
            shared...);
    });
}

SEASTAR_TEST_CASE(local_engine_fake_failure_seal_holds_cutoff) {
    co_await with_reserved_store([](auto&&... shared) {
        return storage::testing::local_engine_contract::
          failure_seal_holds_cutoff<simulation::monotonic_clock>(shared...);
    });
}

SEASTAR_TEST_CASE(local_engine_fake_pending_decision_executed_at_start) {
    co_await with_reserved_store(
      [](auto&&... shared) {
          return storage::testing::local_engine_contract::
            pending_decision_executed_at_start<simulation::monotonic_clock>(
              shared...);
      },
      {.long_run = true});
}

SEASTAR_TEST_CASE(local_engine_fake_live_seal_withheld_on_control_device) {
    co_await with_reserved_store(
      [](auto&&... shared) {
          return storage::testing::local_engine_contract::
            live_seal_withheld_on_control_device<simulation::monotonic_clock>(
              shared...);
      },
      {.long_run = true});
}

SEASTAR_TEST_CASE(local_engine_fake_failure_seal_withheld_on_latched_device) {
    co_await with_reserved_store(
      [](auto&&... shared) {
          return storage::testing::local_engine_contract::
            failure_seal_withheld_on_latched_device<
              simulation::monotonic_clock>(shared...);
      },
      {.long_run = true});
}

// The segment on a data device of its own beside the store's.
SEASTAR_TEST_CASE(
  local_engine_fake_failure_seal_withheld_on_latched_data_device) {
    co_await with_reserved_store(
      [](
        auto& files,
        auto&,
        const local_device_spec& spec,
        workload_budget& budget,
        workload_budget& reserve,
        auto drive,
        auto& timer) -> seastar::future<> {
          const auto root = take(runtime::file_path::make("/kwaque/data"));
          take(co_await drive.lifecycle(files.create_directories(root)));
          take(
            fake_file_test_access::sync_directory(
              files, take(fake_file_test_access::resolve(files, "/kwaque"))));
          const auto data = specification(
            root, {1, 2}, 0x55, local_device_role::data);
          const std::array devices{spec, data};
          ownership_input both{devices};
          co_await storage::testing::local_engine_contract::
            failure_seal_withheld_on_latched_device<
              simulation::monotonic_clock>(
              files, both, spec, budget, reserve, drive, timer, &data);
      },
      {.long_run = true});
}

// The sync of the checkpoint bundles' directory after the rename fails for its
// device.
SEASTAR_TEST_CASE(local_engine_fake_checkpoint_failure_latches_device) {
    write_target found{.point = runtime::builtin_fault_point::directory_sync};
    co_await with_reserved_store([&found](auto& files, auto&&... shared) {
        return storage::testing::local_engine_contract::
          checkpoint_failure_latches_device<simulation::monotonic_clock>(
            files, shared..., found.finder(files));
    });
    BOOST_REQUIRE_NE(found.object, 0U);
    co_await with_store<true>(
      [](auto&&... shared) {
          return storage::testing::local_engine_contract::
            checkpoint_failure_latches_device<simulation::monotonic_clock>(
              shared..., [](const runtime::file_path&) { return true; });
      },
      {.faults = found.fails(runtime::file_failure_detail::device_io)});
}

SEASTAR_TEST_CASE(local_engine_fake_checkpoint_withheld_on_latched_device) {
    co_await with_reserved_store([](auto&&... shared) {
        return storage::testing::local_engine_contract::
          checkpoint_withheld_on_latched_device<simulation::monotonic_clock>(
            shared...);
    });
}

// A data device of its own beside the store's, on the same fake file system.
namespace {
template<typename Body>
auto with_data_device(Body body) {
    return [body](
             auto& files,
             auto&,
             const local_device_spec& spec,
             workload_budget& budget,
             workload_budget& reserve,
             auto drive,
             auto& timer) -> seastar::future<> {
        const auto root = take(runtime::file_path::make("/kwaque/data"));
        take(co_await drive.lifecycle(files.create_directories(root)));
        take(
          fake_file_test_access::sync_directory(
            files, take(fake_file_test_access::resolve(files, "/kwaque"))));
        const auto data = specification(
          root, {1, 2}, 0x55, local_device_role::data);
        const std::array devices{spec, data};
        ownership_input both{devices};
        co_await body(files, both, spec, data, budget, reserve, drive, timer);
    };
}
// A step of the removal fails for its device, as `which` says.
template<typename Found>
auto on_data_device(
  Found found, storage::testing::local_engine_contract::removal_failure which) {
    return with_data_device([found, which](
                              auto& files,
                              auto& owner,
                              const local_device_spec& spec,
                              const local_device_spec& data,
                              workload_budget& budget,
                              workload_budget& reserve,
                              auto drive,
                              auto& timer) {
        return storage::testing::local_engine_contract::
          live_seal_withheld_on_data_device<simulation::monotonic_clock>(
            files,
            owner,
            spec,
            data,
            budget,
            reserve,
            drive,
            timer,
            found(files),
            which);
    });
}
seastar::future<> live_seal_withheld_on_data_device(
  storage::testing::local_engine_contract::removal_failure which) {
    using storage::testing::local_engine_contract::removal_failure;
    write_target found{
      .point = which == removal_failure::rename
                 ? runtime::builtin_fault_point::file_rename
                 : runtime::builtin_fault_point::directory_sync};
    co_await with_reserved_store(
      on_data_device(
        [&found, which](auto& files) {
            return [finder = found.finder(files),
                    which](const runtime::file_path& removed) mutable {
                // The spare directory is made in the shard's directory.
                return finder(
                  which == removal_failure::rename
                    ? removed
                    : take(
                        runtime::file_path::make(
                          "/kwaque/data/shards/00000000")));
            };
        },
        which),
      {.long_run = true});
    BOOST_REQUIRE_NE(found.object, 0U);
    co_await with_store<true>(
      on_data_device(
        [](auto&) { return [](const runtime::file_path&) { return true; }; },
        which),
      {.faults = found.fails(runtime::file_failure_detail::device_io),
       .long_run = true});
}
} // namespace

SEASTAR_TEST_CASE(local_engine_fake_live_seal_withheld_on_data_device) {
    co_await live_seal_withheld_on_data_device(
      storage::testing::local_engine_contract::removal_failure::rename);
}

// The spare directory's making syncs the shard's directory, and that sync
// fails for the device.
SEASTAR_TEST_CASE(local_engine_fake_spare_directory_failure_latches_device) {
    co_await live_seal_withheld_on_data_device(
      storage::testing::local_engine_contract::removal_failure::
        spare_directory);
}

// A segment's write on a data device of its own is refused for want of
// permission.
SEASTAR_TEST_CASE(local_engine_fake_data_device_permission_sets_aside) {
    const auto detail = runtime::file_failure_detail::permission;
    write_target found{.point = runtime::builtin_fault_point::file_write};
    const auto run = [&found, detail](bool armed) {
        return with_data_device([&found, detail, armed](
                                  auto& files,
                                  auto& owner,
                                  const local_device_spec& spec,
                                  const local_device_spec& data,
                                  workload_budget& budget,
                                  workload_budget& reserve,
                                  auto drive,
                                  auto& timer) {
            auto finder = found.finder(files);
            return storage::testing::local_engine_contract::
              data_device_failure_sets_aside<simulation::monotonic_clock>(
                files,
                owner,
                spec,
                data,
                budget,
                reserve,
                drive,
                timer,
                [armed, finder](const runtime::file_path& path) mutable {
                    return armed || finder(path);
                },
                detail);
        });
    };
    co_await with_reserved_store(run(false), {.long_run = true});
    BOOST_REQUIRE_NE(found.object, 0U);
    co_await with_store<true>(
      run(true), {.faults = found.fails(detail), .long_run = true});
}

SEASTAR_TEST_CASE(local_engine_fake_removal_withheld_on_latched_device) {
    co_await with_reserved_store([](auto&&... shared) {
        return storage::testing::local_engine_contract::
          removal_withheld_on_latched_device<simulation::monotonic_clock>(
            shared...);
    });
}

SEASTAR_TEST_CASE(local_engine_fake_found_sealed_reported) {
    co_await with_reserved_store(
      [](auto&&... shared) {
          return storage::testing::local_engine_contract::found_sealed_reported<
            simulation::monotonic_clock>(shared...);
      },
      {.long_run = true});
}

// The recovered seal's first write to its data file after its decision meets no
// space.
SEASTAR_TEST_CASE(local_engine_fake_recovered_decision_carried_at_start) {
    write_target found;
    // Made on each run's file system, and kept here for as long as it runs.
    std::optional<wal_reads> watched;
    co_await with_reserved_store(
      [&found, &watched](auto& files, auto&&... shared) {
          watched.emplace(files);
          return storage::testing::local_engine_contract::
            recovered_decision_carried_at_start<simulation::monotonic_clock>(
              files, shared..., found.finder(files), *watched);
      },
      {.long_run = true});
    BOOST_REQUIRE_NE(found.object, 0U);
    co_await with_store<true>(
      [&watched](auto& files, auto&&... shared) {
          watched.emplace(files);
          return storage::testing::local_engine_contract::
            recovered_decision_carried_at_start<simulation::monotonic_clock>(
              files,
              shared...,
              [](const runtime::file_path&) { return true; },
              *watched);
      },
      {.faults = found.no_space(), .long_run = true});
}

SEASTAR_TEST_CASE(local_engine_fake_two_crashes_taken_in) {
    co_await with_reserved_store(
      [](auto&&... shared) {
          return storage::testing::local_engine_contract::two_crashes_taken_in<
            simulation::monotonic_clock>(shared...);
      },
      {.long_run = true});
}

// The failure seal's first write after its decision meets no space. With
// `stopped`, the shard is stopped and started again after the attempt;
// otherwise the same seal is asked again.
namespace {
seastar::future<> attempt_keeps_cutoff(bool stopped) {
    write_target found;
    co_await with_reserved_store(
      [&found, stopped](auto& files, auto&&... shared) {
          return storage::testing::local_engine_contract::
            failure_seal_attempt_keeps_cutoff<simulation::monotonic_clock>(
              files, shared..., found.finder(files), stopped);
      },
      {.long_run = true});
    BOOST_REQUIRE_NE(found.object, 0U);
    co_await with_store<true>(
      [stopped](auto&&... shared) {
          return storage::testing::local_engine_contract::
            failure_seal_attempt_keeps_cutoff<simulation::monotonic_clock>(
              shared...,
              [](const runtime::file_path&) { return true; },
              stopped);
      },
      {.faults = found.no_space(), .long_run = true});
}
} // namespace

SEASTAR_TEST_CASE(local_engine_fake_failure_seal_retried_keeps_cutoff) {
    co_await attempt_keeps_cutoff(false);
}

SEASTAR_TEST_CASE(local_engine_fake_failure_seal_attempt_left_to_start) {
    co_await attempt_keeps_cutoff(true);
}

SEASTAR_TEST_CASE(local_engine_fake_recovered_seals_take_sealed_places) {
    co_await with_reserved_store(
      [](auto&&... shared) {
          return storage::testing::local_engine_contract::
            recovered_seals_take_sealed_places<simulation::monotonic_clock>(
              shared...);
      },
      {.long_run = true});
}

SEASTAR_TEST_CASE(local_engine_fake_discard_retired_by_checkpoint) {
    co_await with_reserved_store([](auto&&... shared) {
        return storage::testing::local_engine_contract::
          discard_retired_by_checkpoint<simulation::monotonic_clock>(shared...);
    });
}

SEASTAR_TEST_CASE(local_engine_fake_restart_marks_told) {
    co_await with_reserved_store([](auto&&... shared) {
        return storage::testing::local_engine_contract::restart_marks_told<
          simulation::monotonic_clock>(shared...);
    });
}

SEASTAR_TEST_CASE(local_engine_fake_restart_mark_cadence) {
    co_await with_reserved_store([](auto&&... shared) {
        return storage::testing::local_engine_contract::restart_mark_cadence<
          simulation::monotonic_clock>(shared..., 10, true);
    });
}

SEASTAR_TEST_CASE(local_engine_fake_release_syncs_holders) {
    co_await with_reserved_store([](auto&&... shared) {
        return storage::testing::local_engine_contract::release_syncs_holders<
          simulation::monotonic_clock>(shared...);
    });
}

SEASTAR_TEST_CASE(local_engine_fake_release_held_back) {
    co_await with_reserved_store([](auto&&... shared) {
        return storage::testing::local_engine_contract::release_held_back<
          simulation::monotonic_clock>(shared...);
    });
}

// The release's write of the run the failing segment held meets no space. With
// `waiting`, a live seal waits for the one place meanwhile.
namespace {
seastar::future<> own_row(bool waiting) {
    write_target found;
    co_await with_reserved_store(
      [&found, waiting](auto& files, auto&&... shared) {
          return storage::testing::local_engine_contract::
            failure_seal_takes_its_own_row<simulation::monotonic_clock>(
              files, shared..., found.finder(files), waiting);
      });
    BOOST_REQUIRE_NE(found.object, 0U);
    co_await with_store<true>(
      [waiting](auto&&... shared) {
          return storage::testing::local_engine_contract::
            failure_seal_takes_its_own_row<simulation::monotonic_clock>(
              shared...,
              [](const runtime::file_path&) { return true; },
              waiting);
      },
      {.faults = found.no_space()});
}
} // namespace

SEASTAR_TEST_CASE(local_engine_fake_failure_seal_takes_its_own_row) {
    co_await own_row(false);
}

SEASTAR_TEST_CASE(local_engine_fake_places_told_for_pinned_cutoff) {
    co_await own_row(true);
}

SEASTAR_TEST_CASE(local_engine_fake_placed_by_default) {
    co_await with_reserved_store([](auto&&... shared) {
        return storage::testing::local_engine_contract::placed_by_default<
          simulation::monotonic_clock>(shared...);
    });
}

// The two kinds that read past the damage also run with a WAL unit of 4 KiB
// beside segments of 8 KiB, so a start that took the one unit for the other
// would misread either.
SEASTAR_TEST_CASE(local_engine_fake_damaged_head) {
    using damage = storage::testing::local_engine_contract::head_damage;
    using storage::testing::alignment;
    const std::array kinds{
      std::pair{damage::zeroed, alignment(8192)},
      std::pair{damage::flipped, alignment(8192)},
      std::pair{damage::junk, alignment(8192)},
      std::pair{damage::torn_header, alignment(8192)},
      std::pair{damage::torn_body, alignment(8192)},
      std::pair{damage::zeroed, alignment(4096)},
      std::pair{damage::junk, alignment(4096)}};
    for (const auto& [kind, unit] : kinds)
        co_await with_reserved_store(
          [kind, unit](
            auto& files,
            auto& owner,
            auto& spec,
            auto& budget,
            auto& reserve,
            auto drive,
            auto& timer) -> seastar::future<> {
              co_await storage::testing::local_engine_contract::damaged_head<
                simulation::monotonic_clock>(
                files,
                owner,
                spec,
                budget,
                reserve,
                drive,
                timer,
                kind,
                unit,
                crash_and_stop(files, drive));
          });
}

SEASTAR_TEST_CASE(local_engine_fake_damaged_certified_block) {
    using damage = storage::testing::local_engine_contract::block_damage;
    for (const auto kind :
         {damage::none, damage::wal_placed, damage::segment_placed})
        co_await with_reserved_store(
          [kind](
            auto& files,
            auto& owner,
            auto& spec,
            auto& budget,
            auto& reserve,
            auto drive,
            auto& timer) -> seastar::future<> {
              co_await storage::testing::local_engine_contract::
                damaged_certified_block<simulation::monotonic_clock>(
                  files,
                  owner,
                  spec,
                  budget,
                  reserve,
                  drive,
                  timer,
                  kind,
                  crash_and_stop(files, drive));
          });
}

SEASTAR_TEST_CASE(local_engine_fake_stale_control_record_refused) {
    co_await with_reserved_store([](auto&&... shared) {
        return storage::testing::local_engine_contract::
          stale_control_record_refused<simulation::monotonic_clock>(shared...);
    });
}

SEASTAR_TEST_CASE(local_engine_fake_stale_control_check_passes_spares) {
    co_await with_reserved_store([](auto&&... shared) {
        return storage::testing::local_engine_contract::
          stale_control_check_passes_spares<simulation::monotonic_clock>(
            shared...);
    });
}

SEASTAR_TEST_CASE(local_engine_fake_temporaries_removed_at_start) {
    co_await with_reserved_store([](auto&&... shared) {
        return storage::testing::local_engine_contract::
          temporaries_removed_at_start<simulation::monotonic_clock>(shared...);
    });
}

// temporaries_beyond_one_start runs natively only: it leaves 300 files,
// more than the fake store fixture's 256 objects.

SEASTAR_TEST_CASE(local_engine_fake_temporaries_kept_before_bootstrap) {
    co_await with_reserved_store([](auto&&... shared) {
        return storage::testing::local_engine_contract::
          temporaries_kept_before_bootstrap<simulation::monotonic_clock>(
            shared...);
    });
}

// The device is filled by a file beside the store, truncated to all its free
// bytes but those to keep.
namespace {
struct device_filler final {
    template<typename Driver>
    seastar::future<bool> operator()(
      fake_file_system& files,
      Driver drive,
      std::optional<std::uint64_t> keep) const {
        const auto root = take(runtime::file_path::make("/kwaque"));
        const auto filler = take(runtime::file_path::make("/kwaque/filler"));
        if (!keep) {
            take(co_await drive.lifecycle(files.remove_file(filler)));
            take(co_await drive.lifecycle(files.sync_directory(root)));
            co_return true;
        }
        const auto space = take(co_await drive.lifecycle(files.space(root)));
        BOOST_REQUIRE_GE(space.free().value(), *keep);
        auto file = take(
          co_await drive.lifecycle(files.open(
            filler,
            {.access = runtime::file_access::read_write,
             .create = true,
             .exclusive = true})));
        runtime::first_failure failed;
        failed.observe(
          co_await drive.lifecycle(
            file.truncate(space.free().value() - *keep)));
        failed.observe(co_await drive.lifecycle(file.close()));
        take(failed.outcome());
        const auto left = take(co_await drive.lifecycle(files.space(root)));
        BOOST_REQUIRE_EQUAL(left.free().value(), *keep);
        co_return true;
    }
};
} // namespace

// At the engine's defaults the control reserve is 20 units of 64 KiB: 13 pages,
// a root, four control records, a decision and a directory's block.
SEASTAR_TEST_CASE(local_engine_control_reserve_at_defaults) {
    checkpoint_limits limits{
      .metadata = storage::testing::store_contract::limits()};
    limits.pins.segments = 2 * segment_table_config{}.maximum_writable;
    const auto alignment
      = storage::testing::wal_writer_contract::with_defaults().alignment;
    const auto bytes = take(control_reserve_bytes(
      limits, alignment, alignment, codec::limits::defaults()));
    BOOST_REQUIRE_EQUAL(
      take(checkpoint_page_entries(
        limits.metadata, alignment, codec::limits::defaults())),
      240U);
    BOOST_REQUIRE_EQUAL(bytes.value(), 20U * 64_KiB);
    co_return;
}

SEASTAR_TEST_CASE(local_engine_fake_wal_files_held_across_starts) {
    co_await with_reserved_store([](auto&&... shared) {
        return storage::testing::local_engine_contract::
          wal_files_held_across_starts<simulation::monotonic_clock>(
            shared..., device_filler{});
    });
}

SEASTAR_TEST_CASE(local_engine_fake_failure_seal_wants_room_for_decision) {
    co_await with_reserved_store([](auto&&... shared) {
        return storage::testing::local_engine_contract::
          failure_seal_wants_room_for_decision<simulation::monotonic_clock>(
            shared..., device_filler{});
    });
}

// The body made ahead of a fresh file has its one flush refused for want of
// space, under a device that forgets what a failed flush covered.
namespace {
seastar::future<>
body_reused(std::vector<fault_rule> faults, std::uint64_t& object, bool finds) {
    co_await with_store<true>(
      [&object, finds](
        auto& files,
        auto& owner,
        auto& spec,
        auto& budget,
        auto& reserve,
        auto drive,
        auto& timer) -> seastar::future<> {
          co_await storage::testing::local_engine_contract::
            abandoned_body_reused<simulation::monotonic_clock>(
              files,
              owner,
              spec,
              budget,
              reserve,
              drive,
              timer,
              device_filler{},
              [&object, &files, finds](
                const std::optional<runtime::file_path>& body) {
                  if (!finds) return true;
                  BOOST_REQUIRE(body);
                  object = object_at(files, *body);
                  return false;
              },
              [&object, &files](const runtime::file_path& at) {
                  return object_at(files, at) == object;
              },
              crash_and_stop(files, drive));
      },
      {.faults = std::move(faults),
       .long_run = true,
       .failed_flush = fake_failed_flush::forget_file});
}
} // namespace

SEASTAR_TEST_CASE(local_engine_fake_abandoned_body_reused) {
    std::uint64_t object = 0;
    co_await body_reused({}, object, true);
    BOOST_REQUIRE_NE(object, 0U);
    co_await body_reused(
      {fails_at(
        1,
        runtime::builtin_fault_point::file_flush,
        object,
        1,
        runtime::file_failure_detail::no_space)},
      object,
      false);
}

SEASTAR_TEST_CASE(local_engine_fake_rotation_refused_for_space) {
    co_await with_reserved_store([](auto&&... shared) {
        using storage::testing::local_engine_contract::space_refusal_end;
        return storage::testing::local_engine_contract::
          rotation_refused_for_space<simulation::monotonic_clock>(
            shared..., space_refusal_end::room_given_back, device_filler{});
    });
}

// Each spare's next open is refused for want of descriptors.
SEASTAR_TEST_CASE(local_engine_fake_spare_refused_keeps_count) {
    std::vector<std::pair<std::uint64_t, std::uint64_t>> found;
    co_await with_reserved_store([&found](auto& files, auto&&... shared) {
        return storage::testing::local_engine_contract::
          spare_refused_keeps_count<simulation::monotonic_clock>(
            files,
            shared...,
            [&found, &files](const std::vector<runtime::file_path>& spares) {
                for (const auto& path : spares) {
                    const auto object = take(
                      fake_file_test_access::lookup(
                        files,
                        take(
                          fake_file_test_access::resolve(
                            files, path.value()))));
                    found.emplace_back(
                      object.value(),
                      take(
                        fake_file_test_access::occurrences(
                          files,
                          object,
                          runtime::builtin_fault_point::file_open)));
                }
                return false;
            });
    });
    BOOST_REQUIRE_EQUAL(found.size(), 3U);
    std::vector<fault_rule> faults;
    for (std::size_t i = 0; i != found.size(); ++i)
        faults.push_back(fails_at(
          i + 1,
          runtime::builtin_fault_point::file_open,
          found[i].first,
          found[i].second + 1,
          runtime::file_failure_detail::descriptor_limit));
    co_await with_store<true>(
      [](auto& files, auto&&... shared) {
          return storage::testing::local_engine_contract::
            spare_refused_keeps_count<simulation::monotonic_clock>(
              files, shared..., [](const std::vector<runtime::file_path>&) {
                  return true;
              });
      },
      {.faults = std::move(faults)});
}

// A checkpoint's bundle refused for want of space, with the control reserve
// held.
SEASTAR_TEST_CASE(local_engine_fake_bundle_published_in_reserve) {
    co_await with_reserved_store([](auto&&... shared) {
        return storage::testing::local_engine_contract::
          bundle_published_in_reserve<simulation::monotonic_clock>(
            shared..., device_filler{});
    });
}

SEASTAR_TEST_CASE(local_engine_fake_stopped_while_refused_for_space) {
    co_await with_reserved_store([](auto&&... shared) {
        using storage::testing::local_engine_contract::space_refusal_end;
        return storage::testing::local_engine_contract::
          rotation_refused_for_space<simulation::monotonic_clock>(
            shared..., space_refusal_end::stopped_while_full, device_filler{});
    });
}

// The spare a restart makes meets a failure in its making, as `how` says.
namespace {
seastar::future<>
spare_failed(storage::testing::local_engine_contract::spare_failure how) {
    using storage::testing::local_engine_contract::spare_failure;
    std::uint64_t object = 0;
    co_await with_reserved_store([&object, how](auto& files, auto&&... shared) {
        return storage::testing::local_engine_contract::wal_spare_failed<
          simulation::monotonic_clock>(
          files,
          shared...,
          how,
          [&object, &files](const std::optional<runtime::file_path>& made) {
              BOOST_REQUIRE(made);
              object = object_at(files, *made);
              return false;
          });
    });
    BOOST_REQUIRE_NE(object, 0U);
    // Refused at its first write, or failed at its one flush.
    const bool written = how == spare_failure::permission
                         || how == spare_failure::descriptors;
    std::vector<fault_rule> rules{
      written ? fails_at(
                  1,
                  runtime::builtin_fault_point::file_write,
                  object,
                  1,
                  how == spare_failure::permission
                    ? runtime::file_failure_detail::permission
                    : runtime::file_failure_detail::descriptor_limit)
              : fails_at(
                  1,
                  runtime::builtin_fault_point::file_flush,
                  object,
                  1,
                  how == spare_failure::device
                    ? runtime::file_failure_detail::device_io
                    : runtime::file_failure_detail::no_space)};
    if (how == spare_failure::space_left)
        rules.push_back(fails_at(
          2,
          runtime::builtin_fault_point::file_remove,
          object,
          1,
          runtime::file_failure_detail::device_io));
    co_await with_store<true>(
      [how](auto&&... shared) {
          return storage::testing::local_engine_contract::wal_spare_failed<
            simulation::monotonic_clock>(
            shared..., how, [](const std::optional<runtime::file_path>&) {
                return true;
            });
      },
      {.faults = std::move(rules)});
}
} // namespace

SEASTAR_TEST_CASE(local_engine_fake_wal_spare_failed_for_device) {
    co_await spare_failed(
      storage::testing::local_engine_contract::spare_failure::device);
}

SEASTAR_TEST_CASE(local_engine_fake_wal_spare_refused_for_permission) {
    co_await spare_failed(
      storage::testing::local_engine_contract::spare_failure::permission);
}

SEASTAR_TEST_CASE(local_engine_fake_wal_spare_refused_for_descriptors) {
    co_await spare_failed(
      storage::testing::local_engine_contract::spare_failure::descriptors);
}

SEASTAR_TEST_CASE(local_engine_fake_wal_spare_left_unlinked) {
    co_await spare_failed(
      storage::testing::local_engine_contract::spare_failure::space_left);
}

SEASTAR_TEST_CASE(local_engine_fake_wal_body_failed_for_device) {
    std::uint64_t object = 0;
    co_await with_reserved_store([&object](auto& files, auto&&... shared) {
        return storage::testing::local_engine_contract::wal_body_failed<
          simulation::monotonic_clock>(
          files,
          shared...,
          [&object, &files](const std::optional<runtime::file_path>& body) {
              BOOST_REQUIRE(body);
              object = object_at(files, *body);
              return false;
          });
    });
    BOOST_REQUIRE_NE(object, 0U);
    co_await with_store<true>(
      [](auto&&... shared) {
          return storage::testing::local_engine_contract::wal_body_failed<
            simulation::monotonic_clock>(
            shared...,
            [](const std::optional<runtime::file_path>&) { return true; });
      },
      {.faults = {fails_at(
         1,
         runtime::builtin_fault_point::file_flush,
         object,
         1,
         runtime::file_failure_detail::device_io)}});
}

// Whether a sweep takes every cut where it otherwise samples them: the
// nightly run's setting (KWAQUE_FULL_SWEEPS).
namespace {
bool full_sweeps() { return std::getenv("KWAQUE_FULL_SWEEPS") != nullptr; }
} // namespace

// A removal cut after every number of scheduler events, with unsynced names
// reverting at the crash or all surviving.
SEASTAR_TEST_CASE(local_engine_fake_removal_crash_at_every_cut) {
    for (const auto survive : {false, true}) {
        const auto crash = survive ? std::optional{fake_crash_policy{
                                       .namespace_percent = 100}}
                                   : std::nullopt;
        // Every cut where names revert, the ordinary crash; every third
        // one where they all survive, and every one under full sweeps.
        const std::uint32_t stride = survive && !full_sweeps() ? 3 : 1;
        bool finished = false;
        std::uint32_t cut = 0;
        for (; !finished && cut < 2048; cut += stride)
            co_await with_reserved_store(
              [cut, &finished](
                auto& files,
                auto& owner,
                auto& spec,
                auto& budget,
                auto& reserve,
                auto drive,
                auto& timer) -> seastar::future<> {
                  finished = co_await storage::testing::local_engine_contract::
                    removal_crash<simulation::monotonic_clock>(
                      files,
                      owner,
                      spec,
                      budget,
                      reserve,
                      drive,
                      timer,
                      cut,
                      one_event{&drive.events},
                      [&files] {
                          return fake_file_test_access::device_changes(files);
                      });
              },
              {.crash = crash});
        BOOST_REQUIRE(finished);
        BOOST_CHECK(cut > 8);
    }
}

// At some cut of each sweep, the pending removal keeps the directory a durable
// checkpoint names.
SEASTAR_TEST_CASE(
  local_engine_fake_removal_under_checkpoint_crash_at_every_cut) {
    for (const auto survive : {false, true}) {
        const auto crash = survive ? std::optional{fake_crash_policy{
                                       .namespace_percent = 100}}
                                   : std::nullopt;
        const std::uint32_t stride = survive && !full_sweeps() ? 3 : 1;
        bool finished = false;
        std::uint32_t cut = 0, named = 0;
        for (; !finished && cut < 2048; cut += stride)
            co_await with_reserved_store(
              [cut, &finished, &named](
                auto& files,
                auto& owner,
                auto& spec,
                auto& budget,
                auto& reserve,
                auto drive,
                auto& timer) -> seastar::future<> {
                  finished = co_await storage::testing::local_engine_contract::
                    removal_crash<simulation::monotonic_clock>(
                      files,
                      owner,
                      spec,
                      budget,
                      reserve,
                      drive,
                      timer,
                      cut,
                      one_event{&drive.events},
                      [&files] {
                          return fake_file_test_access::device_changes(files);
                      },
                      &named);
              },
              {.crash = crash});
        BOOST_TEST_MESSAGE(
          "removal under a durable checkpoint, names "
          << (survive ? "surviving" : "reverting") << ": " << cut / stride
          << " cuts, the directory kept for the checkpoint at " << named);
        BOOST_REQUIRE(finished);
        BOOST_REQUIRE_GT(named, 0U);
    }
}

// A segment's last block after a crash, damaged or not: the start's row
// says what follows its recovered boundary.
SEASTAR_TEST_CASE(local_engine_fake_last_block_damage_told) {
    for (const bool damaged : {false, true})
        co_await with_reserved_store(
          [damaged](
            auto& files,
            auto& owner,
            auto& spec,
            auto& budget,
            auto& reserve,
            auto drive,
            auto& timer) -> seastar::future<> {
              co_await storage::testing::local_engine_contract::
                last_block_damage_told<simulation::monotonic_clock>(
                  files,
                  owner,
                  spec,
                  budget,
                  reserve,
                  drive,
                  timer,
                  damaged,
                  crash_and_stop(files, drive));
          });
}

SEASTAR_TEST_CASE(local_engine_fake_decision_unlink_failed_at_start) {
    write_target found{.point = runtime::builtin_fault_point::file_remove};
    co_await with_reserved_store(
      [&found](auto& files, auto&&... shared) {
          return storage::testing::local_engine_contract::
            decision_unlink_failed_at_start<simulation::monotonic_clock>(
              files, shared..., found.finder(files));
      },
      {.long_run = true});
    BOOST_REQUIRE_NE(found.object, 0U);
    co_await with_store<true>(
      [](auto&&... shared) {
          return storage::testing::local_engine_contract::
            decision_unlink_failed_at_start<simulation::monotonic_clock>(
              shared..., [](const runtime::file_path&) { return true; });
      },
      {.faults = found.fails(runtime::file_failure_detail::device_io),
       .long_run = true});
}

// An exception of a family an operation expects is a failed unlink; any other
// is a defect. A removal that throws removes nothing.
SEASTAR_TEST_CASE(local_engine_fake_unlink_rethrows_what_it_does_not_know) {
    co_await with_local_store(
      [](auto& files, auto&, auto& spec, auto&, auto drive, auto&)
        -> seastar::future<> {
          const auto path = take(
            runtime::file_path::make(std::string{spec.root.value()} + "/x"));
          co_await write_bytes(files, path, "x", drive);
          throwing_removals throwing{files};
          throwing.thrown = std::make_exception_ptr(std::bad_alloc{});
          const auto refused = co_await drive.lifecycle(
            storage::detail::unlink_file(throwing, path));
          BOOST_REQUIRE(
            !refused && refused.error().code() == errc::resource_exhausted);
          throwing.thrown = std::make_exception_ptr(
            std::logic_error{"a removal broke its own invariant"});
          bool rethrown = false;
          try {
              static_cast<void>(co_await drive.lifecycle(
                storage::detail::unlink_file(throwing, path)));
          } catch (const std::logic_error&) {
              rethrown = true;
          }
          BOOST_REQUIRE_MESSAGE(
            rethrown,
            "an unlink answered an exception of no family it knows as a "
            "failed unlink");
          const bool kept = take(co_await drive.lifecycle(files.exists(path)));
          BOOST_REQUIRE(kept);
          throwing.thrown = nullptr;
          const bool gone = bool(co_await drive.lifecycle(
            storage::detail::unlink_file(throwing, path)));
          const bool left = take(co_await drive.lifecycle(files.exists(path)));
          BOOST_REQUIRE(gone && !left);
      });
}

// A segment's data-file flush fails for its device during a start, on the
// device that also holds the control record. With `crashed`, what the failed
// flush covered survives only where it was written again.
namespace {
seastar::future<> control_device_failure_fails_start(
  bool deciding, std::optional<fake_failed_flush> crashed = std::nullopt) {
    const bool forgets = crashed.has_value();
    write_target found{.point = runtime::builtin_fault_point::file_flush};
    if (!forgets)
        co_await with_reserved_store(
          [&found, deciding](auto& files, auto&&... shared) {
              return storage::testing::local_engine_contract::
                control_device_failure_fails_start<simulation::monotonic_clock>(
                  files, shared..., deciding, found.finder(files));
          },
          {.long_run = true});
    else
        co_await with_reserved_store(
          [&found, deciding](
            auto& files,
            auto& owner,
            auto& spec,
            auto& budget,
            auto& reserve,
            auto drive,
            auto& timer) {
              return storage::testing::local_engine_contract::
                control_device_failure_fails_start<simulation::monotonic_clock>(
                  files,
                  owner,
                  spec,
                  budget,
                  reserve,
                  drive,
                  timer,
                  deciding,
                  found.finder(files),
                  crash_and_stop(files, drive));
          },
          {.long_run = true});
    BOOST_REQUIRE_NE(found.object, 0U);
    if (!forgets) {
        co_await with_store<true>(
          [deciding](auto&&... shared) {
              return storage::testing::local_engine_contract::
                control_device_failure_fails_start<simulation::monotonic_clock>(
                  shared..., deciding, [](const runtime::file_path&) {
                      return true;
                  });
          },
          {.faults = found.fails(runtime::file_failure_detail::device_io),
           .long_run = true});
        co_return;
    }
    co_await with_store<true>(
      [deciding](
        auto& files,
        auto& owner,
        auto& spec,
        auto& budget,
        auto& reserve,
        auto drive,
        auto& timer) {
          return storage::testing::local_engine_contract::
            control_device_failure_fails_start<simulation::monotonic_clock>(
              files,
              owner,
              spec,
              budget,
              reserve,
              drive,
              timer,
              deciding,
              [](const runtime::file_path&) { return true; },
              crash_and_stop(files, drive));
      },
      {.faults = found.fails(runtime::file_failure_detail::device_io),
       .long_run = true,
       .failed_flush = *crashed});
}
} // namespace

SEASTAR_TEST_CASE(local_engine_fake_control_device_failure_carrying_out) {
    co_await control_device_failure_fails_start(true);
}

SEASTAR_TEST_CASE(local_engine_fake_control_device_failure_publishing) {
    co_await control_device_failure_fails_start(false);
}

SEASTAR_TEST_CASE(
  local_engine_fake_control_device_failure_carrying_out_retained) {
    co_await control_device_failure_fails_start(
      true, fake_failed_flush::retain);
}

SEASTAR_TEST_CASE(
  local_engine_fake_control_device_failure_carrying_out_reverted) {
    co_await control_device_failure_fails_start(
      true, fake_failed_flush::revert);
}

SEASTAR_TEST_CASE(
  local_engine_fake_control_device_failure_carrying_out_forgotten) {
    co_await control_device_failure_fails_start(
      true, fake_failed_flush::forget_file);
}

SEASTAR_TEST_CASE(
  local_engine_fake_control_device_failure_carrying_out_forgotten_device) {
    co_await control_device_failure_fails_start(
      true, fake_failed_flush::forget_device);
}

// The failure seal's one flush meets no space; asked again with room, it seals
// the segment.
namespace {
seastar::future<>
failure_seal_retried_after_failed_flush(fake_failed_flush mode) {
    write_target found{.point = runtime::builtin_fault_point::file_flush};
    co_await with_reserved_store(
      [&found](auto& files, auto&&... shared) {
          return storage::testing::local_engine_contract::
            failure_seal_attempt_keeps_cutoff<simulation::monotonic_clock>(
              files, shared..., found.finder(files), false);
      },
      {.long_run = true});
    BOOST_REQUIRE_NE(found.object, 0U);
    co_await with_store<true>(
      [](
        auto& files,
        auto& owner,
        auto& spec,
        auto& budget,
        auto& reserve,
        auto drive,
        auto& timer) {
          return storage::testing::local_engine_contract::
            failure_seal_attempt_keeps_cutoff<simulation::monotonic_clock>(
              files,
              owner,
              spec,
              budget,
              reserve,
              drive,
              timer,
              [](const runtime::file_path&) { return true; },
              false,
              crash_and_stop(files, drive));
      },
      {.faults = found.no_space(), .long_run = true, .failed_flush = mode});
}
} // namespace

SEASTAR_TEST_CASE(local_engine_fake_failure_seal_retried_after_retained_flush) {
    co_await failure_seal_retried_after_failed_flush(fake_failed_flush::retain);
}

SEASTAR_TEST_CASE(local_engine_fake_failure_seal_retried_after_reverted_flush) {
    co_await failure_seal_retried_after_failed_flush(fake_failed_flush::revert);
}

SEASTAR_TEST_CASE(
  local_engine_fake_failure_seal_retried_after_forgotten_flush) {
    co_await failure_seal_retried_after_failed_flush(
      fake_failed_flush::forget_file);
}

SEASTAR_TEST_CASE(
  local_engine_fake_failure_seal_retried_after_forgotten_device_flush) {
    co_await failure_seal_retried_after_failed_flush(
      fake_failed_flush::forget_device);
}

// A recovered seal's decision meets the sync of the decisions' directory
// failing for its device.
SEASTAR_TEST_CASE(local_engine_fake_decision_log_fence_told) {
    write_target found{.point = runtime::builtin_fault_point::directory_sync};
    co_await with_reserved_store(
      [&found](auto& files, auto&&... shared) {
          return storage::testing::local_engine_contract::
            decision_log_fence_told<simulation::monotonic_clock>(
              files, shared..., found.finder(files));
      },
      {.long_run = true});
    BOOST_REQUIRE_NE(found.object, 0U);
    co_await with_store<true>(
      [](auto&&... shared) {
          return storage::testing::local_engine_contract::
            decision_log_fence_told<simulation::monotonic_clock>(
              shared..., [](const runtime::file_path&) { return true; });
      },
      {.faults = found.fails(runtime::file_failure_detail::device_io),
       .long_run = true});
}

// The decision log's unlink of a retired decision throws a defect.
SEASTAR_TEST_CASE(local_engine_fake_retired_defect_kept) {
    co_await with_local_store(
      [](auto& files, auto& owner, auto& spec, auto& budget, auto drive, auto&)
        -> seastar::future<> {
          throwing_removals throwing{files};
          co_await storage::testing::local_engine_contract::retired_defect_kept(
            throwing,
            owner,
            spec,
            budget,
            drive,
            [&throwing](std::exception_ptr thrown) {
                throwing.thrown = std::move(thrown);
            });
      });
}

// A segment's barrier flush fails, with `detail`, for the device that holds the
// WAL and the control record.
namespace {
seastar::future<>
combined_device_segment_failure(runtime::file_failure_detail detail) {
    write_target found{.point = runtime::builtin_fault_point::file_flush};
    co_await with_reserved_store(
      [&found, detail](auto& files, auto&&... shared) {
          return storage::testing::local_engine_contract::
            combined_device_segment_failure<simulation::monotonic_clock>(
              files, shared..., found.finder(files), detail);
      });
    BOOST_REQUIRE_NE(found.object, 0U);
    co_await with_store<true>(
      [detail](auto&&... shared) {
          return storage::testing::local_engine_contract::
            combined_device_segment_failure<simulation::monotonic_clock>(
              shared...,
              [](const runtime::file_path&) { return true; },
              detail);
      },
      {.faults = found.fails(detail)});
}
} // namespace

SEASTAR_TEST_CASE(local_engine_fake_combined_device_segment_failure) {
    co_await combined_device_segment_failure(
      runtime::file_failure_detail::device_io);
}

SEASTAR_TEST_CASE(local_engine_fake_combined_device_segment_failure_unnamed) {
    co_await combined_device_segment_failure(
      runtime::file_failure_detail::unknown);
}

// A segment's creation meets its window's flush failing for the device that
// holds the WAL.
SEASTAR_TEST_CASE(local_engine_fake_creation_failure_latches_device) {
    write_target found{.point = runtime::builtin_fault_point::file_flush};
    co_await with_reserved_store([&found](auto& files, auto&&... shared) {
        return storage::testing::local_engine_contract::
          creation_failure_latches_device<simulation::monotonic_clock>(
            files, shared..., found.finder(files));
    });
    BOOST_REQUIRE_NE(found.object, 0U);
    BOOST_REQUIRE_NE(found.writes, 0U);
    co_await with_store<true>(
      [](auto&&... shared) {
          return storage::testing::local_engine_contract::
            creation_failure_latches_device<simulation::monotonic_clock>(
              shared..., [](const runtime::file_path&) { return true; });
      },
      {.faults = {fails_at(
         1,
         runtime::builtin_fault_point::file_flush,
         found.object,
         found.writes,
         runtime::file_failure_detail::device_io)}});
}

// The WAL's barrier flush fails for the device that holds it and the data, and
// does to what it covered what `mode` says.
namespace {
seastar::future<> combined_device_wal_failure(
  fake_failed_flush mode,
  runtime::file_failure_detail detail
  = runtime::file_failure_detail::device_io) {
    write_target found{.point = runtime::builtin_fault_point::file_flush};
    co_await with_reserved_store(
      [&found](
        auto& files,
        auto& owner,
        auto& spec,
        auto& budget,
        auto& reserve,
        auto drive,
        auto& timer) {
          return storage::testing::local_engine_contract::
            combined_device_wal_failure<simulation::monotonic_clock>(
              files,
              owner,
              spec,
              budget,
              reserve,
              drive,
              timer,
              found.finder(files),
              crash_and_stop(files, drive));
      },
      {.long_run = true});
    BOOST_REQUIRE_NE(found.object, 0U);
    co_await with_store<true>(
      [](
        auto& files,
        auto& owner,
        auto& spec,
        auto& budget,
        auto& reserve,
        auto drive,
        auto& timer) {
          return storage::testing::local_engine_contract::
            combined_device_wal_failure<simulation::monotonic_clock>(
              files,
              owner,
              spec,
              budget,
              reserve,
              drive,
              timer,
              [](const runtime::file_path&) { return true; },
              crash_and_stop(files, drive));
      },
      {.faults = found.fails(detail), .long_run = true, .failed_flush = mode});
}
} // namespace

SEASTAR_TEST_CASE(local_engine_fake_combined_device_wal_failure_retained) {
    co_await combined_device_wal_failure(fake_failed_flush::retain);
}

SEASTAR_TEST_CASE(local_engine_fake_combined_device_wal_failure_reverted) {
    co_await combined_device_wal_failure(fake_failed_flush::revert);
}

SEASTAR_TEST_CASE(local_engine_fake_combined_device_wal_failure_forgotten) {
    co_await combined_device_wal_failure(fake_failed_flush::forget_file);
}

SEASTAR_TEST_CASE(
  local_engine_fake_combined_device_wal_failure_forgotten_device) {
    co_await combined_device_wal_failure(fake_failed_flush::forget_device);
}

// An I/O failure of no known errno fails its device as an I/O error does.
SEASTAR_TEST_CASE(local_engine_fake_combined_device_wal_failure_unnamed) {
    co_await combined_device_wal_failure(
      fake_failed_flush::forget_device, runtime::file_failure_detail::unknown);
}

// The fresh flush of what a start wrote into a segment from the WAL fails for
// its device, as `mode` says.
namespace {
seastar::future<> recovered_flush_failed(fake_failed_flush mode) {
    write_target found{.point = runtime::builtin_fault_point::file_flush};
    co_await with_reserved_store(
      [&found](
        auto& files,
        auto& owner,
        auto& spec,
        auto& budget,
        auto& reserve,
        auto drive,
        auto& timer) {
          return storage::testing::local_engine_contract::
            recovered_flush_failed<simulation::monotonic_clock>(
              files,
              owner,
              spec,
              budget,
              reserve,
              drive,
              timer,
              found.finder(files),
              crash_and_stop(files, drive));
      },
      {.long_run = true});
    BOOST_REQUIRE_NE(found.object, 0U);
    co_await with_store<true>(
      [](
        auto& files,
        auto& owner,
        auto& spec,
        auto& budget,
        auto& reserve,
        auto drive,
        auto& timer) {
          return storage::testing::local_engine_contract::
            recovered_flush_failed<simulation::monotonic_clock>(
              files,
              owner,
              spec,
              budget,
              reserve,
              drive,
              timer,
              [](const runtime::file_path&) { return true; },
              crash_and_stop(files, drive));
      },
      {.faults = found.fails(runtime::file_failure_detail::device_io),
       .long_run = true,
       .failed_flush = mode});
}

// A segment barrier flush meets no space, as `mode` says. With `crashes` the
// device crashes after the barrier, else after a restart.
seastar::future<> segment_barrier_failed(fake_failed_flush mode, bool crashes) {
    write_target found{.point = runtime::builtin_fault_point::file_flush};
    co_await with_reserved_store(
      [&found, crashes](
        auto& files,
        auto& owner,
        auto& spec,
        auto& budget,
        auto& reserve,
        auto drive,
        auto& timer) {
          return storage::testing::local_engine_contract::
            segment_barrier_failed<simulation::monotonic_clock>(
              files,
              owner,
              spec,
              budget,
              reserve,
              drive,
              timer,
              found.finder(files),
              crashes,
              crash_and_stop(files, drive));
      },
      {.long_run = true});
    BOOST_REQUIRE_NE(found.object, 0U);
    co_await with_store<true>(
      [crashes](
        auto& files,
        auto& owner,
        auto& spec,
        auto& budget,
        auto& reserve,
        auto drive,
        auto& timer) {
          return storage::testing::local_engine_contract::
            segment_barrier_failed<simulation::monotonic_clock>(
              files,
              owner,
              spec,
              budget,
              reserve,
              drive,
              timer,
              [](const runtime::file_path&) { return true; },
              crashes,
              crash_and_stop(files, drive));
      },
      {.faults = found.no_space(), .long_run = true, .failed_flush = mode});
}

// A segment-placed group's barrier flush meets no space, as `mode` says.
seastar::future<> segment_placed_barrier_failed(fake_failed_flush mode) {
    const bool keeps = mode == fake_failed_flush::retain
                       || mode == fake_failed_flush::revert;
    write_target found{.point = runtime::builtin_fault_point::file_flush};
    co_await with_reserved_store(
      [&found, keeps](
        auto& files,
        auto& owner,
        auto& spec,
        auto& budget,
        auto& reserve,
        auto drive,
        auto& timer) {
          return storage::testing::local_engine_contract::
            segment_placed_barrier_failed<simulation::monotonic_clock>(
              files,
              owner,
              spec,
              budget,
              reserve,
              drive,
              timer,
              found.finder(files),
              keeps,
              crash_and_stop(files, drive));
      },
      {.long_run = true});
    BOOST_REQUIRE_NE(found.object, 0U);
    co_await with_store<true>(
      [keeps](
        auto& files,
        auto& owner,
        auto& spec,
        auto& budget,
        auto& reserve,
        auto drive,
        auto& timer) {
          return storage::testing::local_engine_contract::
            segment_placed_barrier_failed<simulation::monotonic_clock>(
              files,
              owner,
              spec,
              budget,
              reserve,
              drive,
              timer,
              [](const runtime::file_path&) { return true; },
              keeps,
              crash_and_stop(files, drive));
      },
      {.faults = found.no_space(), .long_run = true, .failed_flush = mode});
}
} // namespace

namespace {
// The contract's `watch`: the native writes to one file from the call on, as
// (position, length).
auto watched_writes(fake_file_system& files) {
    return [&files](const runtime::file_path& path) {
        using seen_type = std::vector<std::pair<std::uint64_t, std::uint64_t>>;
        auto seen = std::make_shared<seen_type>();
        seen->reserve(1024);
        auto lost = std::make_shared<bool>(false);
        const auto object = object_at(files, path);
        fake_file_test_access::observe_writes(
          files,
          [seen, lost, object](
            fake_object_id id, std::uint64_t at, std::size_t length) noexcept {
              if (id.value() != object) return;
              if (seen->size() == seen->capacity()) {
                  *lost = true;
                  return;
              }
              seen->emplace_back(at, length);
          });
        return [&files, seen, lost]() -> std::optional<seen_type> {
            fake_file_test_access::observe_writes(files, {});
            if (*lost)
                throw std::runtime_error{"more writes than were recorded"};
            return *seen;
        };
    };
}

// A failed barrier flush, then the failure seal and a crash. `held` says where
// the second batch's block ends.
seastar::future<> failure_seal_after_failed_barrier(
  fake_failed_flush mode,
  storage::testing::local_engine_contract::failed_barrier_block held) {
    write_target found{.point = runtime::builtin_fault_point::file_flush};
    co_await with_reserved_store(
      [&found, held](
        auto& files,
        auto& owner,
        auto& spec,
        auto& budget,
        auto& reserve,
        auto drive,
        auto& timer) {
          return storage::testing::local_engine_contract::
            failure_seal_after_failed_barrier<simulation::monotonic_clock>(
              files,
              owner,
              spec,
              budget,
              reserve,
              drive,
              timer,
              found.finder(files),
              crash_and_stop(files, drive),
              watched_writes(files),
              held);
      },
      {.long_run = true});
    BOOST_REQUIRE_NE(found.object, 0U);
    co_await with_store<true>(
      [held](
        auto& files,
        auto& owner,
        auto& spec,
        auto& budget,
        auto& reserve,
        auto drive,
        auto& timer) {
          return storage::testing::local_engine_contract::
            failure_seal_after_failed_barrier<simulation::monotonic_clock>(
              files,
              owner,
              spec,
              budget,
              reserve,
              drive,
              timer,
              [](const runtime::file_path&) { return true; },
              crash_and_stop(files, drive),
              watched_writes(files),
              held);
      },
      {.faults = found.no_space(), .long_run = true, .failed_flush = mode});
}

// The store fixture's, with a third budget of `restart_bytes` for the last
// start's recovery.
template<typename Func>
seastar::future<> with_restart_budget(
  byte_count restart_bytes,
  Func function,
  byte_count bytes = byte_count{32_MiB},
  std::uint32_t handles = 32,
  std::uint32_t tasks = 128,
  environment_options options = {.long_run = true}) {
    auto target = take(environment::make(config(std::move(options))));
    ordered_driver drive{target->event_scheduler()};
    co_await target->start();
    runtime::testing::shard_timer timer{target->timer(), target->deadlines()};
    std::exception_ptr first;
    try {
        auto foreground = target->resource_manager().acquire_workload(
          resource::workload_class::foreground_protocol);
        BOOST_REQUIRE_GE(foreground.hard_budget().value(), bytes.value());
        workload_budget budget{
          std::move(foreground),
          {.tasks = tasks, .bytes = bytes, .handles = handles},
          bytes::testing::charge};
        auto lease = target->resource_manager().acquire_workload(
          resource::workload_class::metadata);
        const auto share = std::min<std::uint64_t>(
          lease.hard_budget().value(), 8_MiB);
        workload_budget reserve{
          std::move(lease),
          {.tasks = 64, .bytes = byte_count{share}, .handles = 16},
          bytes::testing::charge};
        auto maintenance = target->resource_manager().acquire_workload(
          resource::workload_class::maintenance);
        BOOST_REQUIRE_GE(
          maintenance.hard_budget().value(), restart_bytes.value());
        workload_budget restart{
          std::move(maintenance),
          {.tasks = 128, .bytes = restart_bytes, .handles = 32},
          bytes::testing::charge};
        auto& files = target->file_system();
        const auto root = take(runtime::file_path::make("/kwaque/store"));
        take(co_await drive.lifecycle(files.create_directories(root)));
        take(
          fake_file_test_access::sync_directory(
            files, take(fake_file_test_access::resolve(files, "/kwaque"))));
        const auto spec = specification(root, {1, 1}, 68);
        const std::array specs{spec};
        ownership_input owner{specs};
        co_await function(
          files, owner, spec, budget, reserve, restart, drive, timer);
        require(
          fake_file_test_access::open_handles(target->file_system()) == 0
            && target->file_system().pending_operations() == 0,
          "a store left a file open or an operation pending");
        require(
          budget.snapshot().tasks == 0 && budget.snapshot().bytes == 0
            && reserve.snapshot().tasks == 0 && reserve.snapshot().bytes == 0
            && restart.snapshot().tasks == 0 && restart.snapshot().bytes == 0,
          "a store left a budget charged");
    } catch (...) {
        first = std::current_exception();
    }
    co_await drive.lifecycle(target->stop());
    if (first) std::rethrow_exception(first);
}
} // namespace

// A start that writes 8,192 batches again keeps nothing that grows with the
// PREPAREs, under the least budget it passes with and 1 MiB.
SEASTAR_TEST_CASE(local_engine_fake_wal_held_batches_rewritten_within_budget) {
    constexpr std::uint32_t batches = 8192;
    constexpr byte_count bytes{7_MiB + 624_KiB};
    co_await with_restart_budget(
      bytes,
      [](
        auto& files,
        auto& owner,
        auto& spec,
        auto& budget,
        auto& reserve,
        auto& restart,
        auto drive,
        auto& timer) {
          return storage::testing::local_engine_contract::
            wal_held_batches_rewritten_within_budget<
              simulation::monotonic_clock>(
              files,
              owner,
              spec,
              budget,
              reserve,
              restart,
              drive,
              timer,
              batches,
              crash_and_stop(files, drive));
      });
}

// A start that fills a held run from the WAL holds at most the tail passes'
// window of its PREPAREs and one write, the same at 32, 64 and 96 batches.
SEASTAR_TEST_CASE(local_engine_fake_held_run_tail_written_within_budget) {
    constexpr std::uint32_t blocks = 64;
    constexpr byte_count bytes{6_MiB + 544_KiB};
    co_await with_restart_budget(
      bytes,
      [](
        auto& files,
        auto& owner,
        auto& spec,
        auto& budget,
        auto& reserve,
        auto& restart,
        auto drive,
        auto& timer) {
          return storage::testing::local_engine_contract::
            held_run_tail_written_within_budget<simulation::monotonic_clock>(
              files,
              owner,
              spec,
              budget,
              reserve,
              restart,
              drive,
              timer,
              blocks,
              60000,
              crash_and_stop(files, drive));
      },
      byte_count{64_MiB});
}

namespace {
// Advances what is pending by one scheduler event and the tasks it wakes;
// false once it is done or nothing is left to advance.
template<typename Driver>
auto one_settled_event(Driver drive) {
    return [drive](auto& pending) -> seastar::future<bool> {
        co_await runtime::testing::drain_reactor_tasks();
        if (pending.available() || drive.events.pending_events() == 0)
            co_return false;
        simulation::testing::scheduler_driver_detail::run_next_batch(
          drive.events, 1);
        co_await runtime::testing::drain_reactor_tasks();
        co_return true;
    };
}

// A failure seal over a held run of `blocks` batches of 60,000 bytes under
// the store fixture's budget, and the seal's need.
seastar::future<std::uint64_t>
failure_seal_over_held_run(std::uint32_t blocks) {
    std::uint64_t most = 0;
    co_await with_reserved_store(
      [blocks, &most](
        auto& files,
        auto& owner,
        auto& spec,
        auto& budget,
        auto& reserve,
        auto drive,
        auto& timer) {
          const auto step = one_settled_event(drive);
          return storage::testing::local_engine_contract::
            failure_seal_over_held_run<simulation::monotonic_clock>(
              files,
              owner,
              spec,
              budget,
              reserve,
              drive,
              timer,
              blocks,
              60000,
              step,
              most);
      },
      {.long_run = true});
    co_return most;
}
} // namespace

// A failure seal holds one write of 1 MiB, never the run whole: at most 6 MiB
// over 96 batches.
SEASTAR_TEST_CASE(local_engine_fake_failure_seal_over_held_run) {
    const auto most = co_await failure_seal_over_held_run(96);
    BOOST_REQUIRE_LE(most, 6_MiB);
}

// Over a short held run, the failure seal sizes its write to the extent, not
// its 1 MiB limit.
SEASTAR_TEST_CASE(local_engine_fake_failure_seal_over_short_held_run) {
    const auto most = co_await failure_seal_over_held_run(2);
    BOOST_REQUIRE_LE(most, byte_count{4_MiB + 512_KiB}.value());
}

namespace {
// A start that writes again `batches` small intact batches, and its need of its
// restart budget.
seastar::future<std::uint64_t> merge_over_short_run(std::uint32_t batches) {
    std::uint64_t most = 0;
    co_await with_restart_budget(
      byte_count{11_MiB},
      [batches, &most](
        auto& files,
        auto& owner,
        auto& spec,
        auto& budget,
        auto& reserve,
        auto& restart,
        auto drive,
        auto& timer) {
          return storage::testing::local_engine_contract::
            wal_held_batches_rewritten_within_budget<
              simulation::monotonic_clock>(
              files,
              owner,
              spec,
              budget,
              reserve,
              restart,
              drive,
              timer,
              batches,
              crash_and_stop(files, drive),
              one_settled_event(drive),
              &most);
      });
    co_return most;
}
// A start that fills a lost held run of `blocks` batches from the WAL with a
// 2 MiB restart write, and its need of its restart budget.
seastar::future<std::uint64_t> tail_over_short_run(std::uint32_t blocks) {
    std::uint64_t most = 0;
    co_await with_restart_budget(
      byte_count{11_MiB},
      [blocks, &most](
        auto& files,
        auto& owner,
        auto& spec,
        auto& budget,
        auto& reserve,
        auto& restart,
        auto drive,
        auto& timer) {
          return storage::testing::local_engine_contract::
            held_run_tail_written_within_budget<simulation::monotonic_clock>(
              files,
              owner,
              spec,
              budget,
              reserve,
              restart,
              drive,
              timer,
              blocks,
              60000,
              crash_and_stop(files, drive),
              byte_count{2 * storage::detail::recovery_write_bytes},
              one_settled_event(drive),
              &most);
      },
      byte_count{64_MiB});
    co_return most;
}
} // namespace

// A merge over 2 small intact batches sizes its write to the extent, not to
// the 1 MiB restart write.
SEASTAR_TEST_CASE(local_engine_fake_merge_write_sized_to_short_run) {
    const auto most = co_await merge_over_short_run(2);
    BOOST_TEST_MESSAGE("merge need " << most);
    BOOST_REQUIRE_LE(most, byte_count{3_MiB + 736_KiB}.value());
}

// A tail walk over a short lost held run sizes its write to the extent, not the
// restart write's limit.
SEASTAR_TEST_CASE(local_engine_fake_tail_write_sized_to_short_run) {
    const auto most = co_await tail_over_short_run(2);
    BOOST_TEST_MESSAGE("tail need " << most);
    BOOST_REQUIRE_LE(most, byte_count{4_MiB + 848_KiB}.value());
}

namespace {
using tail_damage = storage::testing::local_engine_contract::tail_damage;
// A start over `segments` segments whose tails hold `batches` PREPAREs each,
// under a restart budget of `bytes`, and what it wrote back. With `most`,
// `most` is its need.
seastar::future<std::string> streamed_tail(
  std::uint32_t segments,
  std::uint32_t batches,
  tail_damage damage,
  byte_count bytes,
  std::uint64_t* most = nullptr) {
    std::string written;
    const auto crash = damage == tail_damage::first_granule_zeroed
                         ? std::optional{fake_crash_policy{
                             .data_percent = 100, .eof_percent = 100}}
                         : std::nullopt;
    co_await with_restart_budget(
      bytes,
      [segments, batches, damage, most, &written](
        auto& files,
        auto& owner,
        auto& spec,
        auto& budget,
        auto& reserve,
        auto& restart,
        auto drive,
        auto& timer) -> seastar::future<> {
          using storage::testing::local_engine_contract::
            wal_held_tail_streamed_within_budget;
          if (most)
              written = co_await wal_held_tail_streamed_within_budget<
                simulation::monotonic_clock>(
                files,
                owner,
                spec,
                budget,
                reserve,
                restart,
                drive,
                timer,
                segments,
                batches,
                damage,
                crash_and_stop(files, drive),
                one_settled_event(drive),
                most);
          else
              written = co_await wal_held_tail_streamed_within_budget<
                simulation::monotonic_clock>(
                files,
                owner,
                spec,
                budget,
                reserve,
                restart,
                drive,
                timer,
                segments,
                batches,
                damage,
                crash_and_stop(files, drive));
      },
      byte_count{32_MiB},
      32,
      128,
      {.crash = crash, .long_run = true});
    co_return written;
}
} // namespace

// A tail of 16,384 lost PREPAREs is kept as a span and read again from the WAL,
// never as an entry per PREPARE: the start fits 8 MiB and 416 KiB.
SEASTAR_TEST_CASE(
  local_engine_fake_wal_held_tail_streamed_within_budget_unsynced_lost) {
    static_cast<void>(co_await streamed_tail(
      1, 16384, tail_damage::unsynced_lost, byte_count{8_MiB + 416_KiB}));
}

// The tail begins at the segment's first block, and every run after it is found
// intact and written again.
SEASTAR_TEST_CASE(
  local_engine_fake_wal_held_tail_streamed_within_budget_first_granule_zeroed) {
    static_cast<void>(co_await streamed_tail(
      1,
      16384,
      tail_damage::first_granule_zeroed,
      byte_count{8_MiB + 416_KiB}));
}

// Each start writes back what a store whose runs were all synced holds,
// including interleaved tails read in one WAL interval.
SEASTAR_TEST_CASE(local_engine_fake_tails_written_back) {
    for (const auto [segments, batches] :
         {std::pair{1U, 64U}, std::pair{1U, 65U}, std::pair{2U, 65U}}) {
        const auto lost = co_await streamed_tail(
          segments, batches, tail_damage::unsynced_lost, byte_count{11_MiB});
        const auto synced = co_await streamed_tail(
          segments, batches, tail_damage::none, byte_count{11_MiB});
        BOOST_REQUIRE_MESSAGE(
          lost == synced,
          "a start over " << segments << " tails of " << batches
                          << " PREPAREs did not write back what the writer "
                             "wrote");
    }
}

namespace {
// A device as deep as a store of `segments` segment writers and its WAL may
// submit at once, on a shard that holds that many writers.
environment_options held_store_device(std::uint32_t segments) {
    const auto store
      = storage::testing::local_engine_contract::streamed_tail_configuration();
    const auto writes = segments * store.writer.concurrent_writes
                        + store.wal.maximum_descriptors;
    return {
      .long_run = true,
      .maximum_objects = 256 + 16 * segments,
      .maximum_open_handles = 64 + segments,
      .maximum_pending_operations = std::min(
        writes + segments + 16, maximum_fake_pending_operations),
      .maximum_pending_writes = std::min(
        writes, maximum_fake_pending_operations),
      .resource_total_memory = byte_count{std::max<std::uint64_t>(
        2_GiB, std::uint64_t{segments} * 32_MiB)},
      .total_events = std::max<std::uint32_t>(100000, segments * 1500)};
}
} // namespace

// A merge keeps one pool of fixed records for every segment: held runs in 64
// segments fit the budget that 16 do.
SEASTAR_TEST_CASE(local_engine_fake_held_runs_within_budget) {
    for (const std::uint32_t segments : {16U, 64U}) {
        std::uint64_t most = 0;
        co_await with_restart_budget(
          byte_count{9_MiB + 672_KiB},
          [segments, &most](
            auto& files,
            auto& owner,
            auto& spec,
            auto& budget,
            auto& reserve,
            auto& restart,
            auto drive,
            auto& timer) {
              return storage::testing::local_engine_contract::
                held_runs_across_segments<simulation::monotonic_clock>(
                  files,
                  owner,
                  spec,
                  budget,
                  reserve,
                  restart,
                  drive,
                  timer,
                  segments,
                  400,
                  std::nullopt,
                  crash_and_stop(files, drive),
                  one_settled_event(drive),
                  &most);
          },
          byte_count{segments * 6_MiB + 32_MiB},
          2 * segments + 32,
          8192,
          held_store_device(segments));
        BOOST_TEST_MESSAGE(
          "held runs in " << segments << " segments: restart need " << most);
    }
}

namespace {
// The contract's `count`: native writes to any of some files from the call on,
// until another count begins.
auto counted_writes(fake_file_system& files) {
    return [&files](std::span<const runtime::file_path> paths) {
        auto count = std::make_shared<std::uint64_t>(0);
        auto objects = std::make_shared<std::vector<std::uint64_t>>();
        for (const auto& path : paths)
            objects->push_back(object_at(files, path));
        fake_file_test_access::observe_writes(
          files,
          [count,
           objects](fake_object_id id, std::uint64_t, std::size_t) noexcept {
              if (std::ranges::find(*objects, id.value()) != objects->end())
                  ++*count;
          });
        return [count] { return *count; };
    };
}

// The contract's `count`: the bytes the fake reads of a file from the call on,
// until another count begins.
auto counted_reads(fake_file_system& files) {
    return [&files](const runtime::file_path& path) {
        using extent = std::pair<std::uint64_t, std::uint64_t>;
        auto reads = std::make_shared<std::vector<extent>>();
        const auto object = object_at(files, path);
        fake_file_test_access::observe_reads(
          files,
          [reads, object](
            fake_object_id id,
            std::uint64_t position,
            std::size_t length) noexcept {
              if (id.value() == object) reads->emplace_back(position, length);
          });
        return [reads](std::uint64_t begin, std::uint64_t end) {
            std::uint64_t bytes = 0;
            for (const auto& [at, length] : *reads) {
                const auto from = std::max(at, begin);
                const auto to = std::min(at + length, end);
                if (from < to) bytes += to - from;
            }
            return bytes;
        };
    };
}
} // namespace

namespace {
// What a start over `segments` interleaved tails of `batches` lost PREPAREs
// each read of the WAL.
seastar::future<storage::testing::local_engine_contract::tails_read>
tails_read(std::uint32_t segments, std::uint32_t batches) {
    storage::testing::local_engine_contract::tails_read read;
    co_await with_restart_budget(
      byte_count{12_MiB},
      [segments, batches, &read](
        auto& files,
        auto& owner,
        auto& spec,
        auto& budget,
        auto& reserve,
        auto& restart,
        auto drive,
        auto& timer) -> seastar::future<> {
          read = co_await storage::testing::local_engine_contract::
            wal_read_by_tails<simulation::monotonic_clock>(
              files,
              owner,
              spec,
              budget,
              reserve,
              restart,
              drive,
              timer,
              segments,
              batches,
              crash_and_stop(files, drive),
              counted_reads(files));
          fake_file_test_access::observe_reads(files, {});
      },
      byte_count{segments * 6_MiB + 32_MiB},
      2 * segments + 32,
      8192,
      held_store_device(segments));
    co_return read;
}
} // namespace

// A start reads the WAL as its merge does and the union of the tails' spans
// twice more; never once for each tail.
SEASTAR_TEST_CASE(local_engine_fake_interleaved_tails_read_once) {
    for (const auto [segments, batches] :
         {std::pair{8U, 128U}, std::pair{64U, 4U}}) {
        const auto read = co_await tails_read(segments, batches);
        const auto window = storage::testing::local_engine_contract::
                              streamed_tail_configuration()
                                .merge.wal.reader.window_bytes.value();
        const auto scans = 2 * (read.file_bytes + window);
        const auto tails = 2 * (read.content + window);
        BOOST_TEST_MESSAGE(
          segments << " tails of " << batches << ": " << read.bytes
                   << " WAL bytes read, file " << read.file_bytes
                   << ", content " << read.content);
        BOOST_REQUIRE_MESSAGE(
          read.bytes <= scans + tails,
          "a start read " << read.bytes
                          << " WAL bytes, more than two scans of the WAL and "
                             "two reads of its tails' span allow ("
                          << scans << " and " << tails << ") over " << segments
                          << " tails of " << batches);
    }
}

namespace {
// A start over `segments` interleaved tails of four lost PREPAREs each under a
// restart budget of `bytes`. With `most`, `most` is its need.
seastar::future<> short_tails(
  std::uint32_t segments, byte_count bytes, std::uint64_t* most = nullptr) {
    co_await with_restart_budget(
      bytes,
      [segments, most](
        auto& files,
        auto& owner,
        auto& spec,
        auto& budget,
        auto& reserve,
        auto& restart,
        auto drive,
        auto& timer) -> seastar::future<> {
          using storage::testing::local_engine_contract::
            wal_held_tail_streamed_within_budget;
          if (most)
              static_cast<void>(co_await wal_held_tail_streamed_within_budget<
                                simulation::monotonic_clock>(
                files,
                owner,
                spec,
                budget,
                reserve,
                restart,
                drive,
                timer,
                segments,
                4,
                tail_damage::unsynced_lost,
                crash_and_stop(files, drive),
                one_settled_event(drive),
                most));
          else
              static_cast<void>(co_await wal_held_tail_streamed_within_budget<
                                simulation::monotonic_clock>(
                files,
                owner,
                spec,
                budget,
                reserve,
                restart,
                drive,
                timer,
                segments,
                4,
                tail_damage::unsynced_lost,
                crash_and_stop(files, drive)));
      },
      byte_count{segments * 6_MiB + 32_MiB},
      2 * segments + 32,
      8192,
      held_store_device(segments));
}
} // namespace

// Short tails in 64 and 256 segments fit one restart budget: nothing grows with
// the PREPAREs.
SEASTAR_TEST_CASE(local_engine_fake_short_tails_within_budget) {
    for (const std::uint32_t segments : {64U, 256U})
        co_await short_tails(segments, byte_count{9_MiB + 256_KiB});
}

namespace {
// What a start over the store of tails_read_apart() read of its WAL.
seastar::future<storage::testing::local_engine_contract::apart_read>
read_apart(bool damaged) {
    storage::testing::local_engine_contract::apart_read read;
    co_await with_restart_budget(
      byte_count{11_MiB},
      [damaged, &read](
        auto& files,
        auto& owner,
        auto& spec,
        auto& budget,
        auto& reserve,
        auto& restart,
        auto drive,
        auto& timer) -> seastar::future<> {
          read = co_await storage::testing::local_engine_contract::
            tails_read_apart<simulation::monotonic_clock>(
              files,
              owner,
              spec,
              budget,
              reserve,
              restart,
              drive,
              timer,
              768,
              damaged,
              crash_and_stop(files, drive),
              counted_reads(files));
          fake_file_test_access::observe_reads(files, {});
      },
      byte_count{64_MiB},
      64,
      8192,
      {.crash = fake_crash_policy{.data_percent = 100, .eof_percent = 100},
       .long_run = true});
    co_return read;
}
} // namespace

// Between two distant tails the start reads the WAL exactly as a start that
// finds every segment whole; its tail passes read nothing between them.
SEASTAR_TEST_CASE(local_engine_fake_distant_tails_read_apart) {
    const auto whole = co_await read_apart(false);
    const auto tails = co_await read_apart(true);
    BOOST_TEST_MESSAGE(
      "between the tails " << tails.between << " of " << tails.bytes
                           << " WAL bytes, " << whole.between << " of "
                           << whole.bytes << " with no tail");
    BOOST_REQUIRE_MESSAGE(
      tails.between == whole.between && tails.bytes > whole.bytes,
      "a start's tail passes read the WAL between two tails far apart");
}

// A tail pass that serves each PREPARE alone, cut after each of its writes: the
// next start writes back the same bytes whatever the cut.
SEASTAR_TEST_CASE(local_engine_fake_tail_pass_crash_at_every_write) {
    constexpr std::uint32_t segments = 4, batches = 16;
    auto device = held_store_device(segments);
    device.crash = fake_crash_policy{.data_percent = 50, .eof_percent = 50};
    std::optional<std::string> first;
    bool finished = false;
    std::uint32_t cut = 1;
    for (; !finished && cut < 4096; ++cut) {
        std::string written;
        co_await with_reserved_store(
          [cut, &finished, &written](
            auto& files,
            auto& owner,
            auto& spec,
            auto& budget,
            auto& reserve,
            auto drive,
            auto& timer) -> seastar::future<> {
              finished = co_await storage::testing::local_engine_contract::
                streamed_tail_cut<simulation::monotonic_clock>(
                  files,
                  owner,
                  spec,
                  budget,
                  reserve,
                  drive,
                  timer,
                  batches,
                  cut,
                  crash_and_stop(files, drive),
                  counted_writes(files),
                  one_settled_event(drive),
                  written,
                  segments,
                  minimum_recovery_tail_window);
              fake_file_test_access::observe_writes(files, {});
          },
          device,
          {.handles = 2 * segments + 32,
           .tasks = 4096,
           .bytes = byte_count{segments * 6_MiB + 32_MiB}});
        if (!first) first = written;
        BOOST_REQUIRE_MESSAGE(
          written == *first,
          "a start after a crash at write "
            << cut
            << " of its writing tail pass did not write back the same bytes");
    }
    // `cut` is one past the cut the start was done before.
    BOOST_TEST_MESSAGE(
      "the writing tail pass was done before its cut at write " << cut - 1);
    BOOST_REQUIRE(finished);
    // A write for each PREPARE: each was served, and its fill written, alone.
    BOOST_REQUIRE_EQUAL(cut - 2, segments * batches);
}

// A streamed tail cut after each of its writes: the next start writes back the
// same bytes whatever the cut.
SEASTAR_TEST_CASE(local_engine_fake_streamed_tail_crash_at_every_write) {
    std::optional<std::string> first;
    bool finished = false;
    std::uint32_t cut = 1;
    for (; !finished && cut < 1024; ++cut) {
        std::string written;
        co_await with_reserved_store(
          [cut, &finished, &written](
            auto& files,
            auto& owner,
            auto& spec,
            auto& budget,
            auto& reserve,
            auto drive,
            auto& timer) -> seastar::future<> {
              finished = co_await storage::testing::local_engine_contract::
                streamed_tail_cut<simulation::monotonic_clock>(
                  files,
                  owner,
                  spec,
                  budget,
                  reserve,
                  drive,
                  timer,
                  512,
                  cut,
                  crash_and_stop(files, drive),
                  counted_writes(files),
                  one_settled_event(drive),
                  written);
              fake_file_test_access::observe_writes(files, {});
          },
          {.crash = fake_crash_policy{.data_percent = 50, .eof_percent = 50},
           .long_run = true});
        if (!first) first = written;
        BOOST_REQUIRE_MESSAGE(
          written == *first,
          "a start after a crash at write "
            << cut
            << " of a streamed tail's writing walk did not write back the "
               "same bytes");
    }
    BOOST_TEST_MESSAGE(
      "a streamed tail's writing walk cut at " << cut - 1 << " writes");
    BOOST_REQUIRE(finished);
    BOOST_REQUIRE_GT(cut, 4U);
}

// A merge whose walks are suspended mid-run, cut after each of its writes: the
// next start writes back the same bytes whatever the cut.
SEASTAR_TEST_CASE(local_engine_fake_merge_suspension_crash_at_every_write) {
    std::optional<std::string> first;
    bool finished = false;
    std::uint32_t cut = 1;
    for (; !finished && cut < 1024; ++cut) {
        std::string written;
        co_await with_restart_budget(
          byte_count{11_MiB},
          [cut, &finished, &written](
            auto& files,
            auto& owner,
            auto& spec,
            auto& budget,
            auto& reserve,
            auto&,
            auto drive,
            auto& timer) -> seastar::future<> {
              finished = co_await storage::testing::local_engine_contract::
                merge_suspension_cut<simulation::monotonic_clock>(
                  files,
                  owner,
                  spec,
                  budget,
                  reserve,
                  drive,
                  timer,
                  4,
                  100,
                  cut,
                  crash_and_stop(files, drive),
                  counted_writes(files),
                  one_settled_event(drive),
                  written);
              fake_file_test_access::observe_writes(files, {});
          },
          byte_count{32_MiB},
          48,
          4096,
          {.crash = fake_crash_policy{.data_percent = 50, .eof_percent = 50},
           .long_run = true});
        if (!first) first = written;
        BOOST_REQUIRE_MESSAGE(
          written == *first,
          "a start after a crash at write "
            << cut << " of suspended walks did not write back the same bytes");
    }
    BOOST_TEST_MESSAGE("suspended walks cut at " << cut - 1 << " writes");
    BOOST_REQUIRE(finished);
    BOOST_REQUIRE_GT(cut, 4U);
}

// A record pool smaller than the open runs writes back the same bytes as one
// that holds them all.
SEASTAR_TEST_CASE(local_engine_fake_held_runs_folded) {
    std::optional<std::string> whole;
    for (const std::uint32_t records : {2048U, 64U}) {
        std::string written;
        co_await with_restart_budget(
          byte_count{11_MiB},
          [records, &written](
            auto& files,
            auto& owner,
            auto& spec,
            auto& budget,
            auto& reserve,
            auto& restart,
            auto drive,
            auto& timer) -> seastar::future<> {
              written = co_await storage::testing::local_engine_contract::
                held_runs_across_segments<simulation::monotonic_clock>(
                  files,
                  owner,
                  spec,
                  budget,
                  reserve,
                  restart,
                  drive,
                  timer,
                  4,
                  400,
                  records,
                  crash_and_stop(files, drive));
          },
          byte_count{32_MiB},
          48,
          4096);
        if (!whole)
            whole = written;
        else
            BOOST_REQUIRE_MESSAGE(
              written == *whole,
              "a start on a record pool of " << records
                                             << " wrote back other bytes");
    }
}

// A segment's pinned footer damaged before a tail of 100 PREPAREs.
SEASTAR_TEST_CASE(local_engine_fake_damaged_pin_before_streamed_tail) {
    co_await with_reserved_store(
      [](
        auto& files,
        auto& owner,
        auto& spec,
        auto& budget,
        auto& reserve,
        auto drive,
        auto& timer) {
          return storage::testing::local_engine_contract::
            damaged_pin_before_streamed_tail<simulation::monotonic_clock>(
              files,
              owner,
              spec,
              budget,
              reserve,
              drive,
              timer,
              crash_and_stop(files, drive));
      },
      {.long_run = true});
}

// The restart budget's need across one to four segments is told, not bounded.
SEASTAR_TEST_CASE(local_engine_fake_held_runs_across_segments) {
    for (std::uint32_t segments = 1; segments <= 4; ++segments) {
        std::uint64_t most = 0;
        co_await with_restart_budget(
          byte_count{11_MiB},
          [segments, &most](
            auto& files,
            auto& owner,
            auto& spec,
            auto& budget,
            auto& reserve,
            auto& restart,
            auto drive,
            auto& timer) {
              return storage::testing::local_engine_contract::
                held_runs_across_segments<simulation::monotonic_clock>(
                  files,
                  owner,
                  spec,
                  budget,
                  reserve,
                  restart,
                  drive,
                  timer,
                  segments,
                  400,
                  std::nullopt,
                  crash_and_stop(files, drive),
                  one_settled_event(drive),
                  &most);
          },
          byte_count{32_MiB},
          48,
          // Three segments' held runs at once hold more of the appends'
          // budget's tasks than the fixture's 128.
          4096);
        BOOST_TEST_MESSAGE(
          "held runs in " << segments << " segments: restart need " << most);
    }
}

namespace {
// For each object, the index of its first and its last submitted write.
class write_order final {
public:
    explicit write_order(fake_file_system& files)
      : files_(files) {
        fake_file_test_access::observe_writes(
          files_,
          [this](fake_object_id object, std::uint64_t, std::size_t) noexcept {
              ++count_;
              if (object.value() >= first_.size()) return;
              if (first_[object.value()] == 0) first_[object.value()] = count_;
              last_[object.value()] = count_;
          });
    }
    write_order(const write_order&) = delete;
    write_order& operator=(const write_order&) = delete;
    ~write_order() { fake_file_test_access::observe_writes(files_, {}); }
    [[nodiscard]] auto writes() {
        return [this](const runtime::file_path& path) noexcept
                 -> std::optional<std::pair<std::uint64_t, std::uint64_t>> {
            const auto resolved = fake_file_test_access::resolve(
              files_, path.value());
            if (!resolved) return std::nullopt;
            const auto object = fake_file_test_access::lookup(
              files_, *resolved);
            if (
              !object || object->value() >= first_.size()
              || first_[object->value()] == 0)
                return std::nullopt;
            return std::pair{first_[object->value()], last_[object->value()]};
        };
    }

private:
    fake_file_system& files_;
    std::vector<std::uint64_t> first_ = std::vector<std::uint64_t>(4096);
    std::vector<std::uint64_t> last_ = std::vector<std::uint64_t>(4096);
    std::uint64_t count_{0};
};

// A restart over one lost held run whose WAL writer shares the maintenance
// budget when `shared`, else runs on the foreground's.
seastar::future<
  storage::testing::local_engine_contract::successor_order_outcome>
successor_order_under(byte_count bytes, bool shared, std::uint32_t blocks = 2) {
    storage::testing::local_engine_contract::successor_order_outcome outcome;
    co_await with_restart_budget(
      bytes,
      [shared, blocks, &outcome](
        auto& files,
        auto& owner,
        auto& spec,
        auto& budget,
        auto& reserve,
        auto& restart,
        auto drive,
        auto& timer) -> seastar::future<> {
          write_order order{files};
          outcome
            = co_await storage::testing::local_engine_contract::successor_order<
              simulation::monotonic_clock>(
              files,
              owner,
              spec,
              budget,
              reserve,
              shared ? restart : budget,
              restart,
              drive,
              timer,
              blocks,
              60000,
              crash_and_stop(files, drive),
              order.writes());
      },
      byte_count{64_MiB},
      32 + 16,
      1024);
    co_return outcome;
}
std::string described(
  const storage::testing::local_engine_contract::successor_order_outcome&
    outcome) {
    return (outcome.failure ? outcome.failure->render() : std::string{"ready"})
           + (outcome.prepared ? ", successor prepared" : ", no successor prepared")
           + (outcome.activated ? ", activated" : ", not activated")
           + (outcome.complete ? ", publications complete" : "")
           + (!outcome.successor_after_publications ? ", order unknown"
              : *outcome.successor_after_publications
                ? ", successor after publications"
                : ", successor before the last publication");
}
} // namespace

// Under shared admission the successor is activated after the publications; at
// once, its activation would be refused queue_full and the start fail.
SEASTAR_TEST_CASE(local_engine_fake_successor_after_publications_when_shared) {
    const auto outcome = co_await successor_order_under(
      byte_count{4_MiB}, true);
    BOOST_TEST_MESSAGE("shared: " << described(outcome));
    BOOST_REQUIRE_MESSAGE(
      !outcome.failure && outcome.prepared && outcome.activated
        && outcome.complete && outcome.successor_after_publications == true,
      "a start under shared admission did not activate its successor after "
      "its publication: "
        << described(outcome));
}

// On a budget that shares no admission, the successor's first write comes
// before the publication's last.
SEASTAR_TEST_CASE(local_engine_fake_successor_beside_publications_when_apart) {
    const auto outcome = co_await successor_order_under(
      byte_count{4_MiB}, false);
    BOOST_TEST_MESSAGE("apart: " << described(outcome));
    BOOST_REQUIRE_MESSAGE(
      !outcome.failure && outcome.prepared && outcome.activated
        && outcome.complete && outcome.successor_after_publications == false,
      "a start whose writer shares no admission with its publication did "
      "not run them at once: "
        << described(outcome));
}

// The publications' writing tail pass rereads the run from the WAL while the
// successor is prepared beside it.
SEASTAR_TEST_CASE(local_engine_fake_successor_beside_streamed_publication) {
    const auto outcome = co_await successor_order_under(
      byte_count{11_MiB}, false, 80);
    BOOST_TEST_MESSAGE("apart, streamed: " << described(outcome));
    BOOST_REQUIRE_MESSAGE(
      !outcome.failure && outcome.prepared && outcome.activated
        && outcome.complete,
      "a start whose publication read its tail in one pass beside its "
      "successor did not complete both: "
        << described(outcome));
}

namespace {
// What one restart_pools() run answered, and the refusals its two
// maintenance budgets gave.
struct pools_run final {
    storage::testing::local_engine_contract::restart_pools_outcome outcome;
    std::uint64_t finding_refused{0}, publishing_refused{0};
};
// restart_pools() over `sealed` and `unsealed` generations, its inventory on a
// budget of `finding` and its publications on one of `publishing`.
template<typename Before>
seastar::future<pools_run> restart_pools_under(
  std::vector<fault_rule> faults,
  byte_count finding,
  byte_count publishing,
  std::uint32_t sealed,
  std::uint32_t unsealed,
  Before before,
  std::uint32_t finding_tasks = 256) {
    pools_run output;
    auto target = take(
      environment::make(
        config({.faults = std::move(faults), .long_run = true})));
    ordered_driver drive{target->event_scheduler()};
    co_await target->start();
    runtime::testing::shard_timer timer{target->timer(), target->deadlines()};
    std::exception_ptr first;
    try {
        auto foreground = target->resource_manager().acquire_workload(
          resource::workload_class::foreground_protocol);
        workload_budget budget{
          std::move(foreground),
          {.tasks = 1024, .bytes = byte_count{32_MiB}, .handles = 48},
          bytes::testing::charge};
        auto lease = target->resource_manager().acquire_workload(
          resource::workload_class::metadata);
        const auto share = std::min<std::uint64_t>(
          lease.hard_budget().value(), 8_MiB);
        workload_budget reserve{
          std::move(lease),
          {.tasks = 64, .bytes = byte_count{share}, .handles = 16},
          bytes::testing::charge};
        workload_budget finds{
          target->resource_manager().acquire_workload(
            resource::workload_class::maintenance),
          {.tasks = finding_tasks, .bytes = finding, .handles = 64},
          bytes::testing::charge};
        workload_budget publications{
          target->resource_manager().acquire_workload(
            resource::workload_class::maintenance),
          {.tasks = 256, .bytes = publishing, .handles = 64},
          bytes::testing::charge};
        auto& files = target->file_system();
        const auto root = take(runtime::file_path::make("/kwaque/store"));
        take(co_await drive.lifecycle(files.create_directories(root)));
        take(
          fake_file_test_access::sync_directory(
            files, take(fake_file_test_access::resolve(files, "/kwaque"))));
        const auto spec = specification(root, {1, 1}, 68);
        const std::array specs{spec};
        ownership_input owner{specs};
        output.outcome
          = co_await storage::testing::local_engine_contract::restart_pools<
            simulation::monotonic_clock>(
            files,
            owner,
            spec,
            budget,
            reserve,
            finds,
            publications,
            drive,
            timer,
            sealed,
            unsealed,
            simulation::testing::scheduler_driver{target->event_scheduler()},
            [&files, &before](const local_paths& paths) {
                before(files, paths);
            });
        output.finding_refused = finds.snapshot().rejected;
        output.publishing_refused = publications.snapshot().rejected;
        require(
          fake_file_test_access::open_handles(target->file_system()) == 0
            && target->file_system().pending_operations() == 0,
          "a store left a file open or an operation pending");
        for (const auto* each : {&budget, &reserve, &finds, &publications})
            require(
              each->snapshot().tasks == 0 && each->snapshot().bytes == 0,
              "a store left a budget charged");
    } catch (...) {
        first = std::current_exception();
    }
    co_await drive.lifecycle(target->stop());
    if (first) std::rethrow_exception(first);
    co_return output;
}
std::string described(const pools_run& run) {
    const auto& outcome = run.outcome;
    std::string text = outcome.failure ? outcome.failure->render() : "found";
    text += ", sealed " + std::to_string(outcome.sealed) + ", with extent "
            + std::to_string(outcome.with_extent) + ", finds again "
            + std::to_string(outcome.finds_again) + ", finding refused "
            + std::to_string(run.finding_refused) + ", publications [";
    for (const auto& one : outcome.publications)
        text += one ? one->render() + ";" : std::string{"published;"};
    text += "], again " + std::to_string(outcome.publications_again)
            + (outcome.complete ? ", complete" : ", incomplete")
            + (outcome.failed_as_before ? "" : ", a failed one changed")
            + ", publishing refused " + std::to_string(run.publishing_refused);
    return text;
}
} // namespace

// A find refused beside the others waits for one to end and is found again.
SEASTAR_TEST_CASE(local_engine_fake_sealed_finds_answer_their_extents) {
    const auto run = co_await restart_pools_under(
      {},
      byte_count{2560_KiB},
      byte_count{8_MiB},
      4,
      0,
      [](fake_file_system&, const local_paths&) {});
    BOOST_TEST_MESSAGE(described(run));
    const auto& outcome = run.outcome;
    BOOST_REQUIRE(!outcome.failure);
    BOOST_CHECK_EQUAL(outcome.sealed, 4U);
    BOOST_CHECK_EQUAL(outcome.with_extent, 4U);
    BOOST_CHECK_GE(outcome.finds_again, 1U);
    BOOST_CHECK_GE(run.finding_refused, 1U);
}

// A byte or a task less than the least budget fails a lone find. The find takes
// no pin of its own: the pins' open reads the extent and times under its one
// pin.
SEASTAR_TEST_CASE(local_engine_fake_lone_sealed_find_at_least_budget) {
    const auto found_on = [](std::uint64_t bytes, std::uint32_t tasks) {
        return restart_pools_under(
          {},
          byte_count{bytes},
          byte_count{8_MiB},
          1,
          0,
          [](fake_file_system&, const local_paths&) {},
          tasks);
    };
    // The least of what `run(n)` answers on, between a failing and an
    // answering n.
    const auto least =
      [](auto run, std::uint64_t failing, std::uint64_t answering)
      -> seastar::future<std::pair<std::uint64_t, std::size_t>> {
        BOOST_REQUIRE(!(co_await run(answering)).outcome.failure);
        BOOST_REQUIRE((co_await run(failing)).outcome.failure.has_value());
        std::size_t probes = 2;
        while (answering - failing > 1) {
            const auto middle = failing + (answering - failing) / 2;
            const auto probe = co_await run(middle);
            ++probes;
            if (probe.outcome.failure)
                failing = middle;
            else
                answering = middle;
        }
        co_return std::pair{answering, probes};
    };
    const auto by_bytes = [&found_on](std::uint64_t bytes) {
        return found_on(bytes, 256);
    };
    const auto by_tasks = [&found_on](std::uint64_t tasks) {
        return found_on(8_MiB, static_cast<std::uint32_t>(tasks));
    };
    const auto bytes = co_await least(by_bytes, 64_KiB, 8_MiB);
    const auto tasks = co_await least(by_tasks, 1, 256);
    const auto check =
      [](const char* name, std::uint64_t at, auto run) -> seastar::future<> {
        const auto answered = co_await run(at);
        const auto refused = co_await run(at - 1);
        BOOST_TEST_MESSAGE(
          "least inventory " << name << " " << at << ": " << described(answered)
                             << "; one less: " << described(refused));
        BOOST_REQUIRE(!answered.outcome.failure);
        BOOST_CHECK_EQUAL(answered.outcome.sealed, 1U);
        BOOST_CHECK_EQUAL(answered.outcome.with_extent, 1U);
        BOOST_CHECK(refused.outcome.failure.has_value());
    };
    co_await check("bytes", bytes.first, by_bytes);
    co_await check("tasks", tasks.first, by_tasks);
    BOOST_TEST_MESSAGE(
      "probes: " << bytes.second << " by bytes, " << tasks.second
                 << " by tasks");
}

namespace {
// The fake object of `generation`'s data file, and how many times `point`
// was met on it so far.
struct data_file_count final {
    std::uint64_t object{0}, count{0};
};
data_file_count data_file_of(
  fake_file_system& files,
  const local_paths& paths,
  std::uint64_t generation,
  runtime::builtin_fault_point point) {
    const auto segment = storage::testing::local_append_contract::context(
      generation);
    const auto path = take(paths.segment_file(
      0,
      local_segment_name{segment.segment(), segment.generation()},
      local_segment_file::data));
    const auto found = take(
      fake_file_test_access::lookup(
        files, take(fake_file_test_access::resolve(files, path.value()))));
    return {
      found.value(),
      take(fake_file_test_access::occurrences(files, found, point))};
}
// Three publications at once; the second's next operation at `point` fails with
// `detail`.
seastar::future<pools_run> second_publication_failing(
  runtime::builtin_fault_point point, runtime::file_failure_detail detail) {
    data_file_count seen;
    static_cast<void>(co_await restart_pools_under(
      {},
      byte_count{8_MiB},
      byte_count{8_MiB},
      0,
      3,
      [&seen, point](fake_file_system& files, const local_paths& paths) {
          seen = data_file_of(files, paths, 2, point);
      }));
    require(
      seen.object != 0, "the second generation's data file was not found");
    co_return co_await restart_pools_under(
      {fails_at(1, point, seen.object, seen.count + 1, detail)},
      byte_count{8_MiB},
      byte_count{8_MiB},
      0,
      3,
      [](fake_file_system&, const local_paths&) {});
}
} // namespace

// A recovered generation whose fresh flush meets no space fails for good, and
// the restart is incomplete.
SEASTAR_TEST_CASE(local_engine_fake_publication_space_fails_for_good) {
    const auto run = co_await second_publication_failing(
      runtime::builtin_fault_point::file_flush,
      runtime::file_failure_detail::no_space);
    BOOST_TEST_MESSAGE(described(run));
    const auto& outcome = run.outcome;
    BOOST_REQUIRE(!outcome.failure);
    BOOST_REQUIRE_EQUAL(outcome.publications.size(), 3U);
    BOOST_CHECK(!outcome.publications[0] && !outcome.publications[2]);
    const auto& failed = outcome.publications[1];
    BOOST_REQUIRE(failed.has_value());
    BOOST_CHECK(failed->code() == errc::resource_exhausted);
    BOOST_CHECK(
      runtime::file_detail(*failed) == runtime::file_failure_detail::no_space);
    BOOST_CHECK_EQUAL(outcome.publications_again, 0U);
    BOOST_CHECK(!outcome.complete);
    BOOST_CHECK(outcome.failed_as_before);
}

// A publication refused for descriptors waits for another to end and is
// published again.
SEASTAR_TEST_CASE(local_engine_fake_publication_descriptors_tried_again) {
    const auto run = co_await second_publication_failing(
      runtime::builtin_fault_point::file_open,
      runtime::file_failure_detail::descriptor_limit);
    BOOST_TEST_MESSAGE(described(run));
    const auto& outcome = run.outcome;
    BOOST_REQUIRE(!outcome.failure);
    BOOST_REQUIRE_EQUAL(outcome.publications.size(), 3U);
    for (const auto& one : outcome.publications)
        BOOST_CHECK(!one.has_value());
    BOOST_CHECK_GE(outcome.publications_again, 1U);
    BOOST_CHECK(outcome.complete);
}

SEASTAR_TEST_CASE(
  local_engine_fake_failure_seal_after_failed_barrier_retained) {
    co_await failure_seal_after_failed_barrier(
      fake_failed_flush::retain,
      storage::testing::local_engine_contract::failed_barrier_block::
        inside_its_unit);
}

SEASTAR_TEST_CASE(
  local_engine_fake_failure_seal_after_failed_barrier_reverted) {
    co_await failure_seal_after_failed_barrier(
      fake_failed_flush::revert,
      storage::testing::local_engine_contract::failed_barrier_block::
        inside_its_unit);
}

SEASTAR_TEST_CASE(
  local_engine_fake_failure_seal_after_failed_barrier_forgotten) {
    co_await failure_seal_after_failed_barrier(
      fake_failed_flush::forget_file,
      storage::testing::local_engine_contract::failed_barrier_block::
        inside_its_unit);
}

SEASTAR_TEST_CASE(
  local_engine_fake_failure_seal_after_failed_barrier_forgotten_device) {
    co_await failure_seal_after_failed_barrier(
      fake_failed_flush::forget_device,
      storage::testing::local_engine_contract::failed_barrier_block::
        inside_its_unit);
}

SEASTAR_TEST_CASE(
  local_engine_fake_failure_seal_after_failed_barrier_at_a_unit_end_retained) {
    co_await failure_seal_after_failed_barrier(
      fake_failed_flush::retain,
      storage::testing::local_engine_contract::failed_barrier_block::
        filling_its_unit);
}

SEASTAR_TEST_CASE(
  local_engine_fake_failure_seal_after_failed_barrier_at_a_unit_end_reverted) {
    co_await failure_seal_after_failed_barrier(
      fake_failed_flush::revert,
      storage::testing::local_engine_contract::failed_barrier_block::
        filling_its_unit);
}

SEASTAR_TEST_CASE(
  local_engine_fake_failure_seal_after_failed_barrier_at_a_unit_end_forgotten) {
    co_await failure_seal_after_failed_barrier(
      fake_failed_flush::forget_file,
      storage::testing::local_engine_contract::failed_barrier_block::
        filling_its_unit);
}

SEASTAR_TEST_CASE(
  local_engine_fake_failure_seal_after_failed_barrier_at_a_unit_end_forgotten_device) {
    co_await failure_seal_after_failed_barrier(
      fake_failed_flush::forget_device,
      storage::testing::local_engine_contract::failed_barrier_block::
        filling_its_unit);
}

// The second batch's block fills its unit and ends its run: the reported
// prefix ends on a unit boundary that no footer ends.
SEASTAR_TEST_CASE(
  local_engine_fake_failure_seal_after_failed_barrier_run_ending_at_a_unit_end_retained) {
    co_await failure_seal_after_failed_barrier(
      fake_failed_flush::retain,
      storage::testing::local_engine_contract::failed_barrier_block::
        filling_its_unit_last);
}

SEASTAR_TEST_CASE(
  local_engine_fake_failure_seal_after_failed_barrier_run_ending_at_a_unit_end_reverted) {
    co_await failure_seal_after_failed_barrier(
      fake_failed_flush::revert,
      storage::testing::local_engine_contract::failed_barrier_block::
        filling_its_unit_last);
}

SEASTAR_TEST_CASE(
  local_engine_fake_failure_seal_after_failed_barrier_run_ending_at_a_unit_end_forgotten) {
    co_await failure_seal_after_failed_barrier(
      fake_failed_flush::forget_file,
      storage::testing::local_engine_contract::failed_barrier_block::
        filling_its_unit_last);
}

SEASTAR_TEST_CASE(
  local_engine_fake_failure_seal_after_failed_barrier_run_ending_at_a_unit_end_forgotten_device) {
    co_await failure_seal_after_failed_barrier(
      fake_failed_flush::forget_device,
      storage::testing::local_engine_contract::failed_barrier_block::
        filling_its_unit_last);
}

SEASTAR_TEST_CASE(local_engine_fake_recovered_flush_failed_retained) {
    co_await recovered_flush_failed(fake_failed_flush::retain);
}

SEASTAR_TEST_CASE(local_engine_fake_recovered_flush_failed_reverted) {
    co_await recovered_flush_failed(fake_failed_flush::revert);
}

SEASTAR_TEST_CASE(local_engine_fake_recovered_flush_failed_forgotten) {
    co_await recovered_flush_failed(fake_failed_flush::forget_file);
}

SEASTAR_TEST_CASE(local_engine_fake_recovered_flush_failed_forgotten_device) {
    co_await recovered_flush_failed(fake_failed_flush::forget_device);
}

SEASTAR_TEST_CASE(local_engine_fake_segment_barrier_failed_retained) {
    co_await segment_barrier_failed(fake_failed_flush::retain, true);
}

SEASTAR_TEST_CASE(local_engine_fake_segment_barrier_failed_reverted) {
    co_await segment_barrier_failed(fake_failed_flush::revert, true);
}

SEASTAR_TEST_CASE(local_engine_fake_segment_barrier_failed_forgotten) {
    co_await segment_barrier_failed(fake_failed_flush::forget_file, true);
}

SEASTAR_TEST_CASE(local_engine_fake_segment_barrier_failed_forgotten_device) {
    co_await segment_barrier_failed(fake_failed_flush::forget_device, true);
}

SEASTAR_TEST_CASE(local_engine_fake_segment_barrier_failed_restarted_retained) {
    co_await segment_barrier_failed(fake_failed_flush::retain, false);
}

SEASTAR_TEST_CASE(local_engine_fake_segment_barrier_failed_restarted_reverted) {
    co_await segment_barrier_failed(fake_failed_flush::revert, false);
}

SEASTAR_TEST_CASE(
  local_engine_fake_segment_barrier_failed_restarted_forgotten) {
    co_await segment_barrier_failed(fake_failed_flush::forget_file, false);
}

SEASTAR_TEST_CASE(
  local_engine_fake_segment_barrier_failed_restarted_forgotten_device) {
    co_await segment_barrier_failed(fake_failed_flush::forget_device, false);
}

SEASTAR_TEST_CASE(local_engine_fake_segment_placed_barrier_failed_retained) {
    co_await segment_placed_barrier_failed(fake_failed_flush::retain);
}

SEASTAR_TEST_CASE(local_engine_fake_segment_placed_barrier_failed_reverted) {
    co_await segment_placed_barrier_failed(fake_failed_flush::revert);
}

SEASTAR_TEST_CASE(local_engine_fake_segment_placed_barrier_failed_forgotten) {
    co_await segment_placed_barrier_failed(fake_failed_flush::forget_file);
}

SEASTAR_TEST_CASE(
  local_engine_fake_segment_placed_barrier_failed_forgotten_device) {
    co_await segment_placed_barrier_failed(fake_failed_flush::forget_device);
}
