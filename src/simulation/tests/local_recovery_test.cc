#include "src/base/units.h"
#include "src/bytes/allocation_profile.h"
#include "src/resource/workload_class.h"
#include "src/simulation/fake_file_test_support.h"
#include "src/simulation/scheduler_driver.h"
#include "src/simulation/tests/local_store_environment.h"
#include "src/simulation/virtual_time.h"
#include "src/storage/tests/local_store_contract.h"
#include "src/storage/tests/log_tail_contract.h"
#include "src/storage/tests/recovery_contract.h"
#include "src/storage/tests/segment_scan_contract.h"
#include "src/storage/tests/wal_scan_contract.h"
#include "src/storage/workload_budget.h"

#include <seastar/testing/test_case.hh>

#include <boost/test/unit_test.hpp>

#include <algorithm>
#include <array>
#include <cstdint>
#include <memory>
#include <optional>
#include <utility>
#include <vector>

namespace {
using namespace kwaque;
using namespace kwaque::simulation;
using namespace kwaque::simulation::testing::local_store_environment;
using namespace kwaque::storage;
using namespace kwaque::storage::testing::store_contract;
// The bytes the fake reads from each object while attached, and how many writes
// it is asked for in all.
class counted_io final {
public:
    explicit counted_io(fake_file_system& files)
      : files_(files) {
        fake_file_test_access::observe_reads(
          files_,
          [this](
            fake_object_id object, std::uint64_t, std::size_t length) noexcept {
              if (object.value() < bytes_.size())
                  bytes_[object.value()] += length;
          });
        fake_file_test_access::observe_writes(
          files_, [this](fake_object_id, std::uint64_t, std::size_t) noexcept {
              ++writes_;
          });
    }
    counted_io(const counted_io&) = delete;
    counted_io& operator=(const counted_io&) = delete;
    ~counted_io() {
        fake_file_test_access::observe_reads(files_, {});
        fake_file_test_access::observe_writes(files_, {});
    }
    [[nodiscard]] auto reads() {
        return [this](const runtime::file_path& path) noexcept
                 -> std::optional<std::uint64_t> {
            const auto resolved = fake_file_test_access::resolve(
              files_, path.value());
            if (!resolved) return std::nullopt;
            const auto object = fake_file_test_access::lookup(
              files_, *resolved);
            if (!object || object->value() >= bytes_.size())
                return std::nullopt;
            return bytes_[object->value()];
        };
    }
    [[nodiscard]] auto writes() {
        return
          [this]() noexcept -> std::optional<std::uint64_t> { return writes_; };
    }

private:
    fake_file_system& files_;
    std::vector<std::uint64_t> bytes_ = std::vector<std::uint64_t>(4096);
    std::uint64_t writes_{0};
};
} // namespace

SEASTAR_TEST_CASE(local_scan_reader_slots_fake) {
    co_await with_store_environment(
      config(), on_one_device(51, [](auto&&... shared) {
          return storage::testing::scan_contract::reader_slots(shared...);
      }));
}

SEASTAR_TEST_CASE(local_log_tails_fake) {
    co_await with_store_environment(
      config(), on_one_device(51, [](auto&&... shared) {
          return storage::testing::scan_contract::log_tails(shared...);
      }));
}

SEASTAR_TEST_CASE(local_wal_scan_head_tails_fake) {
    co_await with_store_environment(
      config(), [](auto& env, auto& budget, auto drive) -> seastar::future<> {
          auto& files = env.file_system();
          const auto root = take(runtime::file_path::make("/kwaque/store"));
          take(co_await drive.lifecycle(files.create_directories(root)));
          stabilize(files, take(runtime::file_path::make("/kwaque")));
          const auto spec = specification(root, {1, 1}, 51);
          const std::array specs{spec};
          ownership_input owner{specs};
          counted_io counted{files};
          co_await storage::testing::scan_contract::head_tails(
            files, owner, spec, budget, drive, counted.reads());
      });
}

SEASTAR_TEST_CASE(local_wal_scan_proven_heads_fake) {
    co_await with_store_environment(
      config(), on_one_device(51, [](auto&&... shared) {
          return storage::testing::scan_contract::proven_heads(shared...);
      }));
}

// One read of a head comes back with a bit changed, each in turn.
SEASTAR_TEST_CASE(local_wal_scan_misread_head_fake) {
    std::uint64_t object = 0;
    std::vector<std::uint64_t> counts;
    const auto scan_with = [&](environment_config chosen) {
        return with_store_environment(
          std::move(chosen),
          [&](auto& env, auto& budget, auto drive) -> seastar::future<> {
              auto& files = env.file_system();
              const auto root = take(runtime::file_path::make("/kwaque/store"));
              take(co_await drive.lifecycle(files.create_directories(root)));
              stabilize(files, take(runtime::file_path::make("/kwaque")));
              const auto spec = specification(root, {1, 1}, 51);
              const std::array specs{spec};
              ownership_input owner{specs};
              co_await storage::testing::scan_contract::misread_head(
                files,
                owner,
                spec,
                budget,
                drive,
                [&](const runtime::file_path& path) {
                    const auto found = take(
                      fake_file_test_access::lookup(
                        files,
                        take(
                          fake_file_test_access::resolve(
                            files, path.value()))));
                    object = found.value();
                    counts.push_back(
                      fake_file_test_access::occurrences(
                        files, runtime::builtin_fault_point::file_read, found));
                });
          });
    };
    co_await scan_with(config());
    BOOST_REQUIRE_EQUAL(counts.size(), 2U);
    const auto first = counts[0] + 1, last = counts[1];
    // Its header, its content twice, and what is behind it.
    BOOST_REQUIRE_GE(last, first + 2);
    for (auto nth = first; nth <= last; ++nth) {
        const auto at = take(runtime::fault_occurrence::make(nth));
        co_await scan_with(config(
          {.faults = {take(
             fault_rule::make(
               take(fault_rule_id::make(1)),
               runtime::builtin_fault_point::file_read,
               runtime::fault_object_key::from_u64(object),
               at,
               at,
               fault_selector::once(),
               runtime::fault_decision::make_corrupt()))}}));
    }
}

SEASTAR_TEST_CASE(local_wal_scan_packed_writes_fake) {
    co_await with_store_environment(
      config(), on_one_device(51, [](auto&&... shared) {
          return storage::testing::scan_contract::packed_writes(shared...);
      }));
}

SEASTAR_TEST_CASE(local_wal_scan_recycled_head_fake) {
    co_await with_store_environment(
      config(), on_one_device(51, [](auto&&... shared) {
          return storage::testing::scan_contract::recycled_head(shared...);
      }));
}

SEASTAR_TEST_CASE(local_wal_scan_rotated_chain_fake) {
    co_await with_store_environment(
      config(), on_one_device(51, [](auto&&... shared) {
          return storage::testing::scan_contract::rotated_chain(shared...);
      }));
}

SEASTAR_TEST_CASE(local_wal_scan_target_resolution_fake) {
    co_await with_store_environment(
      config(), on_one_device(51, [](auto&&... shared) {
          return storage::testing::scan_contract::target_resolution(shared...);
      }));
}

SEASTAR_TEST_CASE(local_segment_scan_stale_objects_fake) {
    co_await with_store_environment(
      config(), on_one_device(51, [](auto&&... shared) {
          return storage::testing::segment_scan_contract::stale_objects(
            shared...);
      }));
}

SEASTAR_TEST_CASE(local_segment_scan_stale_tails_fake) {
    co_await with_store_environment(
      config(), on_one_device(51, [](auto&&... shared) {
          return storage::testing::segment_scan_contract::stale_tails(
            shared...);
      }));
}

SEASTAR_TEST_CASE(local_segment_scan_resume_and_tails_fake) {
    co_await with_store_environment(
      config(), [](auto& env, auto& budget, auto drive) -> seastar::future<> {
          auto& files = env.file_system();
          const auto root = take(runtime::file_path::make("/kwaque/store"));
          take(co_await drive.lifecycle(files.create_directories(root)));
          stabilize(files, take(runtime::file_path::make("/kwaque")));
          const auto spec = specification(root, {1, 1}, 51);
          const std::array specs{spec};
          ownership_input owner{specs};
          counted_io counted{files};
          co_await storage::testing::segment_scan_contract::resume_and_tails(
            files, owner, spec, budget, drive, counted.reads());
      });
}

SEASTAR_TEST_CASE(local_recovery_publication_pins_fake) {
    co_await with_store_environment(
      config(), on_one_device(68, [](auto&&... shared) {
          return storage::testing::segment_scan_contract::publication_pins(
            shared...);
      }));
}

SEASTAR_TEST_CASE(local_recovery_classification_fake) {
    co_await with_store_environment(
      config(), on_one_device(51, [](auto&&... shared) {
          return storage::testing::segment_scan_contract::
            recovery_classification(shared...);
      }));
}

SEASTAR_TEST_CASE(local_recovery_merge_pass_fake) {
    co_await with_store_environment(
      config(), on_one_device(51, [](auto&&... shared) {
          return storage::testing::recovery_contract::merge_pass(shared...);
      }));
}

SEASTAR_TEST_CASE(local_recovery_merge_cases_fake) {
    co_await with_store_environment(
      config(), on_one_device(51, [](auto&&... shared) {
          return storage::testing::recovery_contract::merge_cases(shared...);
      }));
}

SEASTAR_TEST_CASE(local_recovery_plan_cases_fake) {
    co_await with_store_environment(
      config(), [](auto& env, auto& budget, auto drive) -> seastar::future<> {
          auto& files = env.file_system();
          const auto root = take(runtime::file_path::make("/kwaque/store"));
          take(co_await drive.lifecycle(files.create_directories(root)));
          stabilize(files, take(runtime::file_path::make("/kwaque")));
          const auto spec = specification(root, {1, 1}, 51);
          const std::array specs{spec};
          ownership_input owner{specs};
          counted_io counted{files};
          co_await storage::testing::recovery_contract::plan_cases(
            files,
            owner,
            spec,
            budget,
            drive,
            counted.reads(),
            counted.writes());
      });
}

SEASTAR_TEST_CASE(local_recovery_decisions_fake) {
    co_await with_store_environment(
      config(), on_one_device(51, [](auto&&... shared) {
          return storage::testing::recovery_contract::decisions(shared...);
      }));
}

SEASTAR_TEST_CASE(local_recovery_decision_log_allocations_fake) {
    co_await with_store_environment(
      config(), on_one_device(51, [](auto&&... shared) {
          return storage::testing::recovery_contract::decision_log_allocations(
            shared...);
      }));
}

SEASTAR_TEST_CASE(local_recovery_decision_collection_fake) {
    // A file for each of the decisions, beside the control's, and room in
    // the trace for every event.
    co_await with_store_environment(
      config(
        {.long_run = true,
         .maximum_objects = 2048,
         .maximum_open_handles = 16}),
      on_one_device(51, [](auto& files, auto&&... shared) {
          return storage::testing::recovery_contract::decision_collection(
            files, shared..., [&files]() -> seastar::future<bool> {
                // The case makes the next life's owners itself, on a device
                // powered on again at once.
                fake_file_test_access::crash(files);
                files.power_on();
                return seastar::make_ready_future<bool>(true);
            });
      }));
}

SEASTAR_TEST_CASE(local_recovered_seal_fake) {
    co_await with_store_environment(
      config(), on_one_device(51, [](auto& files, auto&&... shared) {
          const auto reads =
            [&files](
              const runtime::file_path& path) -> std::optional<std::uint64_t> {
              const auto found = fake_file_test_access::lookup(
                files,
                take(fake_file_test_access::resolve(files, path.value())));
              if (!found) return std::nullopt;
              return take(
                fake_file_test_access::occurrences(
                  files, *found, runtime::builtin_fault_point::file_read));
          };
          return storage::testing::recovery_contract::recovered_seal<
            simulation::monotonic_clock>(files, shared..., reads);
      }));
}

// The writer's budget is the store's, of the metadata class; the other is
// of the maintenance class, whose admission the writer does not draw on.
SEASTAR_TEST_CASE(local_recovered_write_staging_held_fake) {
    co_await with_store_environment(
      config(), [](auto& env, auto& budget, auto drive) -> seastar::future<> {
          workload_budget other{
            env.resource_manager().acquire_workload(
              resource::workload_class::maintenance),
            {.tasks = 4, .bytes = byte_count{1_MiB}, .handles = 4},
            bytes::charge};
          co_await on_one_device(51, [&other](auto&&... shared) {
              return storage::testing::recovery_contract::
                recovered_write_staging_held<simulation::monotonic_clock>(
                  shared..., other);
          })(env, budget, drive);
          require(
            other.snapshot().tasks == 0 && other.snapshot().bytes == 0,
            "a refused recovered write left the other budget charged");
      });
}

SEASTAR_TEST_CASE(local_recovered_seal_crash_fake) {
    co_await with_store_environment(
      config(), [](auto& env, auto& budget, auto drive) -> seastar::future<> {
          auto& files = env.file_system();
          const auto root = take(runtime::file_path::make("/kwaque/store"));
          take(co_await drive.lifecycle(files.create_directories(root)));
          stabilize(files, take(runtime::file_path::make("/kwaque")));
          const auto spec = specification(root, {1, 1}, 51);
          const std::array specs{spec};
          ownership_input owner{specs};
          co_await storage::testing::recovery_contract::crash_after_seal<
            simulation::monotonic_clock>(
            files,
            owner,
            spec,
            budget,
            drive,
            [&files](
              const runtime::file_path& path) -> std::optional<std::uint64_t> {
                const auto object = take(
                  fake_file_test_access::lookup(
                    files,
                    take(fake_file_test_access::resolve(files, path.value()))));
                return take(
                  fake_file_test_access::occurrences(
                    files, object, runtime::builtin_fault_point::file_flush));
            },
            [&files] {
                fake_file_test_access::crash(files);
                files.power_on();
            });
      });
}

SEASTAR_TEST_CASE(local_recovery_reconstruction_fake) {
    co_await with_store_environment(
      config(), on_one_device(51, [](auto&&... shared) {
          return storage::testing::recovery_contract::reconstruction<
            simulation::monotonic_clock>(shared...);
      }));
}

SEASTAR_TEST_CASE(local_recovery_reconstruction_residues_fake) {
    co_await with_store_environment(
      config(), on_one_device(51, [](auto&&... shared) {
          return storage::testing::recovery_contract::reconstruction_residues<
            simulation::monotonic_clock>(shared...);
      }));
}

SEASTAR_TEST_CASE(local_recovery_interruptions_fake) {
    co_await with_store_environment(
      config(), on_one_device(51, [](auto&&... shared) {
          return storage::testing::recovery_contract::interruptions<
            simulation::monotonic_clock>(shared...);
      }));
}

SEASTAR_TEST_CASE(local_recovery_device_gate_fake) {
    co_await with_store_environment(
      config(), [](auto& env, auto& budget, auto drive) -> seastar::future<> {
          auto& files = env.file_system();
          const std::array specs{
            specification(
              take(runtime::file_path::make("/kwaque/a")), {1, 1}, 0x44),
            specification(
              take(runtime::file_path::make("/kwaque/b")),
              {1, 2},
              0x55,
              local_device_role::data)};
          ownership_input owner{specs};
          for (const auto& spec : specs)
              take(
                co_await drive.lifecycle(files.create_directories(spec.root)));
          stabilize(files, take(runtime::file_path::make("/kwaque")));
          co_await storage::testing::recovery_contract::device_gate(
            files,
            owner,
            std::span<const local_device_spec>{specs},
            budget,
            drive);
      });
}

SEASTAR_TEST_CASE(local_recovering_publication_fake) {
    co_await with_store_environment(
      config(), on_one_device(51, [](auto&&... shared) {
          return storage::testing::recovery_contract::recovering_publication<
            simulation::monotonic_clock>(shared...);
      }));
}

// Restart's write-back fails at its first write, then at its flush: each time
// the shard stays out of ready with the WAL unchanged, and the next restart
// publishes.
SEASTAR_TEST_CASE(local_recovery_materialization_failure_fake) {
    const auto run =
      [](environment_config chosen, auto ready) -> seastar::future<> {
        co_await with_store_environment(
          std::move(chosen),
          [ready](
            auto& env, auto& budget, auto drive) mutable -> seastar::future<> {
              auto& files = env.file_system();
              const auto root = take(runtime::file_path::make("/kwaque/store"));
              take(co_await drive.lifecycle(files.create_directories(root)));
              stabilize(files, take(runtime::file_path::make("/kwaque")));
              const auto spec = specification(root, {1, 1}, 51);
              const std::array specs{spec};
              ownership_input owner{specs};
              co_await storage::testing::recovery_contract::
                materialization_failure<simulation::monotonic_clock>(
                  files,
                  owner,
                  spec,
                  budget,
                  drive,
                  [&files, &ready](const runtime::file_path& path) {
                      return ready(files, path);
                  });
          });
    };
    struct {
        std::uint64_t object{0}, writes{0}, flushes{0};
    } found;
    co_await run(
      config(), [&found](auto& files, const runtime::file_path& path) {
          const auto object = take(
            fake_file_test_access::lookup(
              files,
              take(fake_file_test_access::resolve(files, path.value()))));
          found.object = object.value();
          found.writes = take(
            fake_file_test_access::occurrences(
              files, object, runtime::builtin_fault_point::file_write));
          found.flushes = take(
            fake_file_test_access::occurrences(
              files, object, runtime::builtin_fault_point::file_flush));
          return false;
      });
    BOOST_REQUIRE_NE(found.object, 0U);
    const auto armed = [](auto&, const runtime::file_path&) { return true; };
    const auto key = runtime::fault_object_key::from_u64(found.object);
    co_await run(
      config(
        {.faults = {fault_at(
           1,
           runtime::builtin_fault_point::file_write,
           key,
           found.writes + 1,
           runtime::fault_action::file_failure_before_effect)}}),
      armed);
    co_await run(
      config(
        {.faults = {fault_at(
           1,
           runtime::builtin_fault_point::file_flush,
           key,
           found.flushes + 1,
           runtime::fault_action::file_failure_before_effect)}}),
      armed);
}

// The merge's write of the second segment's run is refused by the descriptor
// limit, which the pool takes for admission.
SEASTAR_TEST_CASE(local_recovery_merge_write_refused_fake) {
    const auto run =
      [](environment_config chosen, auto ready) -> seastar::future<> {
        co_await with_store_environment(
          std::move(chosen),
          [ready](
            auto& env, auto& budget, auto drive) mutable -> seastar::future<> {
              auto& files = env.file_system();
              const auto root = take(runtime::file_path::make("/kwaque/store"));
              take(co_await drive.lifecycle(files.create_directories(root)));
              stabilize(files, take(runtime::file_path::make("/kwaque")));
              const auto spec = specification(root, {1, 1}, 51);
              const std::array specs{spec};
              ownership_input owner{specs};
              co_await storage::testing::recovery_contract::merge_write_refused<
                simulation::monotonic_clock>(
                files,
                owner,
                spec,
                budget,
                drive,
                [&files, &ready](const runtime::file_path& path) {
                    return ready(files, path);
                });
          });
    };
    struct {
        std::uint64_t object{0}, writes{0};
    } found;
    co_await run(
      config(), [&found](auto& files, const runtime::file_path& path) {
          const auto object = take(
            fake_file_test_access::lookup(
              files,
              take(fake_file_test_access::resolve(files, path.value()))));
          found.object = object.value();
          found.writes = take(
            fake_file_test_access::occurrences(
              files, object, runtime::builtin_fault_point::file_write));
          return false;
      });
    BOOST_REQUIRE_NE(found.object, 0U);
    const auto next = take(runtime::fault_occurrence::make(found.writes + 1));
    co_await run(
      config(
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
                 runtime::file_failure_detail::descriptor_limit))))}}),
      [](auto&, const runtime::file_path&) { return true; });
}

SEASTAR_TEST_CASE(local_recovery_materialization_fake) {
    co_await with_store_environment(
      config(), on_one_device(51, [](auto&&... shared) {
          return storage::testing::recovery_contract::materialization<
            simulation::monotonic_clock>(shared...);
      }));
}

namespace {
namespace recovery = kwaque::storage::testing::recovery_contract;

// Writes through the backend without the flush or directory sync a
// publication performs; `flushed` adds only the file's flush.
seastar::future<> write_unsynced(
  fake_file_system& files,
  const runtime::file_path& path,
  std::uint64_t at,
  std::string_view bytes,
  bool flushed,
  simulation::testing::scheduler_driver drive) {
    auto file = take(
      co_await drive.lifecycle(files.open(
        path, {.access = runtime::file_access::read_write, .create = true})));
    runtime::first_failure failed;
    try {
        auto written = co_await drive.lifecycle(file.write(
          runtime::file_position{at},
          kwaque::bytes::fragmented_buffer::copy_of(
            std::span<const char>{bytes})
            .value()));
        failed.observe(written);
        if (written)
            require(written->value() == bytes.size(), "fixture short write");
        if (flushed && !failed.failed())
            failed.observe(co_await drive.lifecycle(file.flush()));
    } catch (...) {
        failed.observe(std::current_exception());
    }
    try {
        failed.observe(co_await drive.lifecycle(file.close()));
    } catch (...) {
        failed.observe(std::current_exception());
    }
    take(failed.outcome());
}

// Segment A as restart finds it: its header and a footer-covered prefix,
// active with no pin, under the interleaved WAL. With `flushed` false the
// prefix after the header reached the file but no flush covered it.
seastar::future<> recovered_a(
  fake_file_system& files,
  ownership_input& owner,
  const local_device_spec& spec,
  workload_budget& budget,
  simulation::testing::scheduler_driver drive,
  bool flushed) {
    co_await recovery::seed_targets(files, owner, spec, budget, drive);
    co_await recovery::put_wal(
      files, spec, recovery::wal(1), recovery::interleaved(), drive);
    const auto data = recovery::data_path(spec, recovery::segment());
    if (flushed) {
        co_await write_bytes(
          files,
          data,
          storage::testing::segment_scan_contract::active_a(),
          drive);
    } else {
        const auto prefix
          = storage::testing::segment_scan_contract::active_a().substr(4096);
        co_await write_unsynced(files, data, 4096, prefix, false, drive);
    }
    co_await recovery::put_publication(
      files, spec, local_object_state::active, std::nullopt, 1, drive);
}
// The inventory and finished plan of segment A, then its recovering
// publication.
seastar::future<runtime::result<recovered_publications>> publish_a(
  fake_file_system& files,
  ownership_input& owner,
  const local_device_spec& spec,
  workload_budget& budget,
  simulation::testing::scheduler_driver drive,
  std::uint64_t retry) {
    const std::array catalog{recovery_catalog_entry{
      recovery::descriptor(), recovery::segment_head(), recovery::origin()}};
    auto found = take(
      co_await recovery::inventory(
        files,
        owner,
        spec,
        budget,
        catalog,
        std::span<const recovery_decision_record>{},
        drive));
    recovery_tails tails;
    auto planned = co_await recovery::plan(
      files,
      owner,
      spec,
      budget,
      found.targets,
      drive,
      recovery::head_control(),
      &tails);
    require(
      planned.ready()
        && planned.segments()[0].action
             == recovery_plan_action::publish_recovering,
      "segment A was not planned for a recovering publication");
    co_return co_await recovery::publish<simulation::monotonic_clock>(
      files,
      owner,
      spec,
      budget,
      planned,
      found,
      tails,
      std::span<const recovery_visibility>{},
      retry,
      drive);
}
} // namespace

// Bytes that reached a file survive a crash only once a flush covered them, so
// restart flushes before it publishes.
SEASTAR_TEST_CASE(local_recovery_fresh_flush_fake) {
    for (const bool published : {false, true}) {
        co_await with_store_environment(
          config(),
          [published](
            auto& env, auto& budget, auto drive) -> seastar::future<> {
              auto& files = env.file_system();
              const auto root = take(runtime::file_path::make("/kwaque/store"));
              take(co_await drive.lifecycle(files.create_directories(root)));
              stabilize(files, take(runtime::file_path::make("/kwaque")));
              const auto spec = specification(root, {1, 1}, 51);
              const std::array specs{spec};
              ownership_input owner{specs};
              co_await recovered_a(files, owner, spec, budget, drive, false);
              const auto paths = take(local_paths::make(spec.root));
              const auto data = recovery::data_path(spec, recovery::segment());
              const auto pointer = take(paths.segment_file(
                0,
                {recovery::segment().segment(),
                 recovery::segment().generation()},
                local_segment_file::published));
              const auto initial = co_await read_bytes(files, pointer, drive);
              std::string recovering = initial;
              if (published) {
                  auto outcome = take(
                    co_await publish_a(files, owner, spec, budget, drive, 80));
                  require(
                    outcome.complete && outcome.segments[0].published,
                    "the recovering publication failed");
                  recovering = co_await read_bytes(files, pointer, drive);
              }
              fake_file_test_access::crash(files);
              files.power_on();
              require(
                (co_await read_bytes(files, data, drive))
                    == (published ? storage::testing::segment_scan_contract::active_a() : storage::testing::local_fixture::read("data_header_a"))
                  && (co_await read_bytes(files, pointer, drive)) == recovering
                  && (recovering != initial) == published,
                "a recovered prefix outlived a crash without its fresh flush");
          });
    }
}

// A decision record renamed into place without its directory sync survives a
// crash only once discovery has synced the directory.
SEASTAR_TEST_CASE(local_recovery_decision_barrier_fake) {
    for (const bool discovered : {false, true}) {
        co_await with_store_environment(
          config(),
          [discovered](
            auto& env, auto& budget, auto drive) -> seastar::future<> {
              auto& files = env.file_system();
              const auto root = take(runtime::file_path::make("/kwaque/store"));
              take(co_await drive.lifecycle(files.create_directories(root)));
              stabilize(files, take(runtime::file_path::make("/kwaque")));
              const auto spec = specification(root, {1, 1}, 51);
              const std::array specs{spec};
              ownership_input owner{specs};
              co_await recovery::seed_targets(
                files, owner, spec, budget, drive);
              const auto pin = co_await recovery::put_decision(
                files,
                spec,
                65,
                local_recovery_action::seal_at,
                12288,
                recovery::suffix_identity(
                  recovery::segment(), 12288, recovery::planned_a(2)),
                16384,
                drive);
              const auto path = take(
                take(local_paths::make(spec.root))
                  .sequence_file(0, local_sequence_file::decision, 65));
              const auto record = co_await read_bytes(files, path, drive);
              take(co_await drive.lifecycle(files.remove_file(path)));
              stabilize(files, recovery::parent_of(path));
              // Written and flushed; its directory entry never synced.
              co_await write_unsynced(files, path, 0, record, true, drive);
              if (discovered) {
                  auto fields = recovery::head_control();
                  fields.decision_high = local_decision_high{128};
                  const std::array descriptors{recovery::descriptor()};
                  std::vector<recovery_decision_record> found;
                  auto result = take(
                    co_await recovery::discover(
                      files,
                      owner,
                      spec,
                      budget,
                      fields,
                      descriptors,
                      found,
                      drive));
                  require(
                    result.decisions == 1 && found.size() == 1
                      && found[0].pin == pin,
                    "the decision was not discovered");
              }
              fake_file_test_access::crash(files);
              files.power_on();
              require(
                take(co_await drive.lifecycle(files.exists(path)))
                  == discovered,
                "a discovered decision was not made durable");
          });
    }
}

// A failed fresh flush publishes nothing: the shard stays out of ready, and the
// next restart publishes.
SEASTAR_TEST_CASE(local_recovery_failed_fresh_flush_fake) {
    std::uint64_t object = 0, flushes = 0;
    co_await with_store_environment(
      config(),
      [&object,
       &flushes](auto& env, auto& budget, auto drive) -> seastar::future<> {
          auto& files = env.file_system();
          const auto root = take(runtime::file_path::make("/kwaque/store"));
          take(co_await drive.lifecycle(files.create_directories(root)));
          stabilize(files, take(runtime::file_path::make("/kwaque")));
          const auto spec = specification(root, {1, 1}, 51);
          const std::array specs{spec};
          ownership_input owner{specs};
          co_await recovered_a(files, owner, spec, budget, drive, true);
          const auto data = recovery::data_path(spec, recovery::segment());
          const auto found = take(
            fake_file_test_access::lookup(
              files,
              take(fake_file_test_access::resolve(files, data.value()))));
          object = found.value();
          flushes = take(
            fake_file_test_access::occurrences(
              files, found, runtime::builtin_fault_point::file_flush));
      });
    co_await with_store_environment(
      config(
        {.faults = {fault_at(
           1,
           runtime::builtin_fault_point::file_flush,
           runtime::fault_object_key::from_u64(object),
           flushes + 1,
           runtime::fault_action::file_failure_before_effect)}}),
      [](auto& env, auto& budget, auto drive) -> seastar::future<> {
          auto& files = env.file_system();
          const auto root = take(runtime::file_path::make("/kwaque/store"));
          take(co_await drive.lifecycle(files.create_directories(root)));
          stabilize(files, take(runtime::file_path::make("/kwaque")));
          const auto spec = specification(root, {1, 1}, 51);
          const std::array specs{spec};
          ownership_input owner{specs};
          co_await recovered_a(files, owner, spec, budget, drive, true);
          const auto pointer = take(take(local_paths::make(spec.root))
                                      .segment_file(
                                        0,
                                        {recovery::segment().segment(),
                                         recovery::segment().generation()},
                                        local_segment_file::published));
          const auto initial = co_await read_bytes(files, pointer, drive);
          auto failed = take(
            co_await publish_a(files, owner, spec, budget, drive, 81));
          require(
            !failed.complete && !failed.segments[0].published
              && failed.segments[0].failure
              && (co_await read_bytes(files, pointer, drive)) == initial,
            "a failed fresh flush did not keep the segment as it was");
          auto retried = take(
            co_await publish_a(files, owner, spec, budget, drive, 82));
          require(
            retried.complete && retried.segments[0].published
              && (co_await read_bytes(files, pointer, drive)) != initial,
            "the next restart did not publish the recovered segment");
      });
}

// A read that fails is unavailability, never an end.
SEASTAR_TEST_CASE(local_recovery_failed_read_fake) {
    for (const bool head : {true, false}) {
        std::uint64_t object = 0, reads = 0;
        const auto path = [head](const local_device_spec& spec) {
            return head ? take(take(local_paths::make(spec.root))
                                 .wal(0, recovery::wal(1)))
                        : recovery::data_path(spec, recovery::segment());
        };
        co_await with_store_environment(
          config(),
          [&object, &reads, &path](
            auto& env, auto& budget, auto drive) -> seastar::future<> {
              auto& files = env.file_system();
              const auto root = take(runtime::file_path::make("/kwaque/store"));
              take(co_await drive.lifecycle(files.create_directories(root)));
              stabilize(files, take(runtime::file_path::make("/kwaque")));
              const auto spec = specification(root, {1, 1}, 51);
              const std::array specs{spec};
              ownership_input owner{specs};
              co_await recovery::seed_interleaved(
                files, owner, spec, budget, drive);
              const auto found = take(
                fake_file_test_access::lookup(
                  files,
                  take(
                    fake_file_test_access::resolve(
                      files, path(spec).value()))));
              const std::array targets{
                recovery::target_a(), recovery::target_b()};
              std::vector<std::string> out;
              take(
                co_await recovery::merge(
                  files, owner, spec, budget, targets, out, drive));
              object = found.value();
              reads = take(
                fake_file_test_access::occurrences(
                  files, found, runtime::builtin_fault_point::file_read));
          });
        co_await with_store_environment(
          config(
            {.faults = {fault_at(
               1,
               runtime::builtin_fault_point::file_read,
               runtime::fault_object_key::from_u64(object),
               reads,
               runtime::fault_action::file_failure_before_effect)}}),
          [head](auto& env, auto& budget, auto drive) -> seastar::future<> {
              auto& files = env.file_system();
              const auto root = take(runtime::file_path::make("/kwaque/store"));
              take(co_await drive.lifecycle(files.create_directories(root)));
              stabilize(files, take(runtime::file_path::make("/kwaque")));
              const auto spec = specification(root, {1, 1}, 51);
              const std::array specs{spec};
              ownership_input owner{specs};
              co_await recovery::seed_interleaved(
                files, owner, spec, budget, drive);
              co_await recovery::failed_read(
                files,
                owner,
                spec,
                budget,
                head ? "region wal1" : "region A",
                drive);
          });
    }
}

SEASTAR_TEST_CASE(local_recovery_source_cases_fake) {
    co_await with_store_environment(
      config(), on_one_device(51, [](auto&&... shared) {
          return storage::testing::recovery_contract::source_cases(shared...);
      }));
}

SEASTAR_TEST_CASE(local_recovery_torn_seals_fake) {
    co_await with_store_environment(
      config(), on_one_device(51, [](auto&&... shared) {
          return storage::testing::recovery_contract::torn_seals<
            simulation::monotonic_clock>(shared...);
      }));
}

SEASTAR_TEST_CASE(local_recovery_torn_tails_fake) {
    co_await with_store_environment(
      config(), on_one_device(51, [](auto&&... shared) {
          return storage::testing::recovery_contract::torn_tails(shared...);
      }));
}

// The contract's `watch`: the writes the fake applies to one file from the
// call on, answered as whether any reached a span.
auto watched_spans(fake_file_system& files) {
    return [&files](const runtime::file_path& path) {
        const auto resolved = fake_file_test_access::resolve(
          files, path.value());
        const auto object = fake_file_test_access::lookup(files, *resolved);
        auto spans = std::make_shared<
          std::vector<std::pair<std::uint64_t, std::uint64_t>>>();
        spans->reserve(64);
        fake_file_test_access::observe_writes(
          files,
          [spans, object = object->value()](
            fake_object_id id, std::uint64_t at, std::size_t length) noexcept {
              if (id.value() == object && spans->size() < spans->capacity())
                  spans->emplace_back(at, at + length);
          });
        return [spans](std::uint64_t begin, std::uint64_t end) {
            return std::optional{
              std::ranges::any_of(*spans, [begin, end](const auto& span) {
                  return span.first < end && begin < span.second;
              })};
        };
    };
}

SEASTAR_TEST_CASE(local_recovery_suspension_pieces_fake) {
    co_await with_store_environment(
      config(), [](auto& env, auto& budget, auto drive) -> seastar::future<> {
          auto& files = env.file_system();
          const auto root = take(runtime::file_path::make("/kwaque/store"));
          take(co_await drive.lifecycle(files.create_directories(root)));
          stabilize(files, take(runtime::file_path::make("/kwaque")));
          const auto spec = specification(root, {1, 1}, 51);
          const std::array specs{spec};
          ownership_input owner{specs};
          co_await storage::testing::recovery_contract::suspension_pieces(
            files, owner, spec, budget, drive, watched_spans(files));
          fake_file_test_access::observe_writes(files, {});
      });
}

SEASTAR_TEST_CASE(local_recovery_bounded_scanning_fake) {
    co_await with_store_environment(
      config(), on_one_device(51, [](auto&&... shared) {
          return storage::testing::recovery_contract::bounded_scanning(
            shared...);
      }));
}

SEASTAR_TEST_CASE(local_recovery_tail_pass_serves_fake) {
    co_await with_store_environment(
      config(), on_one_device(51, [](auto&&... shared) {
          return storage::testing::recovery_contract::tail_pass_serves(
            shared...);
      }));
}

SEASTAR_TEST_CASE(local_recovery_folded_stop_fake) {
    co_await with_store_environment(
      config(), on_one_device(51, [](auto&&... shared) {
          return storage::testing::recovery_contract::folded_stop(shared...);
      }));
}

SEASTAR_TEST_CASE(local_recovery_sealed_catalog_fake) {
    co_await with_store_environment(
      config(), on_one_device(51, [](auto&&... shared) {
          return storage::testing::recovery_contract::sealed_catalog(shared...);
      }));
}

SEASTAR_TEST_CASE(local_recovery_inventory_charge_fake) {
    // Room in the trace for every event of a thousand finds.
    co_await with_store_environment(
      config({.long_run = true}), on_one_device(51, [](auto&&... shared) {
          return storage::testing::recovery_contract::inventory_charge(
            shared...);
      }));
}

// On a device that takes writes of the whole ceiling, and on one that takes
// three quarters of it.
SEASTAR_TEST_CASE(local_recovery_run_writer_within_its_charge_fake) {
    for (const std::uint32_t longest : {131072U, 98304U})
        co_await with_store_environment(
          config({.native_max_length = longest}),
          on_one_device(51, [](auto&&... shared) {
              return storage::testing::recovery_contract::run_writer_charge(
                shared...);
          }));
}

// Each step of a restart holds what it is charged and no more.
SEASTAR_TEST_CASE(local_recovery_steps_within_their_charges_fake) {
    co_await with_store_environment(
      config(), [](auto& env, auto& budget, auto drive) -> seastar::future<> {
          // A budget has a handle at least.
          const auto cut = [&env](const workload_charge& charge) {
              return cut_budget(
                env.resource_manager().acquire_workload(
                  resource::workload_class::foreground_protocol),
                {.tasks = static_cast<std::uint32_t>(charge.tasks),
                 .bytes = charge.bytes,
                 .handles = static_cast<std::uint32_t>(
                   std::max<std::uint64_t>(1, charge.handles))});
          };
          auto& files = env.file_system();
          const auto root = take(runtime::file_path::make("/kwaque/store"));
          take(co_await drive.lifecycle(files.create_directories(root)));
          stabilize(files, take(runtime::file_path::make("/kwaque")));
          const auto spec = specification(root, {1, 1}, 51);
          const std::array specs{spec};
          ownership_input owner{specs};
          co_await storage::testing::recovery_contract::step_charges<
            simulation::monotonic_clock>(
            files, owner, spec, budget, cut, drive);
      });
}
