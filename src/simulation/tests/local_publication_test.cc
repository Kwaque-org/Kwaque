#include "src/base/units.h"
#include "src/bytes/allocation_profile.h"
#include "src/simulation/environment.h"
#include "src/simulation/fake_file_test_support.h"
#include "src/simulation/scheduler_driver.h"
#include "src/simulation/tests/local_store_fixture.h"
#include "src/storage/device_latch.h"
#include "src/storage/device_placement.h"
#include "src/storage/tests/local_publication_contract.h"

#include <seastar/core/memory.hh>
#include <seastar/testing/test_case.hh>
#include <seastar/util/alloc_failure_injector.hh>

#include <boost/test/unit_test.hpp>

namespace {
using namespace kwaque;
using namespace kwaque::simulation;
using namespace kwaque::storage;
using namespace kwaque::storage::testing::publication_contract;
// The publication contracts' device: a few objects and handles, eight
// operations in flight, and a short run.
constexpr simulation::testing::local_store_fixture::environment_profile
  publication_profile{
    .resource_total_memory = byte_count{128_MiB},
    .total_events = 10000,
    .trace_entries = 2048,
    .trace_bytes = 512_KiB,
    .maximum_objects = 64,
    .maximum_open_handles = 8,
    .maximum_pending_operations = 8,
    .maximum_pending_writes = 8};
using simulation::testing::local_store_fixture::environment_options;
using simulation::testing::local_store_fixture::fault_at;
environment_config config(environment_options options = {}) {
    return take(
      environment_config::make(
        simulation::testing::local_store_fixture::config_values(
          std::move(options), publication_profile)));
}

// Establish the parent chain without consuming the fault occurrence reserved
// for the publication operation being tested.
void stabilize_root(fake_file_system& files) {
    take(
      fake_file_test_access::sync_directory(
        files, take(fake_file_test_access::resolve(files, "/kwaque"))));
}

template<typename Func>
seastar::future<>
with_environment(environment_config configuration, Func function) {
    auto target = take(environment::make(std::move(configuration)));
    simulation::testing::scheduler_driver drive{target->event_scheduler()};
    co_await target->start();
    std::exception_ptr first;
    try {
        workload_budget budget{
          target->resource_manager().acquire_workload(
            resource::workload_class::metadata),
          {.tasks = 4, .bytes = byte_count{2_MiB}, .handles = 4},
          bytes::charge};
        co_await function(*target, budget, drive);
        const auto snapshot = take(
          fake_file_test_access::snapshot(target->file_system()));
        BOOST_CHECK_EQUAL(snapshot.open_handles, 0U);
        BOOST_CHECK_EQUAL(snapshot.pending_operations, 0U);
        BOOST_CHECK_EQUAL(budget.snapshot().bytes, 0U);
    } catch (...) {
        first = std::current_exception();
    }
    co_await drive.lifecycle(target->stop());
    if (first) std::rethrow_exception(first);
}
} // namespace

SEASTAR_TEST_CASE(local_publication_and_bounded_discovery_use_fake_files) {
    co_await with_environment(
      config(),
      [](auto& environment, auto& budget, auto drive) -> seastar::future<> {
          auto root = take(runtime::file_path::make("/kwaque/store"));
          co_await kwaque::storage::testing::publication_contract::run(
            environment.file_system(), budget, root, drive);
          co_await measured_streams(
            environment.file_system(), budget, root, drive);
          co_await walk(environment.file_system(), root, drive);
          for (unsigned restart = 0; restart < 2; ++restart) {
              take(co_await drive.lifecycle(environment.file_system().crash()));
              environment.file_system().power_on();
              co_await check_contents(
                environment.file_system(),
                take(local_child_path(
                  root, take(runtime::file_name::make("control")))),
                drive,
                'b');
          }
      });
}

SEASTAR_TEST_CASE(
  local_publication_preserves_first_error_and_confirmed_barriers) {
    for (auto point :
         {runtime::builtin_fault_point::file_flush,
          runtime::builtin_fault_point::file_rename,
          runtime::builtin_fault_point::directory_sync}) {
        for (auto action :
             {runtime::fault_action::file_failure_before_effect,
              runtime::fault_action::file_failure_after_effect}) {
            co_await with_environment(
              config({.faults = {fault_at(1, point, std::nullopt, 1, action)}}),
              [point](auto& environment, auto& budget, auto drive)
                -> seastar::future<> {
                  auto& files = environment.file_system();
                  auto root = take(
                    runtime::file_path::make("/kwaque/failed-publication"));
                  take(
                    co_await drive.lifecycle(files.create_directories(root)));
                  stabilize_root(files);
                  local_file_publisher<fake_file_system> publisher{
                    files,
                    budget,
                    {owner(),
                     root,
                     root,
                     take(runtime::file_name::make("control")),
                     runtime::file_rename_policy::no_replace,
                     {}}};
                  runtime::first_failure first;
                  try {
                      seastar::abort_source abort;
                      codec::cooperative_work work{
                        codec::limits::defaults(), abort};
                      auto result = co_await drive.lifecycle(publisher.publish(
                        {owner(), generation(1), {}}, payload('q'), work));
                      BOOST_REQUIRE(result.failure.error());
                      BOOST_CHECK(
                        runtime::file_detail(*result.failure.error())
                        == runtime::file_failure_detail::device_io);
                      BOOST_CHECK(publisher.fenced());
                      BOOST_CHECK(result.temporary_may_exist);
                      // Uncertain once its file may have been renamed, and
                      // failed at the step its fault point is.
                      const auto disposition
                        = point == runtime::builtin_fault_point::file_flush
                            ? local_publication_disposition::untouched
                            : local_publication_disposition::uncertain;
                      const auto stage
                        = point == runtime::builtin_fault_point::file_flush
                            ? local_publication_stage::written
                          : point == runtime::builtin_fault_point::file_rename
                            ? local_publication_stage::file_closed
                            : local_publication_stage::renamed;
                      BOOST_CHECK(result.disposition == disposition);
                      BOOST_CHECK(result.stage == stage);
                  } catch (...) {
                      first.observe(std::current_exception());
                  }
                  take(co_await drive.lifecycle(publisher.close()));
                  take(first.outcome());
              });
        }
    }
}

// A publication refused for want of space before it is written whole, or at a
// rename that changed neither name, leaves nothing visible once its temporary
// is unlinked and does not fence the publisher; one refused at its sync fences
// it.
SEASTAR_TEST_CASE(local_publication_space_refusal_fences_only_once_written) {
    for (const auto detail :
         {runtime::file_failure_detail::no_space,
          runtime::file_failure_detail::quota}) {
        for (const auto point :
             {runtime::builtin_fault_point::file_open,
              runtime::builtin_fault_point::file_write,
              runtime::builtin_fault_point::file_flush,
              runtime::builtin_fault_point::file_rename}) {
            const bool unwritten
              = point == runtime::builtin_fault_point::file_open
                || point == runtime::builtin_fault_point::file_write
                || point == runtime::builtin_fault_point::file_rename;
            // An open fails for new files only: the opens that read back what
            // was published are of a file that exists.
            co_await with_environment(
              config(
                {.faults = {fault_at(
                   1,
                   point,
                   point == runtime::builtin_fault_point::file_open
                     ? std::optional{runtime::fault_object_key::none()}
                     : std::nullopt,
                   1,
                   runtime::fault_action::file_failure_before_effect,
                   detail)}}),
              [point, detail, unwritten](
                auto& environment,
                auto& budget,
                auto drive) -> seastar::future<> {
                  auto& files = environment.file_system();
                  auto root = take(
                    runtime::file_path::make("/kwaque/space-publication"));
                  take(
                    co_await drive.lifecycle(files.create_directories(root)));
                  stabilize_root(files);
                  const auto name = take(runtime::file_name::make("control"));
                  local_file_publisher<fake_file_system> publisher{
                    files,
                    budget,
                    {owner(),
                     root,
                     root,
                     name,
                     runtime::file_rename_policy::no_replace,
                     {}}};
                  runtime::first_failure first;
                  try {
                      seastar::abort_source abort;
                      codec::cooperative_work work{
                        codec::limits::defaults(), abort};
                      auto result = co_await drive.lifecycle(publisher.publish(
                        {owner(), generation(1), {}}, payload('s'), work));
                      BOOST_REQUIRE(result.failure.error());
                      BOOST_CHECK(
                        runtime::file_detail(*result.failure.error())
                        == detail);
                      // A rename refused with neither name changed is as
                      // untouched as one never attempted.
                      BOOST_CHECK(
                        result.disposition
                        == local_publication_disposition::untouched);
                      BOOST_CHECK_EQUAL(result.space_refused, unwritten);
                      BOOST_CHECK_EQUAL(publisher.fenced(), !unwritten);
                      // Reading a refusal for space allocates nothing, with the
                      // injector armed to fail the first allocation.
                      {
                          const runtime::operation_error other{
                            errc::queue_full};
                          auto& injector
                            = seastar::memory::local_failure_injector();
                          const auto before
                            = seastar::memory::stats().mallocs();
                          injector.fail_after(0);
                          const bool kind = result.failure.error()
                                            && storage::refuses_space(
                                              *result.failure.error())
                                            && !storage::refuses_space(other);
                          const bool kept
                            = result.space_refused
                              && result.disposition
                                   == local_publication_disposition::untouched
                              && !result.failure.exception()
                              && result.failure.error().has_value();
                          const bool failed = injector.failed();
                          injector.cancel();
                          const auto allocated
                            = seastar::memory::stats().mallocs() - before;
#if defined(SEASTAR_DEFAULT_ALLOCATOR)
                          // The system allocator keeps no count.
                          const bool counted = false;
#else
                          const bool counted = true;
#endif
                          BOOST_CHECK(kind);
                          BOOST_CHECK_EQUAL(kept, unwritten);
                          BOOST_CHECK(!failed);
                          BOOST_CHECK(!counted || allocated == 0);
                      }
                      const auto temporary = take(local_child_path(
                        root,
                        take(local_temporary_name(name, generation(1), 0))));
                      BOOST_CHECK(!take(
                        co_await drive.lifecycle(files.exists(temporary))));
                      if (unwritten) {
                          auto again = co_await drive.lifecycle(
                            publisher.publish(
                              {owner(), generation(1), {}},
                              payload('t'),
                              work));
                          if (
                            point == runtime::builtin_fault_point::file_open) {
                              take(again.failure.outcome());
                              BOOST_CHECK(
                                again.disposition
                                == local_publication_disposition::durable);
                          } else {
                              BOOST_CHECK(again.space_refused);
                              BOOST_CHECK(!publisher.fenced());
                          }
                      }
                  } catch (...) {
                      first.observe(std::current_exception());
                  }
                  take(co_await drive.lifecycle(publisher.close()));
                  take(first.outcome());
                  if (point == runtime::builtin_fault_point::file_open)
                      co_await check_contents(
                        files, take(local_child_path(root, name)), drive, 't');
              });
        }
    }
}

// What the device answered a measured writer's append decides what becomes of
// the publisher and of the device, whatever the writer makes of it.
SEASTAR_TEST_CASE(measured_publication_keeps_what_the_device_answered) {
    using runtime::file_failure_detail;
    for (const auto detail :
         {file_failure_detail::no_space, file_failure_detail::device_io}) {
        for (const auto then :
             {after_failure::returns_it,
              after_failure::deaf,
              after_failure::its_own,
              after_failure::throws}) {
            co_await with_environment(
              config(
                {.faults = {fault_at(
                   1,
                   runtime::builtin_fault_point::file_write,
                   std::nullopt,
                   2,
                   runtime::fault_action::file_failure_before_effect,
                   detail)}}),
              [detail, then](auto& environment, auto& budget, auto drive)
                -> seastar::future<> {
                  auto& files = environment.file_system();
                  auto root = take(
                    runtime::file_path::make("/kwaque/measured-failure"));
                  take(
                    co_await drive.lifecycle(files.create_directories(root)));
                  stabilize_root(files);
                  auto publisher = measured_publisher(
                    files, budget, root, "measured");
                  auto latch = seastar::make_lw_shared<storage::device_latch>();
                  publisher.share_device_latch(latch);
                  seastar::abort_source abort;
                  codec::cooperative_work work{
                    codec::limits::defaults(), abort};
                  auto made = co_await drive.lifecycle(publisher.publish_stream(
                    {owner(), generation(1), {}},
                    measured_pages{4, 0, then},
                    byte_count{64_KiB},
                    byte_count{64_KiB},
                    work));
                  const bool space = detail == file_failure_detail::no_space;
                  BOOST_REQUIRE(made.failure.error());
                  BOOST_CHECK(
                    runtime::file_detail(*made.failure.error()) == detail);
                  BOOST_CHECK(
                    made.disposition
                    == local_publication_disposition::untouched);
                  BOOST_CHECK_EQUAL(made.space_refused, space);
                  BOOST_CHECK_EQUAL(publisher.fenced(), !space);
                  BOOST_CHECK_EQUAL(latch->failure().has_value(), !space);
                  take(co_await drive.lifecycle(publisher.close()));
              });
        }
    }
}

// A rename that changed a name and then answered that space ran out is no
// refusal with nothing visible: the publisher is fenced, and the final name
// holds what the rename moved there.
SEASTAR_TEST_CASE(local_publication_rename_that_changed_a_name_fences) {
    co_await with_environment(
      config(
        {.faults = {fault_at(
           1,
           runtime::builtin_fault_point::file_rename,
           std::nullopt,
           1,
           runtime::fault_action::file_failure_after_effect,
           runtime::file_failure_detail::no_space)}}),
      [](auto& environment, auto& budget, auto drive) -> seastar::future<> {
          auto& files = environment.file_system();
          auto root = take(runtime::file_path::make("/kwaque/changed-rename"));
          take(co_await drive.lifecycle(files.create_directories(root)));
          stabilize_root(files);
          const auto name = take(runtime::file_name::make("control"));
          local_file_publisher<fake_file_system> publisher{
            files,
            budget,
            {owner(),
             root,
             root,
             name,
             runtime::file_rename_policy::no_replace,
             {}}};
          runtime::first_failure first;
          try {
              seastar::abort_source abort;
              codec::cooperative_work work{codec::limits::defaults(), abort};
              auto result = co_await drive.lifecycle(publisher.publish(
                {owner(), generation(1), {}}, payload('r'), work));
              BOOST_REQUIRE(result.failure.error());
              BOOST_CHECK(
                runtime::file_detail(*result.failure.error())
                == runtime::file_failure_detail::no_space);
              BOOST_CHECK(!result.space_refused);
              BOOST_CHECK(
                result.disposition == local_publication_disposition::uncertain);
              BOOST_CHECK(publisher.fenced());
          } catch (...) {
              first.observe(std::current_exception());
          }
          take(co_await drive.lifecycle(publisher.close()));
          take(first.outcome());
          co_await check_contents(
            files, take(local_child_path(root, name)), drive, 'r');
      });
}

SEASTAR_TEST_CASE(
  local_publication_parent_close_error_preserves_durable_outcome) {
    co_await with_environment(
      config(
        {.faults = {fault_at(
           1,
           runtime::builtin_fault_point::directory_cursor_close,
           std::nullopt,
           1,
           runtime::fault_action::error)}}),
      [](auto& environment, auto& budget, auto drive) -> seastar::future<> {
          auto& files = environment.file_system();
          auto root = take(runtime::file_path::make("/kwaque/close-failure"));
          take(co_await drive.lifecycle(files.create_directories(root)));
          stabilize_root(files);
          local_file_publisher<fake_file_system> publisher{
            files,
            budget,
            {owner(),
             root,
             root,
             take(runtime::file_name::make("control")),
             runtime::file_rename_policy::no_replace,
             {}}};
          runtime::first_failure first;
          try {
              seastar::abort_source abort;
              codec::cooperative_work work{codec::limits::defaults(), abort};
              auto result = co_await drive.lifecycle(publisher.publish(
                {owner(), generation(1), {}}, payload('d'), work));
              BOOST_REQUIRE(result.failure.error());
              BOOST_CHECK(
                result.failure.error()->code() == errc::fault_injected);
              BOOST_CHECK(
                result.disposition == local_publication_disposition::durable);
              BOOST_CHECK(
                result.stage == local_publication_stage::directory_synced);
              BOOST_CHECK(publisher.fenced());
          } catch (...) {
              first.observe(std::current_exception());
          }
          take(co_await drive.lifecycle(publisher.close()));
          take(first.outcome());
          take(co_await drive.lifecycle(files.crash()));
          files.power_on();
          co_await check_contents(
            files,
            take(local_child_path(
              root, take(runtime::file_name::make("control")))),
            drive,
            'd');
      });
}

SEASTAR_TEST_CASE(local_publication_joins_accepted_barrier_after_abort) {
    co_await with_environment(
      config(
        {.faults = {fault_at(
           1,
           runtime::builtin_fault_point::file_flush,
           std::nullopt,
           1,
           runtime::fault_action::drop_completion)}}),
      [](auto& environment, auto& budget, auto drive) -> seastar::future<> {
          auto& files = environment.file_system();
          auto root = take(
            runtime::file_path::make("/kwaque/pending-publication"));
          take(co_await drive.lifecycle(files.create_directories(root)));
          stabilize_root(files);
          local_file_publisher<fake_file_system> publisher{
            files,
            budget,
            {owner(),
             root,
             root,
             take(runtime::file_name::make("control")),
             runtime::file_rename_policy::no_replace,
             {}}};
          seastar::abort_source abort;
          codec::cooperative_work work{codec::limits::defaults(), abort};
          auto pending = publisher.publish(
            {owner(), generation(1), {}}, payload('p'), work);
          bool consumed = false;
          std::optional<seastar::future<runtime::result<void>>> closing;
          runtime::first_failure first;
          try {
              co_await drive.lifecycle(
                fake_file_test_access::wait_parked(
                  files, fake_submission_kind::flush, 1));
              abort.request_abort();
              environment.request_abort();
              closing.emplace(publisher.close());
              BOOST_CHECK(!pending.available());
              BOOST_CHECK(!closing->available());
              BOOST_CHECK_EQUAL(budget.snapshot().handles, 2U);
              take(co_await drive.lifecycle(files.stop()));
              consumed = true;
              auto result = co_await drive.lifecycle(std::move(pending));
              auto stopped = co_await drive.lifecycle(std::move(*closing));
              closing.reset();
              take(stopped);
              BOOST_CHECK(result.failure.failed());
              BOOST_CHECK(result.stage == local_publication_stage::written);
              BOOST_CHECK(
                result.disposition == local_publication_disposition::untouched);
          } catch (...) {
              first.observe(std::current_exception());
          }
          static_cast<void>(co_await drive.lifecycle(files.stop()));
          // The earlier path marks consumed before transferring the future.
          if (!consumed)
              // NOLINTNEXTLINE(bugprone-use-after-move)
              static_cast<void>(co_await drive.lifecycle(std::move(pending)));
          if (closing)
              static_cast<void>(co_await drive.lifecycle(std::move(*closing)));
          static_cast<void>(co_await drive.lifecycle(publisher.close()));
          take(first.outcome());
      });
}
