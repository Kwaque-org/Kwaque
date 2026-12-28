// The storage stage's failure actions in a process of their own: the stage
// over a native store of three devices on every shard, with the process's
// fatal action, and one failure met through a shard's engine or its idle
// probe: a report into the engine's entry for its owners' failures, a device
// its device table fails, or a probe its device refuses. A scenario that ends
// the process never returns; one that does not prints what it saw and
// returns 0.
#include "src/broker/crash_limiter.h"
#include "src/broker/crash_recorder.h"
#include "src/broker/fatal_action.h"
#include "src/broker/startup_policy.h"
#include "src/broker/storage_sampling.h"
#include "src/broker/storage_stage_test_support.h"
#include "src/config/bootstrap_config.h"
#include "src/runtime/first_failure.h"
#include "src/runtime/stall_watch.h"
#include "src/storage/local_paths.h"
#include "src/storage/space_sampler.h"
#include "src/storage/tests/local_engine_test_access.h"

#include <seastar/core/app-template.hh>
#include <seastar/core/coroutine.hh>
#include <seastar/core/sleep.hh>
#include <seastar/core/smp.hh>
#include <seastar/core/when_all.hh>

#include <boost/program_options.hpp>
#include <sys/resource.h>

#include <array>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <filesystem>
#include <fstream>
#include <memory>
#include <optional>
#include <stdexcept>
#include <string>
#include <unistd.h>
#include <utility>
#include <vector>

namespace {
using namespace kwaque::broker::testing::stage;
namespace broker = kwaque::broker;
namespace runtime = kwaque::runtime;
namespace storage = kwaque::storage;
using kwaque::errc;

void say(const char* text) {
    std::fputs(text, stdout);
    std::fflush(stdout);
}

runtime::operation_error file(runtime::file_failure_detail detail) {
    return runtime::make_file_error(runtime::file_failure_code(detail), detail);
}

template<typename Id>
Id id_of(std::uint8_t byte) {
    std::array<std::uint8_t, 16> bytes{};
    bytes.fill(byte);
    return Id::make(bytes).value();
}
// The segment a segment's report names; no shard's table holds it.
storage::segment_context failing_segment() {
    return storage::segment_context::make(
             id_of<kwaque::model::cluster_id>(0x11),
             id_of<kwaque::model::topic_id>(0x22),
             id_of<kwaque::model::range_id>(0x33),
             id_of<kwaque::model::segment_id>(0xab),
             kwaque::model::segment_generation::make(7).value())
      .value();
}

// A report as the engine's owners make it: the WAL's and the control
// record's name no device, a segment's names its segment and its device.
storage::local_storage_failure report(
  storage::local_storage_path path,
  runtime::operation_error error,
  std::optional<std::uint8_t> on = std::nullopt) {
    runtime::first_failure failure;
    failure.observe(error);
    storage::local_storage_failure made{path, std::nullopt, failure};
    if (path == storage::local_storage_path::segment)
        made.segment = failing_segment();
    if (on) made.device = device(*on);
    return made;
}

// Runs `told` on shard 1 with its stage.
template<typename Told>
seastar::future<> on_shard_one(const setup_type* shared, Told told) {
    return seastar::smp::submit_to(
      1, [shared, told = std::move(told)] { told(*shared->stages[1]); });
}

// Shard 1's engine is told `made` through its entry for its owners'
// failures, which keeps the engine's order: what the stage then does is what
// it does for the owner that met it.
seastar::future<>
reported(const setup_type* shared, storage::local_storage_failure made) {
    return on_shard_one(shared, [made = std::move(made)](auto& stage) {
        storage::local_engine_test_access::failed(*stage.engine(), made);
    });
}

// Shard 1's metadata journal ended for `why`.
template<typename Failure>
seastar::future<> journal_failed(const setup_type* shared, Failure why) {
    return on_shard_one(shared, [why = std::move(why)](auto& stage) {
        runtime::first_failure failure;
        failure.observe(why);
        stage.journal_failed(failure);
    });
}

// Shard `shard`'s device table fails `which` for `detail`, as any of the
// shard's operations there does: its verdict reaches the stage through the
// engine's devices sink.
seastar::future<> failed_on(
  const setup_type* shared,
  unsigned shard,
  std::uint8_t which,
  runtime::file_failure_detail detail) {
    return seastar::smp::submit_to(shard, [shared, shard, which, detail] {
        shared->stages[shard]->engine()->placement()->failed(
          device(which), file(detail));
    });
}

// Waits until every shard's device table holds `which` failed for `cause`.
seastar::future<bool> failed_everywhere(
  const setup_type* shared, std::uint8_t which, storage::device_failure cause) {
    for (int waited = 0; waited != 2000; ++waited) {
        bool all = true;
        for (unsigned shard = 0; shard != seastar::this_smp_shard_count();
             ++shard)
            all = all
                  && co_await seastar::smp::submit_to(
                       shard,
                       [shared, shard, which] {
                           return shared->stages[shard]
                             ->engine()
                             ->placement()
                             ->cause(device(which));
                       })
                       == cause;
        if (all) co_return true;
        co_await seastar::sleep(std::chrono::milliseconds{1});
    }
    co_return false;
}

// One open on shard 1's file system with no descriptor left below the soft
// limit, which the shard's descriptor clock takes; `restore` then puts the
// limit back and opens again, which clears it.
// `idle`: the limit is put back and the probe opens nothing more, so only the
// shard's own open each period can clear the clock.
seastar::future<> short_of_descriptors(
  std::vector<test_context>* contexts,
  std::filesystem::path directory,
  bool restore,
  bool idle = false) {
    co_await seastar::smp::submit_to(
      1, [contexts, directory, restore, idle]() -> seastar::future<> {
          auto& files = (*contexts)[1].file_system();
          struct ::rlimit kept{};
          ::getrlimit(RLIMIT_NOFILE, &kept);
          const int lowest = ::dup(0);
          if (lowest < 0) throw std::runtime_error("no descriptor to take");
          ::close(lowest);
          struct ::rlimit lowered = kept;
          lowered.rlim_cur = static_cast<rlim_t>(lowest);
          ::setrlimit(RLIMIT_NOFILE, &lowered);
          const auto path = runtime::file_path::make(
                              (directory / "descriptor-probe").string())
                              .value();
          auto refused = co_await files.open(
            path, {.access = runtime::file_access::read_write, .create = true});
          if (refused) static_cast<void>(co_await refused->close());
          if (!files.descriptor_short_since())
              throw std::runtime_error("no open was refused for descriptors");
          say("descriptors short\n");
          if (!restore) co_return;
          ::setrlimit(RLIMIT_NOFILE, &kept);
          if (idle) {
              say("descriptors restored idle\n");
              co_return;
          }
          auto opened = co_await files.open(
            path, {.access = runtime::file_access::read_write, .create = true});
          if (!opened) throw std::runtime_error("the open after was refused");
          static_cast<void>(co_await opened->close());
          if (files.descriptor_short_since())
              throw std::runtime_error("an open that succeeded kept the clock");
          say("descriptors restored\n");
      });
}

// A sampler of the stage's pools whose every pass throws, ending as the
// stage's sampler ends: the third pass in a row ends the process.
seastar::future<> thrown_sampling(const setup_type* shared) {
    auto* context = shared->contexts.at(seastar::this_shard_id());
    std::unique_ptr<storage::space_sampler> sampler;
    auto made = storage::space_sampler::make(
      {.pools = shared->pool_paths,
       .filesystems = shared->pool_filesystems,
       .shards = static_cast<std::uint32_t>(seastar::this_smp_shard_count()),
       .space =
         [context, shared](std::size_t pool) {
             return context->file_system()
               .space(shared->pool_paths[pool])
               .then([](auto read) {
                   return storage::space_sampler::space_read{std::move(read)};
               });
         },
       .owed = [](std::uint32_t)
         -> seastar::future<
           runtime::result<storage::space_sampler::owed_bytes>> {
           throw std::runtime_error("a pass threw");
       },
       .hand =
         [](std::uint32_t, storage::space_sampler::pool_shares) {
             return seastar::make_ready_future<>();
         },
       .failed =
         [shared, &sampler](const runtime::first_failure& why) noexcept {
             broker::end_space_sampling(
               shared->fatal, why, sampler ? sampler->failed_passes() : 0);
         }},
      {});
    if (!made) throw std::runtime_error("the sampler was not made");
    sampler = std::move(*made);
    for (int pass = 0; pass != 3; ++pass) {
        co_await sampler->sample();
        say("pass threw\n");
    }
}

seastar::future<int>
exercise(std::string scenario, std::filesystem::path directory) {
    // As the broker's start does: counted, then a crash report prepared.
    seastar::abort_source abort;
    broker::crash_limiter limiter;
    co_await limiter.start(
      directory,
      broker::detail::identify_configuration("storage stage probe"),
      false,
      abort,
      kwaque::config::bootstrap_config{}.crash_loop_limit);
    broker::crash_recorder recorder;
    co_await recorder.start(directory, abort);
    const auto control = scenario == "last-data"
                             || scenario == "last-data-segment"
                           ? storage::local_device_role::wal_control
                           : storage::local_device_role::all;
    int status = 0;
    co_await with_stage_in(
      directory,
      [&](setup_type& setup, std::vector<test_context>& contexts)
        -> seastar::future<> {
          auto& stamps = setup.stamps;
          setup.period = std::chrono::milliseconds{20};
          setup.descriptor_window = std::chrono::milliseconds{300};
          if (scenario == "control-probe") {
              // Shard 0 probes every device; the store device's probe file
              // refuses every write.
              for (const auto& spec : setup.specs)
                  setup.probes.push_back(
                    storage::idle_probe_spec{
                      .path
                      = runtime::file_path::make(
                          spec.root.value() + "/"
                          + std::string{storage::local_deployment_probe_name})
                          .value(),
                      .block = kwaque::byte_count{4096}});
              const std::filesystem::path refused{
                setup.probes[0]->path.value()};
              {
                  std::ofstream made{refused};
              }
              std::filesystem::permissions(
                refused,
                std::filesystem::perms::owner_read,
                std::filesystem::perm_options::replace);
          }
          const setup_type* shared = &setup;
          std::vector<test_context>* table = &contexts;
          const auto ended = co_await run_stage(
            setup,
            contexts,
            [](storage_owner&) { return seastar::make_ready_future<>(); },
            false,
            [&](storage_owner& owners) -> seastar::future<> {
                using storage::local_storage_path;
                using detail = runtime::file_failure_detail;
                say("started\n");
                if (scenario == "wal-during-stop") {
                    // The stop's early notice on every shard first: a fatal
                    // verdict met while stopping ends the process all the
                    // same, never as a kept failure of the stop.
                    co_await owners.request_abort();
                    say("stopping\n");
                    co_await reported(
                      shared,
                      report(local_storage_path::wal, file(detail::device_io)));
                } else if (scenario == "wal")
                    co_await reported(
                      shared,
                      report(local_storage_path::wal, file(detail::device_io)));
                else if (scenario == "journal")
                    co_await journal_failed(shared, file(detail::device_io));
                else if (scenario == "journal-memory")
                    co_await journal_failed(
                      shared,
                      runtime::operation_error{
                        errc::resource_exhausted,
                        runtime::operation_kind::journal});
                else if (scenario == "journal-unknown")
                    co_await journal_failed(
                      shared,
                      std::make_exception_ptr(
                        std::logic_error{"no failure of a journal's"}));
                else if (scenario == "journal-stop") {
                    co_await owners.request_abort();
                    for (const auto own : {errc::aborted, errc::closed})
                        co_await journal_failed(
                          shared,
                          runtime::operation_error{
                            own, runtime::operation_kind::journal});
                } else if (scenario == "journal-during-stop") {
                    co_await owners.request_abort();
                    say("stopping\n");
                    co_await journal_failed(shared, file(detail::device_io));
                } else if (scenario == "control")
                    co_await reported(
                      shared,
                      report(
                        local_storage_path::control, file(detail::device_io)));
                else if (scenario == "control-memory")
                    co_await reported(
                      shared,
                      report(
                        local_storage_path::control,
                        runtime::operation_error{
                          errc::resource_exhausted,
                          runtime::operation_kind::file}));
                else if (scenario == "internal")
                    co_await reported(
                      shared,
                      report(
                        local_storage_path::internal,
                        runtime::operation_error{
                          errc::invalid_argument,
                          runtime::operation_kind::file}));
                else if (scenario == "damage")
                    co_await reported(
                      shared,
                      report(
                        local_storage_path::damage,
                        runtime::operation_error{
                          errc::corrupt_data, runtime::operation_kind::file}));
                else if (scenario == "combined-segment")
                    co_await reported(
                      shared,
                      report(
                        local_storage_path::segment,
                        file(detail::device_io),
                        store_device));
                else if (scenario == "combined-device")
                    co_await failed_on(
                      shared, 1, store_device, detail::device_io);
                else if (scenario == "control-probe")
                    say("probing\n");
                else if (
                  scenario == "data-device" || scenario == "permission"
                  || scenario == "last-data"
                  || scenario == "last-data-segment") {
                    const bool permission = scenario == "permission";
                    const auto why = permission ? detail::permission
                                                : detail::device_io;
                    // Two shards' own operations fail it at once.
                    co_await seastar::when_all_succeed(
                      failed_on(shared, 1, data_device, why),
                      failed_on(shared, 2, data_device, why));
                    if (!co_await failed_everywhere(
                          shared,
                          data_device,
                          permission ? storage::device_failure::permission
                                     : storage::device_failure::io_error))
                        throw std::runtime_error(
                          "the data device was not failed on every shard");
                    say("set aside on every shard\n");
                    std::printf("left to the judge");
                    for (std::size_t i = 0; i != 3; ++i)
                        if (!stamps.aside(i)) std::printf(" %zu", i);
                    say("\n");
                    if (scenario == "last-data")
                        co_await failed_on(
                          shared, 1, spare_device, detail::device_io);
                    else if (scenario == "last-data-segment")
                        co_await reported(
                          shared,
                          report(
                            local_storage_path::segment,
                            file(detail::device_io),
                            spare_device));
                } else if (scenario == "descriptors")
                    co_await short_of_descriptors(table, directory, false);
                else if (scenario == "descriptors-reset")
                    co_await short_of_descriptors(table, directory, true);
                else if (scenario == "descriptors-idle")
                    co_await short_of_descriptors(table, directory, true, true);
                else if (scenario == "sampler-thrown")
                    co_await thrown_sampling(shared);
                else
                    throw std::runtime_error("no such scenario");
                // An end runs on the reporting shard or in its storage entry
                // within a period: give it a second.
                co_await seastar::sleep(std::chrono::seconds{1});
                say("survived\n");
            });
          if (ended) {
              say("the start failed\n");
              status = 3;
          }
      },
      control);
    co_await recorder.stop();
    co_return status;
}

} // namespace

int main(int argc, char** argv) {
    seastar::app_template::seastar_options options;
    broker::detail::configure_allocation_failure_policy(options);
    seastar::app_template app(std::move(options));
    app.add_options()(
      "scenario", boost::program_options::value<std::string>()->required())(
      "directory", boost::program_options::value<std::string>()->required());
    return app.run(argc, argv, [&app] {
        const auto& configuration = app.configuration();
        return exercise(
          configuration["scenario"].as<std::string>(),
          std::filesystem::path{configuration["directory"].as<std::string>()});
    });
}
