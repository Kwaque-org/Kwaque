#include "src/base/units.h"
#include "src/codec/xxh3.h"
#include "src/resource/resource_registry.h"
#include "src/runtime/production/clocks.h"
#include "src/runtime/production/timer.h"
#include "src/runtime/testing/test_directory.h"
#include "src/storage/tests/wal_bench_child.h"
#include "src/storage/tests/wal_bench_file.h"
#include "src/storage/wal_group_commit.h"

#include <seastar/core/condition-variable.hh>
#include <seastar/core/posix.hh>
#include <seastar/core/reactor.hh>
#include <seastar/core/sleep.hh>
#include <seastar/core/thread_cputime_clock.hh>
#include <seastar/core/timer.hh>
#include <seastar/util/later.hh>
#include <seastar/util/tmp_file.hh>

#include <charconv>
#include <cinttypes>
#include <cstdio>
#include <cstring>
#include <deque>
#include <fstream>
#include <span>
#include <string>
#include <string_view>

namespace kwaque::storage::testing {
namespace {
using store_contract::require;
using store_contract::take;
using clock = runtime::production::monotonic_clock;
using wal_bench_support::measurement_time;
#if defined(KWAQUE_WAL_TIMING_ONLY)
constexpr bool timing_only = true;
#else
constexpr bool timing_only = false;
#endif

enum class arrival_profile {
    fixed,
    burst,
    isolated,
    paced,
    retained,
    rotation,
    timeout
};
constexpr const char* profile_name(arrival_profile profile) {
    switch (profile) {
    case arrival_profile::fixed:
        return "fixed";
    case arrival_profile::burst:
        return "burst";
    case arrival_profile::isolated:
        return "isolated";
    case arrival_profile::paced:
        return "paced";
    case arrival_profile::retained:
        return "retained";
    case arrival_profile::rotation:
        return "rotation";
    case arrival_profile::timeout:
        return "timeout";
    }
    return "invalid";
}
struct request_sample final {
    std::uint64_t planned{0}, started{0}, admitted{0}, terminal{0};
    std::uint64_t begin{0}, end{0}, covering_end{0};
    std::uint32_t file{0};
    bool accepted{false}, timeout{false};
};

// The final cohort observer has completed. Verify every member's immutable
// result synchronously before releasing the retained window's admission.
void finish_aggregate(
  std::span<std::optional<wal_commit_ticket>> tickets,
  std::span<request_sample> requests,
  const wal_captured_boundary& cut) {
    require(tickets.size() == requests.size(), "aggregate window size changed");
    for (std::size_t i = 0; i != tickets.size(); ++i) {
        auto& ticket = *tickets[i];
        auto ready = take(ticket.observe());
        require(ready.available(), "cohort left a group unsettled");
        auto result = ready.get();
        take(result.failure().outcome());
        require(
          result.boundary() == ticket.boundary() && result.receipt()
            && result.receipt()->boundary() == cut,
          "aggregate cohort changed group certification");
        requests[i].covering_end = cut.cursor().position().value();
        tickets[i].reset();
    }
}
struct cohort_timer final {
    runtime::production::timer& timer;
    bool instrumented;
    std::uint64_t wait_ns{0};
    seastar::future<runtime::result<void>> sleep_until(
      runtime::monotonic_time deadline, seastar::abort_source& abort) {
        const auto before = instrumented ? measurement_time() : 0;
        auto done = seastar::defer([&] noexcept {
            if (instrumented) wait_ns += measurement_time() - before;
        });
        co_return co_await timer.sleep_until(deadline, abort);
    }
    void request_abort() noexcept { timer.request_abort(); }
    seastar::future<runtime::result<void>> stop() { return timer.stop(); }
};
struct commit_driver final {
    template<typename T>
    seastar::future<T> lifecycle(seastar::future<T> future) const {
        return future;
    }
};
std::array<char, 33> hex_digest(codec::content_digest digest) {
    std::array<char, 33> result{};
    constexpr char digits[] = "0123456789abcdef";
    for (std::size_t i = 0; i != digest.size(); ++i) {
        result[2 * i] = digits[digest[i] >> 4U];
        result[2 * i + 1] = digits[digest[i] & 15U];
    }
    return result;
}

// How the saturation search steps its offered rate. Each value is the default
// unless the environment sets a whole number within its bound.
struct saturation_plan final {
    // Requests a second at the first step, and what a first pass adds.
    std::uint64_t first_rate, increment;
    // A step plans this many requests, and more where they would not fill
    // its shortest period.
    std::uint64_t step_requests, step_milliseconds;
    std::uint64_t maximum_steps;

    static std::uint64_t
    setting(const char* name, std::uint64_t fallback, std::uint64_t maximum) {
        const char* text = std::getenv(name);
        if (!text) return fallback;
        std::uint64_t value = 0;
        const char* end = text + std::strlen(text);
        const auto parsed = std::from_chars(text, end, value);
        if (
          parsed.ec != std::errc{} || parsed.ptr != end || value == 0
          || value > maximum)
            throw std::runtime_error(
              std::string{name} + " must be a whole number from 1 to "
              + std::to_string(maximum));
        return value;
    }
    static saturation_plan from_environment() {
        return {
          .first_rate = setting(
            "KWAQUE_WAL_SATURATION_FIRST_RATE", 500, 1'000'000),
          .increment = setting(
            "KWAQUE_WAL_SATURATION_INCREMENT", 500, 1'000'000),
          .step_requests = setting(
            "KWAQUE_WAL_SATURATION_STEP_REQUESTS", 128, 4096),
          .step_milliseconds = setting(
            "KWAQUE_WAL_SATURATION_STEP_MILLISECONDS", 100, 10'000),
          .maximum_steps = setting("KWAQUE_WAL_SATURATION_STEPS", 12, 24)};
    }
    // The bounds above keep every rate the search can reach, times a period
    // in milliseconds, inside 64 bits.
    [[nodiscard]] std::uint64_t planned(std::uint64_t rate) const noexcept {
        return std::max(step_requests, (rate * step_milliseconds + 999) / 1000);
    }
};

struct wal_commit_bench {
    wal_commit_bench() { wal_bench_support::initialize(); }

    template<
      bool Coordinated,
      std::size_t Size,
      bool Fragmented,
      std::uint64_t Delay,
      arrival_profile Profile,
      std::uint32_t Target = 4,
      std::uint64_t TargetBytes = runtime::maximum_file_io_bytes.value(),
      std::uint32_t Capacity = 8>
    seastar::future<std::size_t> measure() {
        constexpr std::size_t count = Size >= 8_MiB                       ? 2
                                      : Size >= 4_MiB                     ? 8
                                      : Profile == arrival_profile::paced ? 128
                                                                          : 32;
        constexpr std::size_t window = std::min<std::size_t>(4, count);
        constexpr bool fixed = Profile == arrival_profile::fixed
                               || Profile == arrival_profile::rotation;
        static_assert(Coordinated || fixed);
        const bool aggregate = std::getenv("KWAQUE_WAL_AGGREGATE_TIMING")
                               != nullptr;
        require(
          !aggregate || Profile == arrival_profile::fixed,
          "aggregate timing requires a fixed single-file workload");
        const auto affinity = seastar::get_current_cpuset();
        const char* comparison = std::getenv("KWAQUE_WAL_COMPARISON_ID");
        if (!comparison) comparison = "";
        const std::string_view comparison_id{comparison};
        require(
          comparison_id.empty()
            || (comparison_id.size() == 64 && comparison_id.find_first_not_of("0123456789abcdef") == std::string_view::npos),
          "comparison ID must be a SHA-256 context digest");
        const bool preallocate = std::getenv("KWAQUE_WAL_PREALLOCATE")
                                 != nullptr;
        require(
          !preallocate || Profile != arrival_profile::rotation,
          "rotation uses growing files");
        // The writer zero-writes a window covering every measured write before
        // measurement and makes small cohorts durable by synchronized writes,
        // so a cohort needs no flush unless one of its writes was ordinary.
        // It replaces the fallocated setup extent for this owner.
        const bool zero_written = std::getenv("KWAQUE_WAL_ZERO_WRITTEN")
                                  != nullptr;
        require(
          !zero_written || Profile != arrival_profile::rotation,
          "rotation uses growing files");
        constexpr std::uint64_t zero_window = std::min<std::uint64_t>(
          128_MiB,
          ((8192 + count * (Size + 64_KiB) + 2_MiB - 1) / 2_MiB) * 2_MiB);
        const bool foreground_probe = std::getenv("KWAQUE_WAL_FOREGROUND_PROBE")
                                      != nullptr;
        const auto configuration = resource::resource_config::from_total_memory(
                                     byte_count{
                                       seastar::memory::stats().total_memory()})
                                     .value();
        resource::resource_registry registry;
        co_await registry.start(configuration);
        resource::resource_manager manager{registry.handles()};
        runtime::production::timer timer;
        runtime::first_failure failed;
        try {
            co_await manager.start();
            co_await seastar::tmp_dir::do_with(
              runtime::testing::test_directory_template(),
              seastar::coroutine::lambda(
                [&](seastar::tmp_dir& directory) -> seastar::future<> {
                    wal_bench_support::file_system files{!timing_only};
                    const auto root = take(
                      runtime::file_path::make(
                        (directory.get_path() / "store").string()));
                    take(co_await files.create_directories(root));
                    const auto status = co_await seastar::file_stat(
                      root.value(), seastar::follow_symlink::no);
                    const auto spec = store_contract::specification(
                      root, {status.device_id, status.inode_number});
                    const std::array specs{spec};
                    store_contract::ownership_input owner{specs};
                    workload_budget budget{
                      manager.acquire_workload(
                        resource::workload_class::metadata),
                      {.tasks = 512,
                       .bytes = byte_count{96_MiB},
                       .handles = 32},
                      charge};
                    auto writer_config = wal_writer_contract::configuration();
                    writer_config.capacity_bytes = byte_count{128_MiB};
                    // A zero-written file is measured alone, and holds
                    // the fewest files beside it.
                    if (zero_written) {
                        writer_config.preallocation_bytes = byte_count{
                          zero_window};
                        writer_config.retained_files
                          = minimum_retained_wal_files;
                    }
                    writer_config.children.working_bytes = byte_count{16_MiB};
                    co_await wal_append_contract::with_writer(
                      files,
                      owner,
                      spec,
                      budget,
                      commit_driver{},
                      writer_config,
                      [&](auto& writer, auto& work) -> seastar::future<> {
                          auto child = co_await wal_bench_support::child(
                            Size, work);
                          if constexpr (Fragmented) {
                              auto fragmented
                                = co_await codec::bench::copy_layout(
                                  std::move(child).release_bytes(),
                                  257,
                                  work,
                                  byte_count{32_MiB},
                                  1020);
                              child = (co_await validate_encoded_assigned_batch(
                                         std::move(fragmented),
                                         batch_expected(),
                                         {byte_count{32_MiB},
                                          byte_count{1_MiB},
                                          charge},
                                         work))
                                        .value();
                          }
                          const auto child_bytes = child.bytes().size().value();
                          const auto child_fragments
                            = child.bytes().fragment_count();
                          auto backing = take(
                            budget.try_reserve_buffer(child.bytes()));
                          std::optional<admitted_wal_batch> seed{take(
                            admitted_wal_batch::make(
                              std::move(child),
                              std::move(backing),
                              wal_bench_support::child_time,
                              charge))};
                          const auto expected
                            = wal_writer_contract::child_context(
                              spec.owner.cluster());
                          const auto initial_head = *writer.prepared_head();
                          const wal_prepare_expectation initial{
                            wal_write_context::make(
                              initial_head.incarnation,
                              alignment(8192),
                              runtime::file_position{8192})
                              .value(),
                            runtime::file_position{8192},
                            expected.target,
                            expected.target_data_start,
                            expected.routing_epoch,
                            expected.batch,
                            expected.profile,
                            expected.target_profile};
                          const auto encoded_size
                            = preflight_wal_prepare(
                                seed->batch(),
                                initial,
                                envelope_placement::ends_span,
                                work.policy(),
                                {runtime::maximum_file_io_bytes,
                                 runtime::maximum_file_io_bytes})
                                .value()
                                .encoded_bytes();
                          const auto setup_extent
                            = ((8192 + count * encoded_size.value() + 2_MiB - 1)
                               / 2_MiB)
                              * 2_MiB;
                          require(
                            !zero_written || setup_extent <= zero_window,
                            "zero-written window does not cover the workload");
                          std::array<std::optional<wal_group>, count> offers;
                          std::array<std::optional<workload_reservation>, count>
                            preparation;
                          for (std::size_t i = 0; i != count; ++i) {
                              auto pair = take(
                                co_await prepare_wal_children(
                                  std::move(*seed),
                                  expected,
                                  budget,
                                  writer_config.children,
                                  work));
                              seed.reset();
                              seed.emplace(std::move(pair.segment));
                              preparation[i].emplace(
                                std::move(pair.preparation));
                              offers[i].emplace(
                                take(wal_group::make(budget, 1)));
                              take(
                                offers[i]->append(
                                  std::move(pair.wal),
                                  expected,
                                  expected.target_data_start));
                          }
                          auto verification_child = std::move(*seed).release();
                          seed.reset();
                          std::unique_ptr<wal_group_commit> groups;
                          wal_group_commit_config cfg;
                          cfg.outstanding_groups = Capacity;
                          cfg.target_members = fixed
                                                 ? static_cast<std::uint32_t>(
                                                     window)
                                                 : Target;
                          cfg.target_bytes = byte_count{TargetBytes};
                          cfg.maximum_wait = runtime::monotonic_duration{
                            fixed ? 3'600'000'000'000ULL : Delay};
                          cohort_timer batching{timer, !timing_only};
                          std::array<request_sample, count> requests{};
                          std::array<std::optional<local_wal_head>, count>
                            heads;
                          // Engaged slots own unconsumed futures. Clear each
                          // slot before awaiting so failure cleanup joins once.
                          std::array<std::optional<seastar::future<>>, count>
                            observing;
                          std::array<std::optional<wal_commit_result>, count>
                            retained;
                          std::array<std::optional<wal_submission>, window>
                            direct;
                          std::array<std::optional<wal_commit_ticket>, window>
                            aggregate_tickets;
                          std::array<bool, window> written_joined{};
                          std::array<seastar::abort_source, count> callers;
                          bool measuring = false, stop_foreground = false;
                          std::uint64_t foreground_turns = 0,
                                        peak_admission
                                        = budget.snapshot().bytes;
                          std::uint64_t elapsed = 0, reactor_cpu = 0,
                                        allocations = 0, tasks = 0,
                                        metadata_operations = 0;
                          wal_bench_support::reactor_io reactor;
                          codec::testing::allocation_observation memory;
                          bool observe_allocations = false;
#if !defined(KWAQUE_WAL_TIMING_ONLY)
                          observe_allocations
                            = std::getenv("KWAQUE_WAL_OBSERVE_ALLOCATIONS")
                              != nullptr;
#endif
                          require(
                            !observe_allocations
                              || Profile != arrival_profile::rotation,
                            "rotation needs the native count/ceiling "
                            "qualification profile");
                          auto foreground_work = [&] -> seastar::future<> {
                              while (!stop_foreground) {
                                  co_await seastar::yield();
                                  if (!stop_foreground) ++foreground_turns;
                              }
                          };
                          auto foreground = foreground_probe
                                              ? foreground_work()
                                              : seastar::make_ready_future<>();
                          [[maybe_unused]] auto observe_result =
                            [&](
                              std::size_t i,
                              seastar::future<wal_commit_result> pending)
                            -> seastar::future<> {
                              auto result = co_await std::move(pending);
                              requests[i].terminal = measurement_time();
                              take(result.failure().outcome());
                              require(
                                result.receipt().has_value(),
                                "benchmark completed without a WAL receipt");
                              requests[i].covering_end = result.receipt()
                                                           ->boundary()
                                                           .cursor()
                                                           .position()
                                                           .value();
                              if constexpr (
                                Profile == arrival_profile::retained)
                                  retained[i].emplace(std::move(result));
                          };
                          [[maybe_unused]] auto observe_deadline =
                            [&](
                              std::size_t i,
                              seastar::future<
                                runtime::result<wal_commit_result>> interest,
                              seastar::future<wal_commit_result> audit)
                            -> seastar::future<> {
                              auto result = co_await std::move(interest);
                              requests[i].terminal = measurement_time();
                              if (!result) {
                                  require(
                                    result.error().code() == errc::timed_out,
                                    "unexpected benchmark observer error");
                                  requests[i].timeout = true;
                              }
                              auto durable = co_await std::move(audit);
                              take(durable.failure().outcome());
                              require(
                                durable.receipt().has_value(),
                                "detached benchmark work did not drain");
                              requests[i].covering_end = durable.receipt()
                                                           ->boundary()
                                                           .cursor()
                                                           .position()
                                                           .value();
                          };
                          runtime::first_failure execution;
                          try {
                              if constexpr (Coordinated) {
                                  groups = take(
                                    wal_group_commit::make(
                                      writer, budget, cfg));
                                  if constexpr (!fixed)
                                      take(groups->template start<clock>(
                                        batching));
                              }
                              if (preallocate && !zero_written)
                                  co_await files.prepare_extent(setup_extent);
                              if (zero_written && !timing_only)
                                  files.sample.write_times.resize(4096);
                              co_await files.register_io_class(budget);
                              const auto before_allocations
                                = seastar::memory::stats().mallocs();
                              const auto before_tasks = seastar::engine()
                                                          .get_sched_stats()
                                                          .tasks_processed;
                              const auto before_reactor
                                = wal_bench_support::reactor_io::now();
                              const auto before_metadata
                                = files.statistics().accepted;
                              peak_admission = budget.snapshot().bytes;
                              foreground_turns = 0;
                              files.sample.measuring = true;
                              files.sample.measure_service_time = !timing_only;
#if !defined(KWAQUE_WAL_TIMING_ONLY)
                              if (observe_allocations)
                                  codec::testing::
                                    begin_allocation_observation();
#endif
                              measuring = true;
                              const auto cpu_start
                                = seastar::thread_cputime_clock::now();
                              const auto epoch = measurement_time();
                              const auto arrival_start
                                = std::chrono::steady_clock::now();
                              perf_tests::start_measuring_time();
                              std::uint32_t file_index = 0;
                              for (std::size_t i = 0; i != count; ++i) {
                                  constexpr std::uint64_t spacing
                                    = Profile == arrival_profile::isolated
                                        ? 2'000'000
                                      : Profile == arrival_profile::paced
                                          || Profile
                                               == arrival_profile::retained
                                        ? 50'000
                                        : 0;
                                  if (!aggregate)
                                      requests[i].planned = epoch + i * spacing;
                                  if constexpr (spacing != 0) {
                                      const auto arrival
                                        = arrival_start
                                          + std::chrono::nanoseconds{
                                            static_cast<std::int64_t>(
                                              i * spacing)};
                                      const auto now
                                        = std::chrono::steady_clock::now();
                                      if (arrival > now)
                                          co_await seastar::sleep<
                                            std::chrono::steady_clock>(
                                            arrival - now);
                                  }
                                  if (!aggregate)
                                      requests[i].started = measurement_time();
                                  requests[i].file = file_index;
                                  heads[i] = *writer.prepared_head();
                                  if constexpr (Coordinated) {
                                      auto accepted
                                        = co_await groups
                                            ->template submit<clock>(
                                              writer,
                                              std::move(*offers[i]),
                                              work);
                                      if (!aggregate)
                                          requests[i].admitted
                                            = measurement_time();
                                      if (!accepted) {
                                          require(
                                            !fixed
                                              && accepted.error().code()
                                                   == errc::queue_full,
                                            "unexpected benchmark admission "
                                            "failure");
                                          requests[i].terminal
                                            = requests[i].admitted;
                                          continue;
                                      }
                                      requests[i].accepted = true;
                                      requests[i].end = accepted->boundary()
                                                          .cursor()
                                                          .position()
                                                          .value();
                                      require(
                                        accepted->encoded_bytes()
                                            == encoded_size
                                          && requests[i].end
                                               >= encoded_size.value(),
                                        "coordinator changed the prepared "
                                        "group extent");
                                      requests[i].begin
                                        = requests[i].end
                                          - encoded_size.value();
                                      if (aggregate) {
                                          aggregate_tickets[i % window].emplace(
                                            std::move(*accepted));
                                      } else if constexpr (
                                        Profile == arrival_profile::timeout) {
                                          const auto deadline
                                            = clock::now()
                                                .checked_add(
                                                  runtime::monotonic_duration{
                                                    10'000})
                                                .value();
                                          observing[i].emplace(observe_deadline(
                                            i,
                                            accepted->template observe<clock>(
                                              timer, callers[i], deadline),
                                            take(accepted->observe())));
                                      } else
                                          observing[i].emplace(observe_result(
                                            i, take(accepted->observe())));
                                  } else {
                                      auto accepted = take(
                                        co_await writer.submit(
                                          std::move(*offers[i]), work));
                                      require(
                                        accepted.extent.size() == encoded_size,
                                        "writer changed the prepared group "
                                        "extent");
                                      if (!aggregate)
                                          requests[i].admitted
                                            = measurement_time();
                                      requests[i].accepted = true;
                                      requests[i].begin
                                        = accepted.extent.begin().value();
                                      requests[i].end
                                        = accepted.extent.end().value();
                                      direct[i % window].emplace(
                                        std::move(accepted));
                                      written_joined[i % window] = false;
                                  }
                                  offers[i].reset();
                                  peak_admission = std::max(
                                    peak_admission, budget.snapshot().bytes);
                                  if constexpr (fixed) {
                                      if (i % window == window - 1) {
                                          if constexpr (Coordinated) {
                                              groups->force();
                                              auto capture = groups->capture(
                                                clock::now());
                                              require(
                                                capture.has_value(),
                                                "fixed benchmark capture "
                                                "missing");
                                              take(groups->flush(
                                                writer, *capture));
                                              if (aggregate) {
                                                  // One joined cohort observer,
                                                  // no per-request timing
                                                  // coroutine.
                                                  auto complete = co_await take(
                                                    aggregate_tickets.back()
                                                      ->observe());
                                                  take(complete.failure()
                                                         .outcome());
                                                  require(
                                                    complete.receipt()
                                                      && complete.receipt()
                                                             ->boundary()
                                                           == capture
                                                                ->boundary(),
                                                    "aggregate cohort lacks "
                                                    "its exact receipt");
                                                  finish_aggregate(
                                                    aggregate_tickets,
                                                    std::span{requests}.subspan(
                                                      i + 1 - window, window),
                                                    capture->boundary());
                                              } else
                                                  for (std::size_t j = i + 1
                                                                       - window;
                                                       j <= i;
                                                       ++j) {
                                                      auto pending = std::move(
                                                        *observing[j]);
                                                      observing[j].reset();
                                                      co_await std::move(
                                                        pending);
                                                  }
                                          } else {
                                              for (std::size_t j = 0;
                                                   j != window;
                                                   ++j) {
                                                  written_joined[j] = true;
                                                  auto written
                                                    = co_await std::move(
                                                      direct[j]->written);
                                                  take(
                                                    written.failure.outcome());
                                              }
                                              auto barrier
                                                = co_await writer.barrier(
                                                  direct.back()->boundary);
                                              take(barrier.failure.outcome());
                                              require(
                                                barrier.receipt.has_value(),
                                                "direct benchmark barrier "
                                                "failed");
                                              const auto terminal
                                                = aggregate
                                                    ? 0
                                                    : measurement_time();
                                              for (std::size_t j = i + 1
                                                                   - window;
                                                   j <= i;
                                                   ++j) {
                                                  requests[j].terminal
                                                    = terminal;
                                                  requests[j].covering_end
                                                    = barrier.receipt
                                                        ->boundary()
                                                        .cursor()
                                                        .position()
                                                        .value();
                                              }
                                              for (auto& item : direct)
                                                  item.reset();
                                          }
                                          if constexpr (
                                            Profile
                                            == arrival_profile::rotation) {
                                              if (i + 1 != count) {
                                                  if constexpr (Coordinated)
                                                      take(
                                                        co_await groups->rotate(
                                                          writer,
                                                          encoded_size,
                                                          work));
                                                  else
                                                      take(
                                                        co_await writer.rotate(
                                                          take(
                                                            writer.capture()),
                                                          encoded_size,
                                                          work));
                                                  ++file_index;
                                              }
                                          }
                                      }
                                  } else if constexpr (
                                    Profile == arrival_profile::isolated) {
                                      auto pending = std::move(*observing[i]);
                                      observing[i].reset();
                                      co_await std::move(pending);
                                  }
                              }
                              if constexpr (Coordinated && !fixed)
                                  groups->force();
                              for (auto& pending : observing)
                                  if (pending) {
                                      auto joined = std::move(*pending);
                                      pending.reset();
                                      co_await std::move(joined);
                                  }
                              perf_tests::stop_measuring_time();
                              elapsed = measurement_time() - epoch;
                              reactor_cpu = static_cast<std::uint64_t>(
                                (seastar::thread_cputime_clock::now()
                                 - cpu_start)
                                  .count());
                              measuring = false;
                              files.sample.measuring = false;
                              stop_foreground = true;
#if !defined(KWAQUE_WAL_TIMING_ONLY)
                              if (observe_allocations)
                                  memory = codec::testing::
                                    end_allocation_observation();
#endif
                              allocations = seastar::memory::stats().mallocs()
                                            - before_allocations;
                              tasks = seastar::engine()
                                        .get_sched_stats()
                                        .tasks_processed
                                      - before_tasks;
                              reactor = wal_bench_support::reactor_io::now()
                                          .since(before_reactor);
                              metadata_operations = files.statistics().accepted
                                                    - before_metadata;
                          } catch (...) {
                              execution.observe(std::current_exception());
                          }
                          if (measuring) {
                              perf_tests::stop_measuring_time();
                              files.sample.measuring = false;
#if !defined(KWAQUE_WAL_TIMING_ONLY)
                              if (observe_allocations)
                                  memory = codec::testing::
                                    end_allocation_observation();
#endif
                          }
                          stop_foreground = true;
                          co_await std::move(foreground);
                          if (groups) {
                              try {
                                  execution.observe(co_await groups->close());
                              } catch (...) {
                                  execution.observe(std::current_exception());
                              }
                          }
                          for (auto& pending : observing)
                              if (pending) {
                                  auto joined = std::move(*pending);
                                  pending.reset();
                                  try {
                                      co_await std::move(joined);
                                  } catch (...) {
                                      execution.observe(
                                        std::current_exception());
                                  }
                              }
                          for (std::size_t j = 0; j != window; ++j)
                              if (direct[j]) {
                                  auto& item = direct[j];
                                  if (!written_joined[j]) {
                                      try {
                                          auto written = co_await std::move(
                                            item->written);
                                          execution.observe(
                                            written.failure.outcome());
                                      } catch (...) {
                                          execution.observe(
                                            std::current_exception());
                                      }
                                  }
                                  item.reset();
                              }
                          for (auto& result : retained)
                              result.reset();
                          for (auto& ticket : aggregate_tickets)
                              ticket.reset();
                          groups.reset();
                          take(execution.outcome());
                          require(
                            seastar::get_current_cpuset() == affinity,
                            "benchmark CPU affinity changed during execution");
                          const auto stats = writer.statistics();
                          if (preallocate && !zero_written) {
                              std::uint64_t final_extent = 8192;
                              for (const auto& request : requests)
                                  if (request.accepted)
                                      final_extent = std::max(
                                        final_extent, request.end);
                              co_await files.finish_extent(final_extent);
                          }
                          take(co_await writer.close());
                          const auto accepted_count = static_cast<std::size_t>(
                            std::count_if(
                              requests.begin(), requests.end(), [](auto r) {
                                  return r.accepted;
                              }));
                          if constexpr (fixed)
                              require(
                                accepted_count == count
                                  && (zero_written
                                        ? stats.flush_calls <= count / window
                                        : stats.flush_calls == count / window),
                                "fixed pair changed work or barrier count");
                          // Only an ordinary write needs a flush: all-
                          // synchronized work flushes never.
                          require(
                            !zero_written
                              || (stats.synchronized_writes <= stats.write_calls
                                  && (stats.synchronized_writes
                                        != stats.write_calls
                                      || stats.flush_calls == 0)),
                            "zero-written flush rule broken");
                          // A zero-written run flushes only for an ordinary
                          // write, over blocks written before; with none, its
                          // cohorts were durable when their synchronized
                          // writes completed. A fallocated setup extent takes
                          // first writes, and the default profile grows the
                          // file.
                          const auto barrier
                            = zero_written
                                ? stats.flush_calls != 0
                                    ? wal_bench_support::barrier_kind::overwrite
                                    : wal_bench_support::barrier_kind::
                                        synchronized
                              : preallocate
                                ? wal_bench_support::barrier_kind::first_write
                                : wal_bench_support::barrier_kind::extending;
                          require(
                            wal_bench_support::barrier_evident(
                              barrier, reactor, stats.synchronized_writes),
                            "claimed barrier reached no device");
                          require(
                            !files.sample.write_times_overflowed,
                            "write measurement exceeded its bound");
                          require(
                            stats.accepted_groups == accepted_count,
                            "offered work accounting lost an accepted group");
                          if (!timing_only)
                              require(
                                files.sample.bytes
                                    == accepted_count * encoded_size.value()
                                  && files.sample.flushes == stats.flush_calls
                                  && files.sample.active == 0,
                                "native work was not fully joined");
                          if (observe_allocations)
                              require(
                                memory.complete
                                  && memory.largest_allocation
                                       <= maximum_contiguous_allocation_bytes,
                                "allocation observation incomplete or exceeded "
                                "contiguous ceiling");
                          codec::xxh3_128_hasher expected_hash, actual_hash;
                          std::optional<std::ofstream> fixture, layout;
                          if (
                            const char* destination = std::getenv(
                              "KWAQUE_WAL_COHORT_FIXTURE")) {
                              require(
                                fixed && Profile != arrival_profile::rotation,
                                "fixture export requires a fixed single-file "
                                "case");
                              fixture.emplace(
                                destination,
                                std::ios::binary | std::ios::trunc);
                              layout.emplace(
                                std::string{destination} + ".groups",
                                std::ios::trunc);
                              require(
                                bool(*fixture) && bool(*layout),
                                "fixture export failed");
                          }
                          for (std::size_t i = 0; i != count; ++i) {
                              if (!requests[i].accepted) continue;
                              const auto path = take(
                                take(local_paths::make(root))
                                  .wal(0, heads[i]->incarnation));
                              auto file = take(co_await files.open(path, {}));
                              runtime::first_failure checked;
                              try {
                                  // Each file's header ends at 8 KiB, and
                                  // each member is its own group, so it
                                  // ends its write. Where its file's
                                  // certified prefix ended when the group's
                                  // encoding began depends on which barriers
                                  // had completed: it is read back and held
                                  // to its rule (a boundary between the data
                                  // start and the PREPARE), and every other
                                  // byte is compared exactly.
                                  auto stamp = take(
                                    co_await file.read(
                                      runtime::file_position{
                                        requests[i].begin + 32 + 152},
                                      byte_count{8}));
                                  require(
                                    stamp.data().size() == byte_count{8},
                                    "benchmark readback was short");
                                  std::uint64_t stored = 0, shift = 0;
                                  for (auto fragment : stamp.data())
                                      for (std::size_t at = 0;
                                           at < fragment.size();
                                           ++at, shift += 8) {
                                          const auto octet
                                            = static_cast<unsigned char>(
                                              fragment.data()[at]);
                                          stored |= std::uint64_t{octet}
                                                    << shift;
                                      }
                                  require(
                                    8192 <= stored
                                      && stored <= requests[i].begin
                                      && stored % 8192 == 0,
                                    "a PREPARE's certified end is off its "
                                    "boundary or past its PREPARE");
                                  const runtime::file_position certified{
                                    stored};
                                  auto alias
                                    = co_await verification_child.batch.share(
                                      {byte_count{32_MiB},
                                       byte_count{1_MiB},
                                       charge},
                                      work);
                                  auto bytes = co_await encode_wal_prepare(
                                    std::move(alias).value(),
                                    {wal_write_context::make(
                                       heads[i]->incarnation,
                                       alignment(8192),
                                       runtime::file_position{
                                         requests[i].begin})
                                       .value(),
                                     runtime::file_position{8192},
                                     expected.target,
                                     expected.target_data_start,
                                     expected.routing_epoch,
                                     expected.batch,
                                     expected.profile,
                                     expected.target_profile},
                                    {true,
                                     verification_child.append_time,
                                     expected.target_data_start,
                                     certified},
                                    work,
                                    byte_count{32_MiB},
                                    charge);
                                  auto encoded = std::move(bytes).value();
                                  for (auto fragment : encoded) {
                                      expected_hash.update(
                                        fragment.data(), fragment.size());
                                      if (fixture)
                                          fixture->write(
                                            fragment.data(),
                                            static_cast<std::streamsize>(
                                              fragment.size()));
                                  }
                                  if (layout) {
                                      *layout << encoded.size().value() << ' '
                                              << requests[i].covering_end << ' '
                                              << encoded.fragment_count();
                                      for (auto fragment : encoded)
                                          *layout << ' ' << fragment.size();
                                      *layout << '\n';
                                  }
                                  std::uint64_t offset = 0;
                                  while (offset != encoded.size().value()) {
                                      const auto length = byte_count{
                                        std::min<std::uint64_t>(
                                          64_KiB,
                                          encoded.size().value() - offset)};
                                      auto read = take(
                                        co_await file.read(
                                          runtime::file_position{
                                            requests[i].begin + offset},
                                          length));
                                      require(
                                        read.data().size() == length,
                                        "benchmark readback was short");
                                      for (auto fragment : read.data())
                                          actual_hash.update(
                                            fragment.data(), fragment.size());
                                      require(
                                        co_await codec::bench::buffers_equal(
                                          read.data(),
                                          encoded
                                            .share(byte_count{offset}, length)
                                            .value(),
                                          work),
                                        "benchmark changed exact PREPARE "
                                        "bytes");
                                      offset += length.value();
                                  }
                              } catch (...) {
                                  checked.observe(std::current_exception());
                              }
                              checked.observe(co_await file.close());
                              take(checked.outcome());
                          }
                          if (fixture) {
                              fixture->close();
                              layout->close();
                              require(
                                bool(*fixture) && bool(*layout),
                                "fixture export did not finish");
                          }
                          const auto digest = hex_digest(
                            std::move(expected_hash).final());
                          require(
                            digest
                              == hex_digest(std::move(actual_hash).final()),
                            "benchmark byte digest mismatch");
                          std::printf(
                            "wal_cohort_v1 "
                            "{\"owner\":\"%s\",\"case\":\"%s\",\"observation\":"
                            "\"%s\",\"size\":%zu,"
                            "\"fragmented\":%s,\"delay_ns\":%" PRIu64
                            ",\"timing_only\":%s,\"preallocated\":%s,"
                            "\"zero_written\":%s,"
                            "\"foreground_probe\":%s,\"offered\":%zu,"
                            "\"accepted\":%zu,\"elapsed_ns\":%" PRIu64
                            ",\"encoded_bytes\":%" PRIu64
                            ",\"child_bytes\":%" PRIu64
                            ",\"child_fragments\":%zu,\"digest\":\"%s\","
                            "\"flushes\":%" PRIu64 ",\"native_calls\":%" PRIu64
                            ",\"allocations\":%" PRIu64 ",\"tasks\":%" PRIu64
                            ",\"sampled_retained_admission\":%" PRIu64
                            ",\"batch_wait_ns\":%" PRIu64
                            ",\"write_service_ns\":%" PRIu64
                            ",\"flush_service_ns\":%" PRIu64
                            ",\"foreground_turns\":%" PRIu64
                            ",\"metadata_operations\":%" PRIu64
                            ",\"memory_observed\":%s,\"memory_peak\":%" PRIu64
                            ",\"critical_peak\":%" PRIu64 ",\"requests\":[",
                            Coordinated ? "coordinator" : "writer",
                            profile_name(Profile),
                            aggregate ? "aggregate" : "requests",
                            Size,
                            Fragmented ? "true" : "false",
                            Delay,
                            timing_only ? "true" : "false",
                            preallocate ? "true" : "false",
                            zero_written ? "true" : "false",
                            foreground_probe ? "true" : "false",
                            count,
                            accepted_count,
                            elapsed,
                            accepted_count * encoded_size.value(),
                            child_bytes,
                            child_fragments,
                            digest.data(),
                            stats.flush_calls,
                            files.sample.calls,
                            allocations,
                            tasks,
                            peak_admission,
                            batching.wait_ns,
                            files.sample.write_service_ns,
                            files.sample.flush_service_ns,
                            foreground_turns,
                            metadata_operations,
                            observe_allocations ? "true" : "false",
                            memory.peak_upper_bound,
                            memory.critical_peak_upper_bound);
                          for (std::size_t i = 0; i != count; ++i) {
                              const auto& r = requests[i];
                              if (aggregate) {
                                  std::printf(
                                    "%s{\"accepted\":%s,\"timeout\":false,"
                                    "\"arrival_lateness_ns\":null,\"admission_"
                                    "ns\":null,"
                                    "\"latency_ns\":null,\"terminal\":null,"
                                    "\"file\":%u,\"end\":%" PRIu64
                                    ",\"covering_end\":%" PRIu64 "}",
                                    i ? "," : "",
                                    r.accepted ? "true" : "false",
                                    r.file,
                                    r.end,
                                    r.covering_end);
                                  continue;
                              }
                              std::printf(
                                "%s{\"accepted\":%s,\"timeout\":%s,\"arrival_"
                                "lateness_"
                                "ns\":%" PRIu64 ",\"admission_ns\":%" PRIu64
                                ",\"latency_ns\":%" PRIu64
                                ",\"terminal\":%" PRIu64
                                ",\"file\":%u,\"end\":%" PRIu64
                                ",\"covering_end\":%" PRIu64 "}",
                                i ? "," : "",
                                r.accepted ? "true" : "false",
                                r.timeout ? "true" : "false",
                                r.started > r.planned ? r.started - r.planned
                                                      : 0,
                                r.admitted - r.started,
                                r.terminal > r.planned ? r.terminal - r.planned
                                                       : 0,
                                r.terminal,
                                r.file,
                                r.end,
                                r.covering_end);
                          }
                          std::printf(
                            "],\"setup_extent\":%" PRIu64 ",\"device\":%" PRIu64
                            ",\"comparison_id\":\"%s\",\"target_members\":%u,"
                            "\"target_bytes\":%" PRIu64
                            ",\"group_capacity\":%u,\"native_depth\":%" PRIu64
                            ",\"logical_writes\":%" PRIu64 ",\"flush_times\":[",
                            preallocate || zero_written ? setup_extent : 0,
                            static_cast<std::uint64_t>(status.device_id),
                            comparison,
                            cfg.target_members,
                            cfg.target_bytes.value(),
                            cfg.outstanding_groups,
                            files.sample.depth,
                            stats.write_calls);
                          if (!timing_only)
                              for (std::size_t i = 0; i != files.sample.flushes;
                                   ++i)
                                  std::printf(
                                    "%s[%" PRIu64 ",%" PRIu64 "]",
                                    i ? "," : "",
                                    files.sample.flush_times[i].begin,
                                    files.sample.flush_times[i].end);
                          std::printf("]");
                          if (zero_written && !timing_only) {
                              std::printf(
                                ",\"zero_written_extent\":%" PRIu64
                                ",\"write_times\":[",
                                zero_window);
                              for (std::size_t i = 0;
                                   i != files.sample.writes_recorded;
                                   ++i) {
                                  const auto& w = files.sample.write_times[i];
                                  std::printf(
                                    "%s[%" PRIu64 ",%" PRIu64 ",%" PRIu64
                                    ",%" PRIu64 ",%s]",
                                    i ? "," : "",
                                    w.position,
                                    w.length,
                                    w.begin,
                                    w.end,
                                    w.synchronized ? "true" : "false");
                              }
                              std::printf("]");
                          }
                          std::printf(",\"affinity_cpus\":[");
                          bool first_cpu = true;
                          for (auto cpu : affinity) {
                              std::printf("%s%u", first_cpu ? "" : ",", cpu);
                              first_cpu = false;
                          }
                          std::printf(
                            "],\"reactor_cpu_ns\":%" PRIu64
                            ",\"reactor_flushes\":%" PRIu64
                            ",\"reactor_writes\":%" PRIu64
                            ",\"reactor_write_bytes\":%" PRIu64
                            ",\"synchronized_writes\":%" PRIu64
                            ",\"barrier\":\"%s\"",
                            reactor_cpu,
                            reactor.flushes,
                            reactor.writes,
                            reactor.write_bytes,
                            stats.synchronized_writes,
                            wal_bench_support::barrier_name(barrier));
                          if constexpr (timing_only) {
                              std::puts(
                                ",\"write_busy_ns\":null,\"write_max_service_"
                                "ns\":null}");
                          } else {
                              std::printf(
                                ",\"write_busy_ns\":%" PRIu64
                                ",\"write_max_service_ns\":%" PRIu64 "}\n",
                                files.sample.write_busy_ns,
                                files.sample.write_max_service_ns);
                          }
                      });
                }));
        } catch (...) {
            failed.observe(std::current_exception());
        }
        try {
            take(co_await timer.stop());
        } catch (...) {
            failed.observe(std::current_exception());
        }
        co_await manager.stop();
        co_await registry.stop();
        take(failed.outcome());
        co_return count;
    }

    // Steps the rate at which one-request groups are offered to the
    // coordinator at its defaults until what it reports durable falls short
    // of what was planned. A step holds one rate for a period: requests are
    // offered at their planned instants and never wait for a result, and one
    // behind its plan is offered at once. A step fails when more than a tenth
    // of its planned requests are not reported durable by the end of its
    // period and one further period, or when none is. A refused request is
    // counted and is not achieved. A pass raises the rate by the increment,
    // doubled for each pass before it, and the first failing step ends the
    // search. The runner's time covers the whole search and is no result;
    // every rate is from this case's own clock.
    seastar::future<std::size_t> saturate() {
        const auto plan = saturation_plan::from_environment();
        // The search grows one WAL file through ordinary writes, joins every
        // result and observes nothing at the file.
        for (const char* profile :
             {"KWAQUE_WAL_AGGREGATE_TIMING",
              "KWAQUE_WAL_COHORT_FIXTURE",
              "KWAQUE_WAL_OBSERVE_ALLOCATIONS",
              "KWAQUE_WAL_PREALLOCATE",
              "KWAQUE_WAL_ZERO_WRITTEN"})
            require(
              std::getenv(profile) == nullptr,
              "saturation runs the default profile only");
        const auto configuration = resource::resource_config::from_total_memory(
                                     byte_count{
                                       seastar::memory::stats().total_memory()})
                                     .value();
        resource::resource_registry registry;
        co_await registry.start(configuration);
        resource::resource_manager manager{registry.handles()};
        runtime::production::timer timer;
        runtime::first_failure failed;
        std::uint64_t offered_total = 0;
        try {
            co_await manager.start();
            co_await seastar::tmp_dir::do_with(
              runtime::testing::test_directory_template(),
              seastar::coroutine::lambda(
                [&](seastar::tmp_dir& directory) -> seastar::future<> {
                    // The reactor's own counts stand for the device's work.
                    wal_bench_support::file_system files{false};
                    const auto root = take(
                      runtime::file_path::make(
                        (directory.get_path() / "store").string()));
                    take(co_await files.create_directories(root));
                    const auto status = co_await seastar::file_stat(
                      root.value(), seastar::follow_symlink::no);
                    const auto spec = store_contract::specification(
                      root, {status.device_id, status.inode_number});
                    const std::array specs{spec};
                    store_contract::ownership_input owner{specs};
                    workload_budget budget{
                      manager.acquire_workload(
                        resource::workload_class::metadata),
                      {.tasks = 512,
                       .bytes = byte_count{96_MiB},
                       .handles = 32},
                      charge};
                    auto writer_config = wal_writer_contract::configuration();
                    writer_config.capacity_bytes = byte_count{128_MiB};
                    writer_config.children.working_bytes = byte_count{16_MiB};
                    co_await wal_append_contract::with_writer(
                      files,
                      owner,
                      spec,
                      budget,
                      commit_driver{},
                      writer_config,
                      [&](auto& writer, auto& work) -> seastar::future<> {
                          auto child = co_await wal_bench_support::child(
                            0, work);
                          auto backing = take(
                            budget.try_reserve_buffer(child.bytes()));
                          std::optional<admitted_wal_batch> seed{take(
                            admitted_wal_batch::make(
                              std::move(child),
                              std::move(backing),
                              wal_bench_support::child_time,
                              charge))};
                          const auto expected
                            = wal_writer_contract::child_context(
                              spec.owner.cluster());
                          const auto head = *writer.prepared_head();
                          const wal_prepare_expectation initial{
                            wal_write_context::make(
                              head.incarnation,
                              alignment(8192),
                              runtime::file_position{8192})
                              .value(),
                            runtime::file_position{8192},
                            expected.target,
                            expected.target_data_start,
                            expected.routing_epoch,
                            expected.batch,
                            expected.profile,
                            expected.target_profile};
                          const auto encoded_size
                            = preflight_wal_prepare(
                                seed->batch(),
                                initial,
                                envelope_placement::ends_span,
                                work.policy(),
                                {runtime::maximum_file_io_bytes,
                                 runtime::maximum_file_io_bytes})
                                .value()
                                .encoded_bytes();
                          // The groups the file holds past its header. A step
                          // that could outgrow it is not started, so the
                          // writer never refuses one for room.
                          const std::uint64_t room
                            = (writer_config.capacity_bytes.value() - 8192)
                              / encoded_size.value();
                          // Offers are made outside a step, this many ahead.
                          // A refusal before the writer is entered leaves its
                          // offer whole for the next arrival, so only an
                          // acceptance uses one up; a step that accepts more
                          // than were ready makes the next in line.
                          constexpr std::size_t ahead = 128;
                          std::array<std::optional<wal_group>, ahead> offers{};
                          std::array<std::optional<workload_reservation>, ahead>
                            preparation{};
                          std::size_t ready = 0;
                          auto prepare =
                            [&](std::size_t slot) -> seastar::future<> {
                              auto pair = take(
                                co_await prepare_wal_children(
                                  std::move(*seed),
                                  expected,
                                  budget,
                                  writer_config.children,
                                  work));
                              seed.reset();
                              seed.emplace(std::move(pair.segment));
                              preparation[slot].emplace(
                                std::move(pair.preparation));
                              offers[slot].emplace(
                                take(wal_group::make(budget, 1)));
                              take(
                                offers[slot]->append(
                                  std::move(pair.wal),
                                  expected,
                                  expected.target_data_start));
                          };
                          std::unique_ptr<wal_group_commit> groups;
                          // The coordinator's own defaults, which the
                          // default_paced case spells out.
                          const wal_group_commit_config cfg;
                          cohort_timer batching{timer, false};
                          auto submit = [&](wal_group& offer) {
                              return groups->template submit<clock>(
                                writer, std::move(offer), work);
                          };
                          // One step's counts. A result counts as completed
                          // only when it is in before the step's deadline.
                          struct step_counts final {
                              std::uint64_t accepted{0}, refused{0},
                                completed{0}, settled{0}, deadline{0};
                          };
                          step_counts step;
                          seastar::condition_variable settled;
                          // Ends a wait for results at the step's deadline.
                          seastar::timer<> expiry{
                            [&settled] { settled.signal(); }};
                          // Results not yet joined, oldest first. The
                          // coordinator bounds how many are outstanding.
                          std::deque<seastar::future<>> joining;
                          runtime::first_failure execution;
                          // A failure is kept for the case; nothing escapes.
                          // What its request's preparation reserved stays
                          // held until the result is in.
                          auto observe =
                            [&](
                              std::uint64_t end,
                              seastar::future<wal_commit_result> pending,
                              workload_reservation) -> seastar::future<> {
                              try {
                                  auto result = co_await std::move(pending);
                                  const auto now = measurement_time();
                                  take(result.failure().outcome());
                                  require(
                                    result.receipt().has_value()
                                      && result.receipt()
                                             ->boundary()
                                             .cursor()
                                             .position()
                                             .value()
                                           >= end,
                                    "saturation result lacks a receipt "
                                    "covering its request");
                                  if (now < step.deadline) ++step.completed;
                              } catch (...) {
                                  execution.observe(std::current_exception());
                              }
                              ++step.settled;
                              settled.signal();
                          };
                          bool measuring = false;
                          std::uint64_t accepted_total = 0, steps = 0;
                          std::optional<std::uint64_t> passing, failing;
                          try {
                              groups = take(
                                wal_group_commit::make(writer, budget, cfg));
                              take(groups->template start<clock>(batching));
                              co_await files.register_io_class(budget);
                              measuring = true;
                              perf_tests::start_measuring_time();
                              std::uint64_t rate = plan.first_rate, streak = 0;
                              while (steps != plan.maximum_steps) {
                                  const auto planned = plan.planned(rate);
                                  if (planned > room - accepted_total) break;
                                  for (; ready != ahead; ++ready)
                                      co_await prepare(ready);
                                  step = {};
                                  const auto period = planned * 1'000'000'000
                                                      / rate;
                                  const auto before
                                    = wal_bench_support::reactor_io::now();
                                  const auto start = measurement_time();
                                  step.deadline = start + 2 * period;
                                  for (std::uint64_t i = 0; i != planned; ++i) {
                                      const auto arrival = start
                                                           + i * 1'000'000'000
                                                               / rate;
                                      if (
                                        const auto now = measurement_time();
                                        arrival > now)
                                          co_await seastar::sleep<
                                            std::chrono::steady_clock>(
                                            std::chrono::nanoseconds{
                                              static_cast<std::int64_t>(
                                                arrival - now)});
                                      if (ready == 0) {
                                          co_await prepare(0);
                                          ready = 1;
                                      }
                                      auto& offer = *offers[ready - 1];
                                      auto accepted = co_await submit(offer);
                                      if (!accepted) {
                                          require(
                                            accepted.error().code()
                                              == errc::queue_full,
                                            "unexpected benchmark admission "
                                            "failure");
                                          ++step.refused;
                                          if (offer.size() == 0) --ready;
                                          continue;
                                      }
                                      --ready;
                                      ++step.accepted;
                                      require(
                                        accepted->encoded_bytes()
                                          == encoded_size,
                                        "coordinator changed the prepared "
                                        "group extent");
                                      joining.push_back(observe(
                                        accepted->boundary()
                                          .cursor()
                                          .position()
                                          .value(),
                                        take(accepted->observe()),
                                        std::move(*preparation[ready])));
                                      while (!joining.empty()
                                             && joining.front().available()) {
                                          joining.front().get();
                                          joining.pop_front();
                                      }
                                  }
                                  // The rate is held for the whole period.
                                  // What was accepted then has one further
                                  // period to be reported.
                                  for (auto now = measurement_time();
                                       now < start + period;
                                       now = measurement_time())
                                      co_await seastar::sleep<
                                        std::chrono::steady_clock>(
                                        std::chrono::nanoseconds{
                                          static_cast<std::int64_t>(
                                            start + period - now)});
                                  while (step.settled != step.accepted) {
                                      const auto now = measurement_time();
                                      if (now >= step.deadline) break;
                                      expiry.cancel();
                                      expiry.arm(
                                        std::chrono::nanoseconds{
                                          static_cast<std::int64_t>(
                                            step.deadline - now)});
                                      co_await settled.wait();
                                  }
                                  expiry.cancel();
                                  const auto elapsed = measurement_time()
                                                       - start;
                                  const auto io
                                    = wal_bench_support::reactor_io::now()
                                        .since(before);
                                  const auto completed = step.completed;
                                  // A result that comes later is joined and
                                  // not counted.
                                  if (step.settled != step.accepted)
                                      groups->force();
                                  while (!joining.empty()) {
                                      auto pending = std::move(joining.front());
                                      joining.pop_front();
                                      co_await std::move(pending);
                                  }
                                  take(execution.outcome());
                                  require(
                                    step.accepted + step.refused == planned
                                      && step.settled == step.accepted
                                      && completed <= step.accepted,
                                    "saturation step lost count of a request");
                                  // What the step calls durable was flushed
                                  // by this shard inside the step.
                                  require(
                                    completed == 0 || io.flushes != 0,
                                    "saturation step completed with no flush "
                                    "at the device");
                                  const bool pass
                                    = completed != 0
                                      && 10 * (planned - completed) <= planned;
                                  ++steps;
                                  offered_total += planned;
                                  accepted_total += step.accepted;
                                  std::printf(
                                    "wal_saturation_v1 {\"row\":\"step\","
                                    "\"step\":%" PRIu64
                                    ",\"offered_rate\":%" PRIu64
                                    ",\"achieved_rate\":%.3f"
                                    ",\"offered\":%" PRIu64
                                    ",\"accepted\":%" PRIu64
                                    ",\"refused\":%" PRIu64
                                    ",\"completed\":%" PRIu64
                                    ",\"elapsed_ns\":%" PRIu64 ",\"pass\":%s"
                                    ",\"reactor_flushes\":%" PRIu64
                                    ",\"reactor_writes\":%" PRIu64
                                    ",\"reactor_write_bytes\":%" PRIu64 "}\n",
                                    steps,
                                    rate,
                                    static_cast<double>(completed) * 1e9
                                      / static_cast<double>(elapsed),
                                    planned,
                                    step.accepted,
                                    step.refused,
                                    completed,
                                    elapsed,
                                    pass ? "true" : "false",
                                    io.flushes,
                                    io.writes,
                                    io.write_bytes);
                                  if (!pass) {
                                      failing = rate;
                                      break;
                                  }
                                  passing = rate;
                                  rate += plan.increment << streak;
                                  ++streak;
                              }
                              perf_tests::stop_measuring_time();
                              measuring = false;
                          } catch (...) {
                              execution.observe(std::current_exception());
                          }
                          if (measuring) perf_tests::stop_measuring_time();
                          if (groups) {
                              try {
                                  execution.observe(co_await groups->close());
                              } catch (...) {
                                  execution.observe(std::current_exception());
                              }
                          }
                          while (!joining.empty()) {
                              auto pending = std::move(joining.front());
                              joining.pop_front();
                              try {
                                  co_await std::move(pending);
                              } catch (...) {
                                  execution.observe(std::current_exception());
                              }
                          }
                          groups.reset();
                          take(execution.outcome());
                          require(
                            steps != 0,
                            "saturation settings leave no room for a first "
                            "step");
                          require(
                            writer.statistics().accepted_groups
                              == accepted_total,
                            "offered work accounting lost an accepted group");
                          // No failing step inside the bound claims no limit;
                          // the bound is the step count or the file's room.
                          std::printf(
                            "wal_saturation_v1 {\"row\":\"final\","
                            "\"outcome\":\"%s\",\"steps\":%" PRIu64,
                            failing ? "limit" : "not_reached",
                            steps);
                          if (failing && passing)
                              std::printf(
                                ",\"last_passing_rate\":%" PRIu64, *passing);
                          if (failing)
                              std::printf(
                                ",\"first_failing_rate\":%" PRIu64, *failing);
                          else
                              std::printf(
                                ",\"bound\":\"%s\"",
                                steps == plan.maximum_steps ? "steps" : "room");
                          std::printf(
                            ",\"first_rate\":%" PRIu64 ",\"increment\":%" PRIu64
                            ",\"step_requests\":%" PRIu64
                            ",\"step_ns\":%" PRIu64
                            ",\"maximum_steps\":%" PRIu64 "}\n",
                            plan.first_rate,
                            plan.increment,
                            plan.step_requests,
                            plan.step_milliseconds * 1'000'000,
                            plan.maximum_steps);
                      });
                }));
        } catch (...) {
            failed.observe(std::current_exception());
        }
        try {
            take(co_await timer.stop());
        } catch (...) {
            failed.observe(std::current_exception());
        }
        co_await manager.stop();
        co_await registry.stop();
        take(failed.outcome());
        co_return offered_total;
    }
};
} // namespace

#define COMMIT_FIXED(Name, Size, Fragmented)                                   \
    PERF_TEST_F(wal_commit_bench, writer_##Name) {                             \
        return (                                                               \
          measure<false, Size, Fragmented, 0, arrival_profile::fixed>());      \
    }                                                                          \
    PERF_TEST_F(wal_commit_bench, coordinator_##Name) {                        \
        return (measure<true, Size, Fragmented, 0, arrival_profile::fixed>()); \
    }
COMMIT_FIXED(tiny, 0, false)
COMMIT_FIXED(aligned, 128_KiB, false)
COMMIT_FIXED(fragmented, 128_KiB, true)
COMMIT_FIXED(m4, 4_MiB, false)
COMMIT_FIXED(maximum, 8_MiB, false)
#undef COMMIT_FIXED
#define COMMIT_ARRIVAL(Name, Profile)                                          \
    PERF_TEST_F(wal_commit_bench, zero_##Name) {                               \
        return (measure<true, 0, false, 0, arrival_profile::Profile>());       \
    }                                                                          \
    PERF_TEST_F(wal_commit_bench, delayed_##Name) {                            \
        return (                                                               \
          measure<true, 0, false, 1'000'000, arrival_profile::Profile>());     \
    }
COMMIT_ARRIVAL(burst, burst)
COMMIT_ARRIVAL(isolated, isolated)
COMMIT_ARRIVAL(paced, paced)
COMMIT_ARRIVAL(retained, retained)
COMMIT_ARRIVAL(timeout, timeout)
#undef COMMIT_ARRIVAL
PERF_TEST_F(wal_commit_bench, writer_rotation) {
    return (measure<false, 128_KiB, false, 0, arrival_profile::rotation>());
}
PERF_TEST_F(wal_commit_bench, coordinator_rotation) {
    return (measure<true, 128_KiB, false, 0, arrival_profile::rotation>());
}
PERF_TEST_F(wal_commit_bench, default_burst) {
    return (measure<
            true,
            0,
            false,
            1'000'000,
            arrival_profile::burst,
            32,
            4_MiB,
            2>());
}
PERF_TEST_F(wal_commit_bench, default_paced) {
    return (measure<
            true,
            0,
            false,
            1'000'000,
            arrival_profile::paced,
            32,
            4_MiB,
            2>());
}
PERF_TEST_F(wal_commit_bench, default_saturation) { return (saturate()); }
PERF_TEST_F(wal_commit_bench, byte_target_zero) {
    return (
      measure<true, 128_KiB, false, 0, arrival_profile::burst, 32, 256_KiB>());
}
PERF_TEST_F(wal_commit_bench, byte_target_delayed) {
    return (measure<
            true,
            128_KiB,
            false,
            1'000'000,
            arrival_profile::burst,
            32,
            256_KiB>());
}
} // namespace kwaque::storage::testing
