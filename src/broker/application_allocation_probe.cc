// A broker's start with one allocation failing in one of its steps, on either
// of its two shards, run by application_allocation_test.py over a store of two
// storage devices in --directory:
// - prepare: the store initialized, and served once;
// - before: every round of each step before the storage step, in this one
//   process: the steps it counts, the points each shard allocates at and the
//   rounds that failed and were told, one line a step;
// - round: one round of --step, from the storage step on: with --shard and
//   --at, the allocation `at` of that shard's part of the step fails, and the
//   line says whether it failed and whether the start or its stop told it;
//   without them, the step's points on each shard and the rounds to run;
// - serve: one start that serves, and its stop.
// The broker is the product's, its fatal action included: a failure the
// product answers with the process's end ends this one there, with its line.
// A check that does not hold prints `unexpected:` and the process exits 1.
#include "src/admin/admin_server_test_support.h"
#include "src/base/units.h"
#include "src/broker/application_internal.h"
#include "src/broker/application_test_support.h"
#include "src/broker/startup_policy.h"
#include "src/config/bootstrap_config.h"
#include "src/runtime/testing/allocation_failures.h"

#include <seastar/core/app-template.hh>
#include <seastar/core/condition-variable.hh>
#include <seastar/core/future.hh>
#include <seastar/core/metrics_api.hh>
#include <seastar/core/smp.hh>
#include <seastar/core/thread.hh>
#include <seastar/util/alloc_failure_injector.hh>
#include <seastar/util/defer.hh>

#include <boost/program_options.hpp>

#include <array>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <exception>
#include <filesystem>
#include <new>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <unistd.h>
#include <unwind.h>
#include <utility>
#include <vector>

namespace {
using namespace kwaque;
using broker::detail::application_state;
using access = broker::detail::application_test_access;

// The rounds of each step, split between the shards that allocate in it.
constexpr std::uint64_t rounds_a_step = 4;
constexpr unsigned shards = 2;

bool unexpected = false;
void expect(bool held, const std::string& what) {
    if (held) return;
    unexpected = true;
    std::printf("unexpected: %s\n", what.c_str());
    std::fflush(stdout);
}

config::bootstrap_config stored(
  const std::filesystem::path& root,
  const admin::detail::leased_endpoint& admin) {
    config::bootstrap_config config;
    config.data_directory = root / "data";
    config.admin_address = admin.address;
    config.admin_port = admin.port;
    config.developer_mode = true;
    config.diagnostic_memory_per_shard_bytes = 256_MiB;
    config.storage.devices = {
      {.path = config.data_directory, .role = config::device_role::all},
      {.path = root / "device", .role = config::device_role::data}};
    config.storage.wal_file_bytes = 16_MiB;
    config.metadata.journal_file_bytes = 5_MiB;
    config.metadata.journal_retained_files = 4;
    return config;
}

// Whether a condition variable's wait is making the allocation asked about. It
// may not throw, so no failure there is anyone's to handle; the reactor waits
// so for the requests it submits again, beside whatever the step does.
[[nodiscard]] bool waits_on_a_condition() noexcept {
    struct search final {
        std::uintptr_t wait{0};
        bool found{false};
    } looking;
    seastar::future<> (seastar::condition_variable::* const wait)() noexcept
      = &seastar::condition_variable::wait;
    // A member function's pointer begins with the address of its code.
    std::memcpy(&looking.wait, &wait, sizeof(looking.wait));
    _Unwind_Backtrace(
      [](_Unwind_Context* frame, void* argument) {
          auto& sought = *static_cast<search*>(argument);
          sought.found = _Unwind_GetRegionStart(frame) == sought.wait;
          return sought.found ? _URC_NORMAL_STOP : _URC_NO_REASON;
      },
      &looking);
    return looking.found;
}

// Where one shard's allocations in a step are counted, or one of them fails.
// Seastar makes what it hands its system-call thread, too, where an allocation
// that fails ends the process, in any build, and counts each one just before:
// such an allocation is let through and the next one fails.
class failing_step final {
public:
    failing_step()
      : injector_(seastar::memory::local_failure_injector()) {
        const auto& families = seastar::metrics::impl::get_value_map();
        const auto found = families.find("reactor_io_threaded_fallbacks");
        if (found == families.end())
            throw std::runtime_error("no reactor_io_threaded_fallbacks family");
        for (const auto& [labels, metric] : found->second)
            handed_.push_back(metric);
    }

    // Fails the allocation `at` points from here, or none.
    void open(std::optional<std::uint64_t> at) {
        begin_ = injector_.alloc_count();
        seen_.reset();
        // The one before it says how many calls had been handed over by then.
        if (at) injector_.fail_after(*at == 0 ? 0 : *at - 1);
        open_ = true;
    }
    void close() noexcept {
        if (!open_) return;
        injector_.cancel();
        open_ = false;
        points_ = injector_.alloc_count() - begin_;
    }
    void met() {
        const auto calls = handed();
        if (!seen_ || *seen_ != calls || waits_on_a_condition()) {
            seen_ = calls;
            injector_.fail_after(0);
            return;
        }
        failed_ = true;
        // Said before the failure is thrown, with nothing allocated, for a
        // round whose process the failure ends.
        static constexpr std::string_view said{"met\n"};
        static_cast<void>(::write(STDOUT_FILENO, said.data(), said.size()));
        throw std::bad_alloc{};
    }
    [[nodiscard]] std::uint64_t points() const noexcept { return points_; }
    [[nodiscard]] bool failed() const noexcept { return failed_; }

private:
    [[nodiscard]] std::uint64_t handed() const {
        std::uint64_t total = 0;
        for (const auto& metric : handed_)
            total += (*metric)().ui();
        return total;
    }

    seastar::memory::alloc_failure_injector& injector_;
    std::vector<seastar::metrics::impl::register_ref> handed_;
    std::uint64_t begin_{0}, points_{0};
    std::optional<std::uint64_t> seen_;
    bool open_{false}, failed_{false};
};

// Each shard's window for a round, made and let go of on that shard. The
// injector's callback is a shard's, and is held for the round by a thread of
// its own that waits there, so the round runs beside it.
struct shard_window final {
    std::optional<failing_step> step;
    std::optional<seastar::promise<>> over;
    std::optional<seastar::future<>> holding;
};
thread_local shard_window window;

void arm() {
    window.step.emplace();
    window.over.emplace();
    window.holding.emplace(seastar::async([] {
        seastar::memory::local_failure_injector().run_with_callback(
          [] { window.step->met(); }, [] { window.over->get_future().get(); });
    }));
}

struct counted final {
    std::uint64_t points{0};
    bool failed{false};
};
seastar::future<counted> disarm() {
    window.step->close();
    window.over->set_value();
    co_await std::move(*window.holding);
    const counted result{window.step->points(), window.step->failed()};
    window.holding.reset();
    window.over.reset();
    window.step.reset();
    co_return result;
}

// One start of `config` and its stop, with what a broker's start makes of the
// store checked after; what ended either.
template<typename Started, typename Mode>
std::exception_ptr
run(const config::bootstrap_config& config, Started started, Mode mode) {
    application_state app;
    access::configure(app, config);
    mode(app);
    app.construct_services(false);
    std::exception_ptr ended;
    try {
        started(app);
    } catch (...) {
        ended = std::current_exception();
    }
    try {
        app.shutdown().get();
    } catch (...) {
        if (!ended) ended = std::current_exception();
    }
    expect(access::services_released(app), "an owner outlived the stop");
    // The first run, the initialization, opened the store and kept the data
    // directory's lock file; every later start finds it and leaves it there,
    // released.
    expect(
      broker::detail::released_lock_file(config.data_directory / "kwaque.pid"),
      "the data directory's lock file was not left there, released");
    return ended;
}
void a_broker(application_state&) {}
void serve(application_state& app) { app.start_services().get(); }

struct round_result final {
    std::array<counted, shards> on{};
    bool ended{false};
};
// The failure is the allocation `at` of shard `shard`'s part of `step`; none
// counts each shard's points.
struct failing final {
    unsigned shard{0};
    std::uint64_t at{0};
};

// One start with each shard's window open from checkpoint `step` to the next,
// or to the start's end. Shard 1's opens and closes are sent at the
// checkpoint: they come before any later work of the step reaches it from
// shard 0, whose messages to it arrive in order. Shard 0's window opens after
// the message is made and closes before the next is.
round_result run_round(
  const config::bootstrap_config& config,
  std::size_t step,
  std::optional<failing> failure) {
    seastar::smp::invoke_on_all([] { arm(); }).get();
    const auto at_on = [&](unsigned shard) -> std::optional<std::uint64_t> {
        if (failure && failure->shard == shard) return failure->at;
        return std::nullopt;
    };
    std::vector<seastar::future<>> sent;
    bool open = false;
    const auto open_all = [&] {
        for (unsigned shard = 1; shard != shards; ++shard)
            sent.push_back(seastar::smp::submit_to(shard, [at = at_on(shard)] {
                window.step->open(at);
            }));
        window.step->open(at_on(0));
        open = true;
    };
    const auto close_all = [&] {
        if (!std::exchange(open, false)) return;
        window.step->close();
        for (unsigned shard = 1; shard != shards; ++shard)
            sent.push_back(
              seastar::smp::submit_to(shard, [] { window.step->close(); }));
    };
    round_result result;
    result.ended = bool{run(
      config,
      [&](application_state& app) {
          const auto closed = seastar::defer([&] noexcept { close_all(); });
          access::start_with(app, [&](std::size_t passed) {
              if (passed == step) open_all();
              if (passed == step + 1) close_all();
          }).get();
      },
      a_broker)};
    for (auto& each : sent)
        each.get();
    for (unsigned shard = 0; shard != shards; ++shard)
        result.on[shard] = seastar::smp::submit_to(shard, disarm).get();
    // Nothing but the failed allocation fails a start or its stop.
    expect(
      !result.ended || (failure && result.on[failure->shard].failed),
      "step " + std::to_string(step)
        + ": a start or its stop failed with nothing failed in it");
    return result;
}

// The rounds a step's count gives: rounds_a_step between the shards that
// allocate in it, each placed in its strides by the sweep's offset.
std::vector<failing> chosen_for(const round_result& counting) {
    unsigned allocating = 0;
    for (const auto& shard : counting.on)
        allocating += shard.points != 0 ? 1U : 0U;
    std::vector<failing> chosen;
    if (allocating == 0) return chosen;
    for (unsigned shard = 0; shard != shards; ++shard) {
        const auto points = counting.on[shard].points;
        if (points == 0) continue;
        for (const auto at : runtime::testing::sampled_allocation_points(
               points,
               rounds_a_step / allocating,
               runtime::testing::sweep_offset()))
            chosen.push_back({shard, at});
    }
    return chosen;
}

void every_step_before_storage(const config::bootstrap_config& config) {
    std::printf(
      "steps storage=%zu all=%zu offset=%llu\n",
      access::storage_boundary,
      access::start_boundary_count,
      static_cast<unsigned long long>(runtime::testing::sweep_offset()));
    // The first start also makes what the process makes once, and how much that
    // is depends on the host: no step's count may hold it.
    static_cast<void>(run_round(config, 0, std::nullopt));
    for (std::size_t step = 0; step != access::storage_boundary; ++step) {
        const auto counting = run_round(config, step, std::nullopt);
        const auto chosen = chosen_for(counting);
        std::uint64_t failed = 0, told = 0;
        for (const auto& at : chosen) {
            const auto round = run_round(config, step, at);
            failed += round.on[at.shard].failed ? 1U : 0U;
            told += round.ended ? 1U : 0U;
        }
        std::printf(
          "start step %zu: points %llu %llu, %zu chosen, %llu failed, %llu of "
          "those told\n",
          step,
          static_cast<unsigned long long>(counting.on[0].points),
          static_cast<unsigned long long>(counting.on[1].points),
          chosen.size(),
          static_cast<unsigned long long>(failed),
          static_cast<unsigned long long>(told));
        std::fflush(stdout);
        expect(
          !chosen.empty(),
          "step " + std::to_string(step) + " allocates nothing");
        expect(
          failed * 2 >= chosen.size(),
          "step " + std::to_string(step)
            + ": fewer than half its rounds failed");
    }
}

int exercise(
  const std::string& mode,
  const std::filesystem::path& directory,
  std::size_t step,
  std::optional<failing> failure) {
    const auto config = stored(
      directory, admin::detail::lease_loopback_endpoint());
    if (mode == "prepare") {
        expect(
          !run(
            config,
            serve,
            [](application_state& app) {
                access::select_mode(app, broker::detail::operator_mode{});
            }),
          "the store was not initialized");
        expect(!run(config, serve, a_broker), "the store did not serve");
        std::puts("prepared");
    } else if (mode == "serve") {
        expect(!run(config, serve, a_broker), "the store did not serve");
        std::puts("served");
    } else if (!runtime::testing::allocation_failures_available) {
        std::puts("this build cannot fail an allocation");
    } else if (mode == "before") {
        every_step_before_storage(config);
    } else if (mode == "round") {
        expect(
          step >= access::storage_boundary
            && step < access::start_boundary_count,
          "a round runs from the storage step on");
        const auto round = run_round(config, step, failure);
        if (failure) {
            std::printf(
              "round failed=%d ended=%d\n",
              round.on[failure->shard].failed ? 1 : 0,
              round.ended ? 1 : 0);
        } else {
            std::printf(
              "points %llu %llu\nchosen",
              static_cast<unsigned long long>(round.on[0].points),
              static_cast<unsigned long long>(round.on[1].points));
            for (const auto& at : chosen_for(round))
                std::printf(
                  " %u:%llu", at.shard, static_cast<unsigned long long>(at.at));
            std::puts("");
        }
    } else {
        expect(false, "no mode " + mode);
    }
    std::fflush(stdout);
    return unexpected ? 1 : 0;
}

} // namespace

int main(int argc, char** argv) {
    seastar::app_template::seastar_options options;
    broker::detail::configure_allocation_failure_policy(options);
    seastar::app_template app(std::move(options));
    namespace po = boost::program_options;
    app.add_options()("mode", po::value<std::string>()->required())(
      "directory", po::value<std::string>()->required())(
      "step", po::value<std::size_t>()->default_value(0))(
      "shard", po::value<unsigned>())("at", po::value<std::uint64_t>());
    return app.run(argc, argv, [&app] {
        return seastar::async([&app] {
            const auto& given = app.configuration();
            if (seastar::this_smp_shard_count() != shards) {
                std::puts("unexpected: the probe runs on two shards");
                return 1;
            }
            std::optional<failing> failure;
            if (given.count("shard") != 0 && given.count("at") != 0)
                failure = failing{
                  given["shard"].as<unsigned>(),
                  given["at"].as<std::uint64_t>()};
            return exercise(
              given["mode"].as<std::string>(),
              given["directory"].as<std::string>(),
              given["step"].as<std::size_t>(),
              failure);
        });
    });
}
