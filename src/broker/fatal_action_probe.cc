#include "src/base/error.h"
#include "src/base/invariant.h"
#include "src/broker/crash_limiter.h"
#include "src/broker/crash_recorder.h"
#include "src/broker/fatal_action.h"
#include "src/broker/startup_policy.h"
#include "src/config/bootstrap_config.h"
#include "src/runtime/error.h"
#include "src/runtime/file_flight.h"
#include "src/runtime/production/stall_judge.h"
#include "src/runtime/stall_watch.h"

#include <seastar/core/abort_source.hh>
#include <seastar/core/app-template.hh>
#include <seastar/core/coroutine.hh>
#include <seastar/core/future.hh>
#include <seastar/core/memory.hh>
#include <seastar/core/sleep.hh>
#include <seastar/core/smp.hh>
#include <seastar/util/alloc_failure_injector.hh>
#include <seastar/util/later.hh>

#include <arpa/inet.h>
#include <boost/program_options.hpp>
#include <netinet/in.h>
#include <sys/resource.h>
#include <sys/socket.h>
#include <sys/stat.h>

#include <atomic>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <fcntl.h>
#include <filesystem>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <thread>
#include <unistd.h>
#include <utility>

namespace {

using kwaque::broker::fatal_action;
using kwaque::broker::fatal_cause;
using kwaque::broker::fatal_report;

// What the test asks of one run.
struct request final {
    std::string scenario;
    std::filesystem::path directory;
    // The callers of a pair, and what holds them: "marker", "line" or "both".
    std::string first;
    std::string second;
    std::string held;
    // How long the judge watches an operation before it is held too long.
    std::chrono::milliseconds threshold{0};
    // How long after the second caller came the marker is let go; 0 for
    // never.
    std::chrono::milliseconds released{0};
    // The marker's name leads nowhere: none can be made or opened.
    bool broken_marker{false};
    // A pipe that takes nothing more, to stand for standard error.
    int full_pipe{-1};
    bool inject{false};
    bool broken{false};
    bool read_only{false};
    bool no_descriptors{false};
};

std::string release_path;
std::atomic<unsigned> arrived{0};

void say(std::string_view text) noexcept {
    static_cast<void>(::write(STDOUT_FILENO, text.data(), text.size()));
}

// Holds the end after the sockets and the line until the test creates the
// release file, so it can watch the process while it lives.
void hold_until_released(int) noexcept {
    say("held before exit\n");
    while (::access(release_path.c_str(), F_OK) != 0) {
        ::usleep(10'000);
    }
}

// A step a stop would run: an end that ran it is not an end without one.
struct shutdown_step final {
    shutdown_step() = default;
    shutdown_step(const shutdown_step&) = delete;
    shutdown_step& operator=(const shutdown_step&) = delete;
    ~shutdown_step() { say("shutdown step ran\n"); }
};

void require(bool condition, const char* message) {
    if (!condition) {
        throw std::runtime_error(message);
    }
}

constexpr std::string_view segment{
  "a0a1a2a3a4a5a6a7a8a9aaabacadaeaf-0000000000000007"};

fatal_report report_for(std::string_view cause, unsigned shard) {
    const auto failed = [](kwaque::errc code) {
        return kwaque::runtime::operation_error{
          code, kwaque::runtime::operation_kind::file};
    };
    if (cause == "device") {
        return {
          .cause = fatal_cause::device,
          .reason = "wal",
          .shard = shard,
          .device = 0,
          .error = failed(kwaque::errc::io_failure)};
    }
    if (cause == "process") {
        return {
          .cause = fatal_cause::process,
          .reason = "control",
          .shard = shard,
          .device = 0,
          .error = failed(kwaque::errc::resource_exhausted)};
    }
    if (cause == "damage") {
        return {
          .cause = fatal_cause::damage,
          .reason = "corrupt data in a sealed segment",
          .shard = shard,
          .device = 0,
          .segment = segment,
          .error = failed(kwaque::errc::corrupt_data)};
    }
    if (cause == "defect") {
        // A place and a device make the line long, which the error must
        // still end.
        return {
          .cause = fatal_cause::defect,
          .reason = "internal",
          .shard = shard,
          .device = 0,
          .segment = segment,
          .error = failed(kwaque::errc::invariant_violation)};
    }
    throw std::runtime_error("unknown fatal cause");
}

// A closed pipe on standard error: a write there fails EPIPE and raises
// SIGPIPE unless the writer blocked it.
void break_standard_error() {
    int ends[2] = {-1, -1};
    require(::pipe2(ends, O_CLOEXEC) == 0, "pipe");
    ::close(ends[0]);
    require(::dup2(ends[1], STDERR_FILENO) == STDERR_FILENO, "dup2");
    ::close(ends[1]);
}

// No descriptor can be opened from here on.
void take_every_descriptor() {
    const int lowest = ::dup(STDIN_FILENO);
    require(lowest >= 0, "dup");
    ::close(lowest);
    const struct ::rlimit limit{
      .rlim_cur = static_cast<rlim_t>(lowest),
      .rlim_max = static_cast<rlim_t>(lowest)};
    require(::setrlimit(RLIMIT_NOFILE, &limit) == 0, "setrlimit");
    require(::dup(STDIN_FILENO) < 0, "a descriptor was left");
}

// A listener on loopback, its port told on standard output, and the one
// connection it accepts.
void accept_one_connection() {
    const int listener = ::socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC, 0);
    require(listener >= 0, "socket");
    sockaddr_in address{};
    address.sin_family = AF_INET;
    address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    require(
      ::bind(listener, reinterpret_cast<sockaddr*>(&address), sizeof(address))
        == 0,
      "bind");
    require(::listen(listener, 1) == 0, "listen");
    socklen_t size = sizeof(address);
    require(
      ::getsockname(listener, reinterpret_cast<sockaddr*>(&address), &size)
        == 0,
      "getsockname");
    std::printf(
      "listening on %u\n", static_cast<unsigned>(ntohs(address.sin_port)));
    std::fflush(stdout);
    const int connection = ::accept4(listener, nullptr, nullptr, SOCK_CLOEXEC);
    require(connection >= 0, "accept");
    say("accepted\n");
}

// The marker as a FIFO nobody writes: its first writer finds it there, and
// opening it to keep it waits, as a stalled directory would hold it.
class held_marker final {
public:
    explicit held_marker(const std::filesystem::path& directory)
      : path_(directory / ".kwaque-store-damaged") {
        require(::mkfifo(path_.c_str(), 0600) == 0, "mkfifo");
    }
    // A writer that comes and goes lets its reader go, once there is one.
    [[nodiscard]] bool release() const {
        const int writer = ::open(
          path_.c_str(), O_WRONLY | O_NONBLOCK | O_CLOEXEC);
        if (writer < 0) {
            return false;
        }
        ::close(writer);
        return true;
    }

private:
    std::filesystem::path path_;
};

// Makes `call` as a shard would: an end, which never returns, or a start that
// found damage, marks it and goes on.
void call(fatal_action& action, const std::string& caller) {
    if (caller != "start") {
        action.end(report_for(caller, 0));
    }
    const auto marked = action.mark_damage(
      "store content", "device=0 file=store.meta", "corrupt data");
    std::printf(
      "start marked durable=%d elsewhere=%d\n",
      marked.durable,
      marked.claimed_elsewhere);
    std::fflush(stdout);
}

void await_holder(const kwaque::runtime::stall_stamps& stamps) {
    while (stamps.ending().load()
           == kwaque::runtime::no_file_operation_in_flight) {
        ::usleep(100);
    }
}

// Two callers that meet while the first is held in what it writes, and the
// judge over both.
void run_pair(
  const request& asked,
  fatal_action& action,
  kwaque::runtime::stall_stamps& stamps) {
    std::optional<held_marker> marker;
    if (asked.held == "marker" || asked.held == "both") {
        marker.emplace(asked.directory);
    }
    if (asked.held == "line" || asked.held == "both") {
        require(
          ::dup2(asked.full_pipe, STDERR_FILENO) == STDERR_FILENO, "dup2");
    }
    if (asked.broken_marker) {
        std::filesystem::create_symlink(
          asked.directory / "nowhere" / "marker",
          asked.directory / ".kwaque-store-damaged");
    }
    kwaque::runtime::production::stall_judge judge{
      stamps,
      {asked.threshold, std::chrono::milliseconds{20}},
      fatal_action::stalled,
      &action};
    require(judge.start().has_value(), "judge");
    std::optional<std::thread> first;
    if (asked.first == "judge") {
        // A device's operation held since before it is watched.
        stamps.at(0, 0)->start.store(1);
        await_holder(stamps);
    } else if (asked.first == "stall") {
        // Held half as long as the judge allows when the second comes.
        stamps.at(0, 0)->start.store(1);
        std::this_thread::sleep_for(asked.threshold / 2);
    } else {
        first.emplace([&] { call(action, asked.first); });
        await_holder(stamps);
    }
    if (asked.held == "marker") {
        // Time to reach its marker, which cannot be seen without letting it go.
        ::usleep(50'000);
    }
    std::thread second{[&] {
        if (asked.second == "stall") {
            stamps.at(0, 0)->start.store(1);
        } else {
            call(action, asked.second);
        }
    }};
    ::usleep(100'000);
    say("second came\n");
    if (asked.released.count() != 0) {
        std::this_thread::sleep_for(asked.released);
        while (!marker->release()) {
            ::usleep(1'000);
        }
        say("marker released\n");
    }
    if (first) {
        first->join();
    }
    second.join();
    // Only a start goes on; what is left then ends the process.
    say("both went on\n");
    ::sleep(3600);
}

seastar::future<int> exercise(request asked) {
#ifdef SEASTAR_ENABLE_ALLOC_FAILURE_INJECTION
    constexpr bool injection = true;
#else
    constexpr bool injection = false;
#endif
    std::printf("injection=%s\n", injection ? "true" : "false");
    std::fflush(stdout);
    if (asked.inject && !injection) {
        co_return 77;
    }
    require(std::atexit([] { say("exit handler ran\n"); }) == 0, "atexit");
    // As the broker's start does: counted, then a crash report prepared.
    seastar::abort_source abort;
    kwaque::broker::crash_limiter limiter;
    co_await limiter.start(
      asked.directory,
      kwaque::broker::detail::identify_configuration("fatal action probe"),
      false,
      abort,
      kwaque::config::bootstrap_config{}.crash_loop_limit);
    kwaque::broker::crash_recorder recorder;
    co_await recorder.start(asked.directory, abort);
    kwaque::runtime::stall_stamps stamps{1};
    fatal_action action{
      {.data_directory = asked.directory,
       .devices = {asked.directory / "device-0"},
       .ending = stamps.ending()},
      release_path.empty() ? nullptr : hold_until_released};
    shutdown_step step;

    if (asked.scenario == "pair") {
        run_pair(asked, action, stamps);
        co_return 90;
    }
    if (asked.scenario == "race") {
        // Two shards end at once with two causes: the process ends once.
        co_await seastar::smp::invoke_on_all([&action] -> seastar::future<> {
            arrived.fetch_add(1);
            while (arrived.load() != 2) {
                co_await seastar::check_for_io_immediately();
            }
            const auto shard = seastar::this_shard_id();
            action.end(report_for(shard == 0 ? "device" : "damage", shard));
        });
        co_return 91;
    }
    if (asked.scenario == "set-aside") {
        // A write left hanging on a device the process goes on without.
        kwaque::runtime::production::stall_judge judge{
          stamps,
          {std::chrono::milliseconds{50}, std::chrono::milliseconds{10}},
          fatal_action::stalled,
          &action};
        stamps.set_aside(0);
        stamps.at(0, 0)->start.store(1);
        require(judge.start().has_value(), "judge");
        co_await seastar::sleep(std::chrono::milliseconds{500});
        say("went on\n");
        // Another device's is the process's end.
        stamps.at(0, 1)->start.store(1);
        co_await seastar::sleep(std::chrono::hours{1});
    }
    if (!release_path.empty()) {
        accept_one_connection();
    }
    if (asked.broken) {
        break_standard_error();
    }
    if (asked.no_descriptors) {
        take_every_descriptor();
    }
    if (asked.read_only) {
        // No marker can be created in it now.
        using std::filesystem::perms;
        std::filesystem::permissions(
          asked.directory,
          perms::owner_read | perms::owner_exec | perms::group_read
            | perms::group_exec | perms::others_read | perms::others_exec);
    }
    if (asked.scenario == "invariant") {
        // The invariant path itself, with no end before it.
        kwaque::invariant_failed(
          kwaque::invariant_id{"KQ-FATAL-ACTION-PROBE"}, "false", "probe");
    }
    const bool stall = asked.scenario == "stall";
    const auto report = report_for(
      stall ? "device" : asked.scenario, seastar::this_shard_id());
    if (asked.inject) {
#ifdef SEASTAR_ENABLE_ALLOC_FAILURE_INJECTION
        // The next allocation fails, and any allocation in an end, which
        // is noexcept, then ends the process with SIGABRT.
        seastar::memory::local_failure_injector().fail_after(0);
#endif
    }
    if (!stall) {
        action.end(report);
    }
    fatal_action::stalled(
      &action,
      {.shard = 0,
       .device = 0,
       .age_nanoseconds = 21'000'000'000,
       .ending = std::nullopt});
    co_return 92;
}

} // namespace

int main(int argc, char** argv) {
    seastar::app_template::seastar_options options;
    kwaque::broker::detail::configure_allocation_failure_policy(options);
    seastar::app_template app(std::move(options));
    const auto text = [] {
        return boost::program_options::value<std::string>()->default_value("");
    };
    const auto flag = [] {
        return boost::program_options::bool_switch()->default_value(false);
    };
    app.add_options()(
      "scenario", boost::program_options::value<std::string>()->required())(
      "directory", boost::program_options::value<std::string>()->required())(
      "first", text())("second", text())("held", text())(
      "threshold-ms", boost::program_options::value<int>()->default_value(200))(
      "released-ms", boost::program_options::value<int>()->default_value(0))(
      "broken-marker", flag())(
      "full-pipe", boost::program_options::value<int>()->default_value(-1))(
      "release", text())("inject", flag())("broken-stderr", flag())(
      "read-only-directory", flag())("no-descriptors", flag());
    return app.run(argc, argv, [&app] {
        const auto& given = app.configuration();
        release_path = given["release"].as<std::string>();
        return exercise(
          {.scenario = given["scenario"].as<std::string>(),
           .directory = given["directory"].as<std::string>(),
           .first = given["first"].as<std::string>(),
           .second = given["second"].as<std::string>(),
           .held = given["held"].as<std::string>(),
           .threshold
           = std::chrono::milliseconds{given["threshold-ms"].as<int>()},
           .released
           = std::chrono::milliseconds{given["released-ms"].as<int>()},
           .broken_marker = given["broken-marker"].as<bool>(),
           .full_pipe = given["full-pipe"].as<int>(),
           .inject = given["inject"].as<bool>(),
           .broken = given["broken-stderr"].as<bool>(),
           .read_only = given["read-only-directory"].as<bool>(),
           .no_descriptors = given["no-descriptors"].as<bool>()});
    });
}
