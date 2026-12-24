#include "src/broker/notify_socket_test_support.h"
#include "src/broker/service_manager.h"
#include "src/broker/start_report.h"
#include "src/runtime/deadlines.h"
#include "src/runtime/testing/contracts/native_shard_timer.h"

#include <seastar/core/coroutine.hh>
#include <seastar/core/sleep.hh>
#include <seastar/testing/test_case.hh>
#include <seastar/util/later.hh>

#include <boost/test/unit_test.hpp>
#include <sys/socket.h>

#include <algorithm>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <optional>
#include <string>
#include <unistd.h>
#include <utility>
#include <vector>

using namespace std::chrono_literals;
using kwaque::broker::start_progress;
using kwaque::broker::start_report;

namespace {

// systemd's rule for a start's deadline (src/core/service.c): a report of
// EXTEND_TIMEOUT_USEC=x received at r, before the deadline has passed, sets
// it to the later of itself and r + x; the start is ended once the deadline
// passes. The start reports once a period, from `period` on, and extends only
// when work completed since the period before.
struct modelled_start final {
    std::chrono::milliseconds period;
    std::chrono::milliseconds timeout{900s};
    std::chrono::milliseconds extension{kwaque::broker::start_report_extension};
};

// When the service manager ends a start whose work completes at each of
// `completions` (sorted), or nothing if it is not ended by `until`.
std::optional<std::chrono::milliseconds> ended_at(
  const modelled_start& start,
  const std::vector<std::chrono::milliseconds>& completions,
  std::chrono::milliseconds until) {
    auto deadline = start.timeout;
    start_progress progress{0};
    std::size_t done = 0;
    for (auto tick = start.period; tick <= until; tick += start.period) {
        if (tick >= deadline) return deadline;
        while (done != completions.size() && completions[done] <= tick)
            ++done;
        if (progress.advanced(done))
            deadline = std::max(deadline, tick + start.extension);
    }
    return deadline <= until ? std::optional{deadline} : std::nullopt;
}

// Work completing every 100 ms from the start until `last`, then nothing
// for `gap`, then again every 100 ms until `until`.
std::vector<std::chrono::milliseconds> work_with_gap(
  std::chrono::milliseconds last,
  std::chrono::milliseconds gap,
  std::chrono::milliseconds until) {
    std::vector<std::chrono::milliseconds> at;
    for (auto t = 100ms; t <= last; t += 100ms)
        at.push_back(t);
    for (auto t = last + gap; t <= until; t += 100ms)
        at.push_back(t);
    return at;
}

// A socket standing in for the service manager, named in NOTIFY_SOCKET while it
// lives.
class notify_receiver final {
public:
    notify_receiver() { ::setenv("NOTIFY_SOCKET", name_.c_str(), 1); }
    notify_receiver(const notify_receiver&) = delete;
    notify_receiver& operator=(const notify_receiver&) = delete;
    ~notify_receiver() { ::unsetenv("NOTIFY_SOCKET"); }

    // Every state received so far, in order.
    const std::vector<std::string>& received() {
        while (auto state = socket_.receive())
            states_.push_back(std::move(*state));
        return states_;
    }

    // Reads its socket every few milliseconds for `period`, as a service
    // manager reads its own: a test's own network namespace keeps the
    // kernel's default queue, which is full above ten datagrams.
    seastar::future<> read_for(std::chrono::milliseconds period) {
        for (auto waited = 0ms; waited < period; waited += 5ms) {
            static_cast<void>(received());
            co_await seastar::sleep(5ms);
        }
    }

private:
    std::string name_{"@kwaque-start-report-" + std::to_string(::getpid())};
    kwaque::broker::testing::notify_socket socket_{name_};
    std::vector<std::string> states_;

public:
    // Fills its own queue until the kernel refuses another datagram, as a
    // service manager that stopped reading would leave it.
    void fill() {
        const char byte = 'x';
        std::size_t sent = 0, before = 0;
        // One sender's own buffer may hold less than the queue: another goes on
        // until a fresh one sends nothing.
        do {
            before = sent;
            const int sender = ::socket(AF_UNIX, SOCK_DGRAM | SOCK_CLOEXEC, 0);
            BOOST_REQUIRE_GE(sender, 0);
            while (::sendto(
                     sender,
                     &byte,
                     1,
                     MSG_DONTWAIT,
                     socket_.address(),
                     socket_.address_length())
                   == 1)
                ++sent;
            ::close(sender);
        } while (sent != before);
        BOOST_REQUIRE_GT(sent, 0U);
    }
    // Drops everything queued.
    void empty() {
        while (socket_.receive()) {
        }
    }
};

bool extension(const std::string& state) {
    return state.starts_with("EXTEND_TIMEOUT_USEC=");
}
std::size_t extensions(const std::vector<std::string>& states) {
    return static_cast<std::size_t>(
      std::count_if(states.begin(), states.end(), extension));
}

constexpr start_report::timing fast{.period = 20ms, .extension = 120ms};

start_report::sender to_service_manager() {
    return
      [](std::string_view state, kwaque::broker::notify_wait wait) noexcept {
          return kwaque::broker::notify_service_manager(state, wait);
      };
}

} // namespace

BOOST_AUTO_TEST_CASE(start_progress_extends_only_after_work) {
    start_progress progress{10};
    BOOST_CHECK(!progress.advanced(10));
    BOOST_CHECK(progress.advanced(11));
    BOOST_CHECK(!progress.advanced(11));
    BOOST_CHECK(progress.advanced(400));
    BOOST_CHECK_EQUAL(kwaque::broker::start_report_period.count(), 5);
    BOOST_CHECK_EQUAL(kwaque::broker::start_report_extension.count(), 30);
}

// Work that stops just after a period's count, past the 900 s mark, and
// resumes 22 s later: the start's deadline never passes at a 5 s period, and
// does at a 15 s one, which survives only gaps under 15 s.
BOOST_AUTO_TEST_CASE(start_report_survives_a_gap_under_the_stall_threshold) {
    const auto until = 1'200'000ms;
    // The period at 1,000 s counts the completion just before it.
    const auto work = work_with_gap(999'900ms, 22'000ms, until);
    BOOST_CHECK(!ended_at({.period = 5s}, work, until));
    BOOST_CHECK(ended_at({.period = 15s}, work, until).has_value());
    // Every gap under 25 s survives a 5 s period: the worst phase is a gap
    // that begins just after a period's count.
    for (auto gap = 1'000ms; gap < 25'000ms; gap += 1'000ms)
        for (auto phase = 0ms; phase < 5'000ms; phase += 500ms)
            BOOST_CHECK(!ended_at(
              {.period = 5s},
              work_with_gap(1'000'000ms + phase, gap, until),
              until));
}

// A start whose work stops past the 900 s mark is ended within 35 s of its
// last completed operation.
BOOST_AUTO_TEST_CASE(start_report_ends_a_start_whose_work_stopped) {
    const auto until = 1'200'000ms;
    for (auto last = 1'000'000ms; last < 1'005'000ms; last += 100ms) {
        const auto work = work_with_gap(last, until, until);
        const auto ended = ended_at({.period = 5s}, work, until);
        BOOST_REQUIRE(ended.has_value());
        BOOST_CHECK_LE((*ended - last).count(), 35'000);
        BOOST_CHECK_GT(*ended, last);
    }
}

// Each step's STATUS=, and one extension each period whose count grew.
SEASTAR_TEST_CASE(start_report_extends_each_period_work_advanced) {
    notify_receiver manager;
    kwaque::runtime::testing::native_shard_timer timer;
    std::uint64_t completed = 0;
    start_report report{
      kwaque::runtime::deadlines_handle{timer.timer().deadlines()},
      [&completed] {
          // Work completed since the last count.
          completed += 3;
          return seastar::make_ready_future<std::uint64_t>(completed);
      },
      to_service_manager(),
      fast};
    report.step("store");
    co_await report.begin();
    co_await manager.read_for(150ms);
    report.step("storage");
    co_await manager.read_for(150ms);
    co_await report.ready();
    const auto& states = manager.received();
    BOOST_REQUIRE_GE(states.size(), 5U);
    BOOST_CHECK_EQUAL(states.front(), "STATUS=store");
    BOOST_CHECK(
      std::find(states.begin(), states.end(), "STATUS=storage")
      != states.end());
    BOOST_CHECK_EQUAL(states.back(), "READY=1\nSTATUS=serving");
    // One a period: the 300 ms hold about 15 periods.
    BOOST_CHECK_GE(extensions(states), 8U);
    for (const auto& state : states)
        if (extension(state))
            BOOST_CHECK(
              state.starts_with("EXTEND_TIMEOUT_USEC=120000\nSTATUS=store: ")
              || state.starts_with(
                "EXTEND_TIMEOUT_USEC=120000\nSTATUS=storage: "));
    BOOST_CHECK(
      std::find_if(
        states.begin(),
        states.end(),
        [](const auto& s) { return s.ends_with(" file operations completed"); })
      != states.end());
}

// With every file operation held, no period extends anything.
SEASTAR_TEST_CASE(start_report_extends_nothing_while_no_work_completes) {
    notify_receiver manager;
    kwaque::runtime::testing::native_shard_timer timer;
    std::uint64_t counts = 0;
    start_report report{
      kwaque::runtime::deadlines_handle{timer.timer().deadlines()},
      [&counts] {
          ++counts;
          return seastar::make_ready_future<std::uint64_t>(42);
      },
      to_service_manager(),
      fast};
    report.step("storage");
    co_await report.begin();
    co_await manager.read_for(300ms);
    co_await report.stop();
    BOOST_CHECK_GE(counts, 8U);
    BOOST_CHECK_EQUAL(extensions(manager.received()), 0U);
}

// A stop request ends the extensions at once and sends STOPPING=1, once;
// READY=1 is not sent after it.
SEASTAR_TEST_CASE(start_report_stop_request_ends_extensions) {
    notify_receiver manager;
    kwaque::runtime::testing::native_shard_timer timer;
    std::uint64_t completed = 0;
    start_report report{
      kwaque::runtime::deadlines_handle{timer.timer().deadlines()},
      [&completed] {
          ++completed;
          return seastar::make_ready_future<std::uint64_t>(completed);
      },
      to_service_manager(),
      fast};
    report.step("storage");
    co_await report.begin();
    co_await manager.read_for(100ms);
    report.stopping();
    report.stopping();
    co_await manager.read_for(150ms);
    co_await report.ready();
    const auto& states = manager.received();
    BOOST_REQUIRE(!states.empty());
    // The last state sent, so no extension followed it.
    BOOST_CHECK_EQUAL(states.back(), "STOPPING=1");
    BOOST_CHECK_EQUAL(
      std::count(states.begin(), states.end(), "STOPPING=1"), 1);
    BOOST_CHECK(
      std::find(states.begin(), states.end(), "READY=1\nSTATUS=serving")
      == states.end());
}

// A stop requested before the first count began ends the periods before they
// begin.
SEASTAR_TEST_CASE(start_report_stopped_before_it_began) {
    notify_receiver manager;
    kwaque::runtime::testing::native_shard_timer timer;
    std::uint64_t counts = 0;
    start_report report{
      kwaque::runtime::deadlines_handle{timer.timer().deadlines()},
      [&counts] {
          ++counts;
          return seastar::make_ready_future<std::uint64_t>(counts);
      },
      to_service_manager(),
      fast};
    report.stopping();
    co_await report.begin();
    co_await manager.read_for(100ms);
    co_await report.stop();
    BOOST_CHECK_EQUAL(counts, 0U);
    const auto& states = manager.received();
    BOOST_REQUIRE_EQUAL(states.size(), 1U);
    BOOST_CHECK_EQUAL(states.front(), "STOPPING=1");
}

// A service manager that stopped reading leaves its queue full: the periodic
// reports are refused at once and the reactor goes on, rather than waiting in
// the send.
SEASTAR_TEST_CASE(start_report_never_blocks_on_a_full_queue) {
    notify_receiver manager;
    manager.fill();
    kwaque::runtime::testing::native_shard_timer timer;
    std::uint64_t completed = 0;
    std::uint64_t counts = 0, sent = 0;
    start_report report{
      kwaque::runtime::deadlines_handle{timer.timer().deadlines()},
      [&completed, &counts] {
          ++counts;
          completed += 5;
          return seastar::make_ready_future<std::uint64_t>(completed);
      },
      [&sent](
        std::string_view state, kwaque::broker::notify_wait wait) noexcept {
          const bool through = kwaque::broker::notify_service_manager(
            state, wait);
          if (through) ++sent;
          return through;
      },
      fast};
    report.step("storage");
    co_await report.begin();
    co_await seastar::sleep(200ms);
    co_await report.stop();
    // Every period ran and counted; none of its reports got through.
    BOOST_CHECK_GE(counts, 5U);
    BOOST_CHECK_EQUAL(sent, 0U);
    manager.empty();
}

// Every stop waits for the periods to end, however many are asked: a count
// still running holds each of them.
SEASTAR_TEST_CASE(start_report_every_stop_joins_the_periods) {
    notify_receiver manager;
    kwaque::runtime::testing::native_shard_timer timer;
    std::optional<seastar::promise<std::uint64_t>> held;
    std::uint64_t counts = 0;
    start_report report{
      kwaque::runtime::deadlines_handle{timer.timer().deadlines()},
      [&held, &counts] {
          // The first count answers at once; the next waits until released.
          if (counts++ == 0)
              return seastar::make_ready_future<std::uint64_t>(0);
          held.emplace();
          return held->get_future();
      },
      to_service_manager(),
      fast};
    co_await report.begin();
    while (!held)
        co_await manager.read_for(5ms);
    auto first = report.stop();
    auto second = report.stop();
    co_await seastar::yield();
    BOOST_CHECK(!first.available());
    BOOST_CHECK(!second.available());
    held->set_value(1);
    co_await std::move(first);
    co_await std::move(second);
}
