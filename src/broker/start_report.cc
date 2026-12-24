#include "src/broker/start_report.h"

#include "src/base/invariant.h"
#include "src/base/logging.h"

#include <seastar/core/coroutine.hh>

#include <fmt/format.h>

#include <stdexcept>
#include <utility>

namespace kwaque::broker {

start_report::start_report(
  runtime::deadlines_handle deadlines, counter count, sender send, timing given)
  : deadlines_(deadlines)
  , count_(std::move(count))
  , send_(std::move(send))
  , timing_(given) {
    if (
      !count_ || !send_ || timing_.period.count() <= 0
      || timing_.extension <= timing_.period) {
        throw std::invalid_argument(
          "a start report needs a counter, a sender, and an extension longer "
          "than its period");
    }
    period_.report = this;
}

start_report::~start_report() {
    assert_current();
    KWAQUE_INVARIANT(
      invariant_id{"KQ-START-REPORT-JOINED"},
      !running_ && !period_.linked() && (!joined_ || joined_->available()),
      "a start report was destroyed before its periods were joined");
}

void start_report::period_entry::ended(runtime::wheel_entry& entry) noexcept {
    auto& report = *static_cast<period_entry&>(entry).report;
    report.due_ = true;
    report.wake_.signal();
}

seastar::future<> start_report::begin() {
    assert_current();
    if (running_ || progress_ || ended_) co_return;
    const auto completed = co_await count_();
    // A stop requested meanwhile ended the periods before they began.
    if (ended_) co_return;
    progress_.emplace(completed);
    due_ = false;
    const auto first = deadlines_.now().checked_add(
      runtime::duration_of(timing_.period));
    if (
      first
      && deadlines_.arm(
           period_, *first, runtime::deadline_wheel::precision::exact)
           == runtime::deadline_wheel::insertion::due)
        due_ = true;
    running_.emplace(run());
}

void start_report::step(std::string_view name) noexcept {
    assert_current();
    // A report that cannot be made is not sent; it fails nothing.
    try {
        step_.assign(name);
        static_cast<void>(
          send(fmt::format("STATUS={}", step_), notify_wait::never));
    } catch (...) {
    }
}

seastar::future<> start_report::run() {
    for (;;) {
        while (!due_ && !ended_)
            co_await wake_.when();
        if (ended_) co_return;
        due_ = false;
        // The next period is placed before this one counts, so the periods
        // keep their pace however long a count takes.
        const auto next = deadlines_.now().checked_add(
          runtime::duration_of(timing_.period));
        if (
          next
          && deadlines_.arm(
               period_, *next, runtime::deadline_wheel::precision::exact)
               == runtime::deadline_wheel::insertion::due)
            due_ = true;
        std::uint64_t completed = 0;
        try {
            completed = co_await count_();
        } catch (...) {
            // A period that cannot count extends nothing; the next counts
            // again.
            log::broker().warn(
              "start report cannot count file operations: {}",
              std::current_exception());
            continue;
        }
        if (ended_) co_return;
        if (!progress_->advanced(completed)) continue;
        // A report that cannot be made is not sent: the next period whose
        // work advanced makes another.
        try {
            static_cast<void>(send(
              fmt::format(
                "EXTEND_TIMEOUT_USEC={}\nSTATUS={}: {} file operations "
                "completed",
                std::chrono::duration_cast<std::chrono::microseconds>(
                  timing_.extension)
                  .count(),
                step_.empty() ? std::string_view{"starting"}
                              : std::string_view{step_},
                completed),
              notify_wait::never));
        } catch (...) {
        }
    }
}

seastar::future<> start_report::ready() {
    assert_current();
    co_await stop();
    // A stop requested after the start ended reported STOPPING=1 already.
    if (!stopping_sent_)
        static_cast<void>(
          send("READY=1\nSTATUS=serving", notify_wait::until_sent));
}

void start_report::end_periods() noexcept {
    ended_ = true;
    static_cast<void>(period_.cancel());
    wake_.broadcast();
}

void start_report::stopping() noexcept {
    assert_current();
    end_periods();
    if (stopping_sent_) return;
    stopping_sent_ = true;
    static_cast<void>(send("STOPPING=1", notify_wait::until_sent));
}

seastar::future<> start_report::stop() {
    assert_current();
    end_periods();
    if (running_) {
        // Every stop joins the periods, however many are asked.
        joined_.emplace(std::move(*running_));
        running_.reset();
    }
    if (joined_) co_await joined_->get_future();
}

bool start_report::send(std::string_view state, notify_wait wait) noexcept {
    if (send_(state, wait)) return true;
    try {
        log::broker().warn(
          "cannot report to the service manager: {}",
          state.substr(0, state.find('\n')));
    } catch (...) {
    }
    return false;
}

} // namespace kwaque::broker
