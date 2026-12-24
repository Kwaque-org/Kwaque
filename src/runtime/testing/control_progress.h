#pragma once

#include <seastar/core/coroutine.hh>
#include <seastar/core/future.hh>
#include <seastar/core/preempt.hh>
#include <seastar/core/scheduling.hh>
#include <seastar/core/with_scheduling_group.hh>
#include <seastar/util/later.hh>

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <optional>

namespace kwaque::runtime::testing {

// Counts the turns a control task gets while a long operation runs, from a
// seastar thread. The task runs in a scheduling group of its own: the reactor
// chooses between groups by their runtime, so the task gets a turn once the
// operation is preempted, whatever order one group's own tasks run in (a
// shuffled task queue reorders a group's tasks, never the groups).
class control_progress final {
public:
    control_progress()
      : group_(
          seastar::create_scheduling_group("control_progress", 1000).get()) {}
    control_progress(const control_progress&) = delete;
    control_progress& operator=(const control_progress&) = delete;
    ~control_progress() {
        stop();
        seastar::destroy_scheduling_group(group_).get();
    }

    // Waits until the reactor asks for preemption, then starts the task, so
    // the operation started next yields before it can finish. False when no
    // preemption came within two seconds.
    [[nodiscard]] bool start() {
        stop();
        ticks_ = 0;
        largest_gap_ = {};
        const auto deadline = std::chrono::steady_clock::now()
                              + std::chrono::seconds{2};
        while (!seastar::need_preempt()
               && std::chrono::steady_clock::now() < deadline) {
        }
        if (!seastar::need_preempt()) return false;
        running_ = true;
        task_.emplace(
          seastar::with_scheduling_group(group_, [this] { return run(); }));
        return true;
    }

    // Stops and joins the task; its counts stay readable.
    void stop() noexcept {
        if (!task_) return;
        running_ = false;
        task_->get();
        task_.reset();
    }

    [[nodiscard]] std::uint64_t ticks() const noexcept { return ticks_; }
    [[nodiscard]] std::chrono::steady_clock::duration
    largest_gap() const noexcept {
        return largest_gap_;
    }

private:
    seastar::future<> run() {
        auto previous = std::chrono::steady_clock::now();
        while (running_) {
            co_await seastar::yield();
            if (!running_) break;
            const auto now = std::chrono::steady_clock::now();
            largest_gap_ = std::max(largest_gap_, now - previous);
            previous = now;
            ++ticks_;
        }
    }

    seastar::scheduling_group group_;
    std::optional<seastar::future<>> task_;
    bool running_{false};
    std::uint64_t ticks_{0};
    std::chrono::steady_clock::duration largest_gap_{};
};

} // namespace kwaque::runtime::testing
