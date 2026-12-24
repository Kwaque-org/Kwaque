#pragma once

#include "src/broker/service_manager.h"
#include "src/runtime/deadline_wheel.h"
#include "src/runtime/deadlines.h"
#include "src/runtime/shard_affinity.h"

#include <seastar/core/condition-variable.hh>
#include <seastar/core/future.hh>
#include <seastar/core/shared_future.hh>
#include <seastar/util/noncopyable_function.hh>

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <optional>
#include <string>
#include <string_view>

namespace kwaque::broker {

// How far one report moves the start's deadline: systemd sets it to the later
// of the deadline it had and the report's receipt plus this.
inline constexpr std::chrono::seconds start_report_extension{30};
// How often the start reports. A report follows completed work, so a start
// survives any gap under the extension less one period between completed
// file operations: 25 s, above the stall judge's 20 s, which ends a start
// whose write-side operation is held first.
inline constexpr std::chrono::seconds start_report_period{5};

// Whether a period's report extends the start's timeout: only when the file
// operations every shard completed grew since the period before. A start whose
// work stopped is extended no more, and the service manager ends it once its
// last extension and its timeout have both passed.
class start_progress final {
public:
    explicit start_progress(std::uint64_t completed) noexcept
      : last_(completed) {}

    [[nodiscard]] bool advanced(std::uint64_t completed) noexcept {
        const bool grew = completed > last_;
        last_ = std::max(last_, completed);
        return grew;
    }

private:
    std::uint64_t last_;
};

// How often a start report counts, and how far each extension reaches.
struct start_report_timing final {
    std::chrono::nanoseconds period{start_report_period};
    std::chrono::nanoseconds extension{start_report_extension};
};

// The start's report to the service manager (sd_notify(3)). Each step sends
// STATUS=<step> as it begins; every period, when the start's file operations
// advanced, EXTEND_TIMEOUT_USEC with STATUS=<step>: <n> file operations
// completed. The periods end at ready(), which sends READY=1 with
// STATUS=serving, or at stopping(), which sends STOPPING=1: an extension sent
// after a stop request would lengthen the stop's timeout instead. Those two
// wait for room in the service manager's queue, as sd_notify(3) does; the
// periodic reports, sent from the reactor while the start runs, never wait:
// a full queue refuses one, and the next period whose work advanced sends
// another. A send that fails is logged and fails nothing. Lives on one shard,
// whose deadlines it is given; stop() is joined before it is destroyed.
class start_report final : public runtime::shard_affine {
public:
    // The file operations every shard has completed.
    using counter
      = seastar::noncopyable_function<seastar::future<std::uint64_t>()>;
    // Sends one state, waiting for room in the receiver's queue or not;
    // false when it was not sent.
    using sender = seastar::noncopyable_function<bool(
      std::string_view, notify_wait) noexcept>;
    using timing = start_report_timing;

    start_report(
      runtime::deadlines_handle deadlines,
      counter count,
      sender send,
      timing given = {});
    ~start_report();
    start_report(const start_report&) = delete;
    start_report& operator=(const start_report&) = delete;
    start_report(start_report&&) = delete;
    start_report& operator=(start_report&&) = delete;

    // Takes the count the first period compares with and begins the periods.
    [[nodiscard]] seastar::future<> begin();
    // A step begins.
    void step(std::string_view name) noexcept;
    // The start ended: the periods end, then READY=1 with STATUS=serving.
    [[nodiscard]] seastar::future<> ready();
    // A stop was requested: no period extends any more, and STOPPING=1 is
    // sent, once. Allocates nothing.
    void stopping() noexcept;
    // Ends the periods and joins them; every call returns once they ended.
    [[nodiscard]] seastar::future<> stop();

private:
    // The next period on the shard's deadlines: a node in the report.
    struct period_entry final : runtime::wheel_entry {
        period_entry() noexcept
          : wheel_entry(&ended) {}
        period_entry(const period_entry&) = delete;
        period_entry& operator=(const period_entry&) = delete;
        period_entry(period_entry&&) = delete;
        period_entry& operator=(period_entry&&) = delete;
        ~period_entry() = default;

        static void ended(runtime::wheel_entry& entry) noexcept;

        start_report* report{nullptr};
    };

    [[nodiscard]] seastar::future<> run();
    void end_periods() noexcept;
    bool send(std::string_view state, notify_wait wait) noexcept;

    runtime::deadlines_handle deadlines_;
    counter count_;
    sender send_;
    timing timing_;
    std::string step_;
    std::optional<start_progress> progress_;
    period_entry period_;
    seastar::condition_variable wake_;
    std::optional<seastar::future<>> running_;
    // The periods once a stop asked for them, for every stop to join.
    std::optional<seastar::shared_future<>> joined_;
    bool due_{false}, ended_{false}, stopping_sent_{false};
};

} // namespace kwaque::broker
