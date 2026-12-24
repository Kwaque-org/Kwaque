#pragma once

#include "src/runtime/alarm.h"
#include "src/runtime/time.h"

#include <algorithm>
#include <cstdint>
#include <optional>
#include <utility>

namespace kwaque::runtime::testing {

// An alarm a test rings by hand: it records the time it is armed for, and
// ringing it runs its callback as the reactor would at that time.
class hand_alarm final {
public:
    explicit hand_alarm(alarm_callback callback) noexcept
      : callback_(std::move(callback)) {}

    void arm(monotonic_time at) noexcept { armed_ = at; }
    void cancel() noexcept { armed_.reset(); }
    void ring() noexcept {
        armed_.reset();
        callback_();
    }
    [[nodiscard]] std::optional<monotonic_time> armed() const noexcept {
        return armed_;
    }

private:
    alarm_callback callback_;
    std::optional<monotonic_time> armed_;
};

// Passes the time `now`, which `deadlines`' clock reads, to `until`, ringing
// their alarm at each moment it is armed for on the way.
template<typename Deadlines>
void pass_until(
  Deadlines& deadlines, monotonic_time& now, std::uint64_t until) {
    for (;;) {
        const auto armed = deadlines.alarm().armed();
        if (!armed || armed->nanoseconds() > until) {
            now = monotonic_time{until};
            return;
        }
        now = std::max(now, *armed);
        deadlines.alarm().ring();
    }
}

} // namespace kwaque::runtime::testing
