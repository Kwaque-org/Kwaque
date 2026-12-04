#pragma once

#include "src/runtime/alarm.h"
#include "src/runtime/time.h"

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

} // namespace kwaque::runtime::testing
