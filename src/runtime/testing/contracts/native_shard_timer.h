#pragma once

#include "src/runtime/deadlines.h"
#include "src/runtime/production/alarm.h"
#include "src/runtime/production/clocks.h"
#include "src/runtime/production/timer.h"
#include "src/runtime/testing/contracts/shard_timer.h"

// A shard's timer on the production backend, for the tests and benches that
// run a store natively.
namespace kwaque::runtime::testing {

// The shard's deadlines on the production alarm.
using native_deadlines
  = basic_deadlines<production::alarm, production::monotonic_clock>;
// The production timer with the shard's deadlines beside it: what a store's
// body is handed as its timer.
using native_timer = shard_timer<production::timer, native_deadlines>;

// The production timer and the shard's deadlines a test owns, handed to its
// body as one native_timer. Its owner stops the timer through it before it
// goes. It does not move: the native_timer points at both.
class native_shard_timer final {
public:
    native_shard_timer() = default;
    native_shard_timer(const native_shard_timer&) = delete;
    native_shard_timer& operator=(const native_shard_timer&) = delete;
    native_shard_timer(native_shard_timer&&) = delete;
    native_shard_timer& operator=(native_shard_timer&&) = delete;
    ~native_shard_timer() = default;

    [[nodiscard]] native_timer& timer() noexcept { return view_; }

private:
    production::timer native_;
    native_deadlines deadlines_{native_deadlines::default_touches_per_task};
    native_timer view_{native_, deadlines_};
};

} // namespace kwaque::runtime::testing
