#pragma once

#include "src/runtime/error.h"
#include "src/runtime/time.h"
#include "src/runtime/timer.h"

#include <seastar/core/abort_source.hh>
#include <seastar/core/future.hh>

namespace kwaque::runtime::testing {

// A shard's timer and its deadlines, handed to a test body as one: it sleeps
// as its timer does, and gives the deadlines whatever it starts arms its
// entries on. Both are borrowed and outlive it.
template<timer_service Timer, typename Deadlines>
class shard_timer final {
public:
    shard_timer(Timer& timer, Deadlines& deadlines) noexcept
      : timer_(&timer)
      , deadlines_(&deadlines) {}

    [[nodiscard]] seastar::future<result<void>>
    sleep_until(monotonic_time deadline, seastar::abort_source& abort) {
        return timer_->sleep_until(deadline, abort);
    }
    void request_abort() noexcept { timer_->request_abort(); }
    [[nodiscard]] seastar::future<result<void>> stop() {
        return timer_->stop();
    }

    // What its timer counts, where its timer counts it.
    [[nodiscard]] decltype(auto) statistics() const
    requires requires(const Timer& counted) { counted.statistics(); }
    {
        return timer_->statistics();
    }
    [[nodiscard]] decltype(auto) pending_waits() const
    requires requires(const Timer& counted) { counted.pending_waits(); }
    {
        return timer_->pending_waits();
    }

    [[nodiscard]] Deadlines& deadlines() const noexcept { return *deadlines_; }

private:
    Timer* timer_;
    Deadlines* deadlines_;
};

} // namespace kwaque::runtime::testing
