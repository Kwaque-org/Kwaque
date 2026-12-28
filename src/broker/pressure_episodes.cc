#include "src/broker/pressure_episodes.h"

namespace kwaque::broker {

pressure_episodes::~pressure_episodes() { stop(); }

bool pressure_episodes::press() noexcept {
    assert_current();
    if (stopped_) return false;
    // Inside the quiet it continues the episode.
    static_cast<void>(quiet_entry_.cancel());
    const bool begins = !open_;
    if (begins) open_ = pressure_episode{.began = deadlines_.now()};
    ++open_->refusals;
    // It stands again: the episode lasts until its next clear.
    open_->cleared.reset();
    if (!holding_) {
        holding_ = true;
        report(true);
    }
    return begins;
}

void pressure_episodes::clear() noexcept {
    assert_current();
    if (stopped_ || !holding_) return;
    holding_ = false;
    report(false);
    if (!open_) return;
    const auto now = deadlines_.now();
    ++open_->clears;
    open_->cleared = now;
    arm_quiet(now);
}

void pressure_episodes::stop() noexcept {
    if (stopped_) return;
    stopped_ = true;
    static_cast<void>(quiet_entry_.cancel());
    if (open_) end("stop");
}

// Armed only by a clear inside an episode, and cancelled by whatever presses
// and by the stop: when it ends, an episode is open and nothing holds it.
void pressure_episodes::quiet_ended(runtime::wheel_entry& entry) noexcept {
    static_cast<quiet_timer&>(entry).episodes->end("quiet");
}

void pressure_episodes::report(bool held) noexcept {
    if (readiness_ != nullptr && *readiness_)
        (*readiness_)(reason_, held, held ? devices_ : 0);
}

void pressure_episodes::arm_quiet(runtime::monotonic_time now) noexcept {
    static_cast<void>(quiet_entry_.cancel());
    const auto until = now.checked_add(
      runtime::duration_of(storage_pressure_quiet));
    if (
      !until
      || deadlines_.arm(
           quiet_entry_, *until, runtime::deadline_wheel::precision::exact)
           == runtime::deadline_wheel::insertion::due)
        end("quiet");
}

void pressure_episodes::end(const char* why) noexcept {
    const auto ended = *open_;
    open_.reset();
    const auto until = ended.cleared.value_or(deadlines_.now());
    const auto length = until.checked_elapsed_since(ended.began);
    ended_(ended, length ? length->nanoseconds() / 1'000'000 : 0, why);
}

} // namespace kwaque::broker
