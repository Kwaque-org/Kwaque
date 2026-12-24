#include "src/broker/storage_pressure.h"

#include "src/base/logging.h"
#include "src/broker/storage_actions.h"
#include "src/storage/local_append.h"
#include "src/storage/segment_lifecycle.h"

#include <cstdint>
#include <optional>

namespace kwaque::broker {

storage_pressure::~storage_pressure() { stop(); }

void storage_pressure::ceiling(
  const storage::local_retention_pressure& told,
  std::optional<std::uint32_t> aside) noexcept {
    assert_current();
    if (stopped_) return;
    const auto now = deadlines_.now();
    if (told.cleared) {
        if (!holding_) return;
        holding_ = false;
        report(false);
        if (open_) {
            ++open_->clears;
            open_->cleared = now;
            arm_quiet(now);
        }
        return;
    }
    // A refusal inside the quiet continues the episode.
    static_cast<void>(quiet_entry_.cancel());
    if (!open_) {
        open_ = episode{.began = now};
        try {
            log::broker().warn(
              "storage wal ceiling shard={} {}",
              shard_,
              describe_retention(told, aside));
        } catch (...) {
        }
    }
    ++open_->refusals;
    // The pressure stands again: the episode lasts until its next clear.
    open_->cleared.reset();
    if (!holding_) {
        holding_ = true;
        report(true);
    }
}

void storage_pressure::places(
  const storage::sealed_places_pressure& told) noexcept {
    assert_current();
    if (stopped_) return;
    const bool pressed = told.waiting != 0;
    if (pressed == places_pressed_) return;
    places_pressed_ = pressed;
    if (pressed) {
        log::broker().warn(
          "storage seals wait for places shard={} waiting={} places={}",
          shard_,
          told.waiting,
          told.places);
    } else {
        log::broker().info(
          "storage seals no longer wait for places shard={}", shard_);
    }
}

void storage_pressure::stop() noexcept {
    if (stopped_) return;
    stopped_ = true;
    static_cast<void>(quiet_entry_.cancel());
    if (open_) end_episode("stop");
}

// Armed only by a clear inside an episode, and cancelled by every refusal
// and by the stop: when it ends, an episode is open and nothing holds it.
void storage_pressure::quiet_ended(runtime::wheel_entry& entry) noexcept {
    static_cast<quiet_timer&>(entry).pressure->end_episode("quiet");
}

void storage_pressure::report(bool held) noexcept {
    if (readiness_ != nullptr && *readiness_)
        (*readiness_)(readiness_reason::wal_ceiling, held, held ? wal_ : 0);
}

void storage_pressure::arm_quiet(runtime::monotonic_time now) noexcept {
    static_cast<void>(quiet_entry_.cancel());
    const auto until = now.checked_add(
      runtime::duration_of(storage_pressure_quiet));
    if (
      !until
      || deadlines_.arm(
           quiet_entry_, *until, runtime::deadline_wheel::precision::exact)
           == runtime::deadline_wheel::insertion::due)
        end_episode("quiet");
}

void storage_pressure::end_episode(const char* why) noexcept {
    const auto ended = *open_;
    open_.reset();
    const auto until = ended.cleared.value_or(deadlines_.now());
    const auto length = until.checked_elapsed_since(ended.began);
    log::broker().info(
      "storage wal ceiling ended shard={} length_ms={} refusals={} clears={} "
      "by={}",
      shard_,
      length ? length->nanoseconds() / 1'000'000 : 0,
      ended.refusals,
      ended.clears,
      why);
}

} // namespace kwaque::broker
