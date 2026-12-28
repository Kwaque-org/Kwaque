#include "src/broker/storage_pressure.h"

#include "src/base/logging.h"
#include "src/broker/storage_actions.h"
#include "src/storage/local_append.h"
#include "src/storage/segment_lifecycle.h"

#include <cstdint>
#include <optional>

namespace kwaque::broker {

storage_pressure::storage_pressure(
  const readiness_hook* readiness,
  runtime::deadlines_handle deadlines,
  std::uint32_t shard,
  readiness_devices wal) noexcept
  : shard_(shard)
  , episodes_(
      readiness,
      deadlines,
      readiness_reason::wal_ceiling,
      wal,
      [shard](
        const pressure_episode& ended,
        std::uint64_t length_ms,
        const char* why) noexcept {
          log::broker().info(
            "storage wal ceiling ended shard={} length_ms={} refusals={} "
            "clears={} by={}",
            shard,
            length_ms,
            ended.refusals,
            ended.clears,
            why);
      }) {}

storage_pressure::~storage_pressure() { stop(); }

void storage_pressure::ceiling(
  const storage::local_retention_pressure& told,
  std::optional<std::uint32_t> aside) noexcept {
    assert_current();
    if (told.cleared) return episodes_.clear();
    if (!episodes_.press()) return;
    try {
        log::broker().warn(
          "storage wal ceiling shard={} {}",
          shard_,
          describe_retention(told, aside));
    } catch (...) {
    }
}

void storage_pressure::places(
  const storage::sealed_places_pressure& told) noexcept {
    assert_current();
    if (episodes_.stopped()) return;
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

void storage_pressure::stop() noexcept { episodes_.stop(); }

} // namespace kwaque::broker
