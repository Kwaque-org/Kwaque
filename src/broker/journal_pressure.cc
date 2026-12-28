#include "src/broker/journal_pressure.h"

#include "src/base/logging.h"
#include "src/runtime/time.h"

#include <new>
#include <string>
#include <utility>

namespace kwaque::broker {

journal_pressure::journal_pressure(
  const readiness_hook* readiness,
  runtime::deadlines_handle deadlines,
  std::uint32_t shard,
  readiness_devices control,
  holding what) noexcept
  : deadlines_(deadlines)
  , shard_(shard)
  , what_(std::move(what))
  , episodes_(
      readiness,
      deadlines,
      readiness_reason::journal_ceiling,
      control,
      [shard](
        const pressure_episode& ended,
        std::uint64_t length_ms,
        const char* why) noexcept {
          log::broker().info(
            "metadata journal ceiling ended shard={} length_ms={} waits={} "
            "clears={} by={}",
            shard,
            length_ms,
            ended.refusals,
            ended.clears,
            why);
      }) {}

journal_pressure::~journal_pressure() { stop(); }

void journal_pressure::held_back(bool now) noexcept {
    assert_current();
    if (episodes_.stopped()) return;
    static_cast<void>(waited_.cancel());
    if (!now) return episodes_.clear();
    const auto until = deadlines_.now().checked_add(
      runtime::duration_of(journal_ceiling_after));
    if (
      !until
      || deadlines_.arm(
           waited_, *until, runtime::deadline_wheel::precision::exact)
           == runtime::deadline_wheel::insertion::due)
        press();
}

void journal_pressure::press() noexcept {
    if (!episodes_.press()) return;
    std::string what;
    try {
        what = what_();
    } catch (const std::bad_alloc&) {
        // The line says less.
    }
    log::broker().warn(
      "metadata journal ceiling shard={}{}: commands wait until one of its "
      "files, or the memory of its groups' logs, is given back",
      shard_,
      what);
}

void journal_pressure::stop() noexcept {
    static_cast<void>(waited_.cancel());
    episodes_.stop();
}

} // namespace kwaque::broker
