#pragma once

#include "src/base/readiness.h"
#include "src/runtime/deadline_wheel.h"
#include "src/runtime/deadlines.h"
#include "src/runtime/shard_affinity.h"
#include "src/runtime/time.h"

#include <seastar/util/noncopyable_function.hh>

#include <chrono>
#include <cstdint>
#include <optional>
#include <utility>

namespace kwaque::broker {

// Holds or releases a readiness reason for the devices named, on the calling
// shard: the readiness owner's reporter, as the broker composes it.
using readiness_hook = seastar::noncopyable_function<void(
  readiness_reason, bool held, readiness_devices devices) noexcept>;

// An episode merges what presses no further apart than this after it cleared:
// one start line and one end line however often it holds and clears inside it.
inline constexpr std::chrono::seconds storage_pressure_quiet{10};

struct pressure_episode final {
    runtime::monotonic_time began;
    // When it last cleared, if it has.
    std::optional<runtime::monotonic_time> cleared;
    std::uint64_t refusals{0};
    std::uint64_t clears{0};
};

// One kind of pressure on one shard. While it presses it holds a readiness
// reason for its devices; and it is told as episodes, each of which ends 10 s
// after it last cleared with nothing since (one entry on the shard's deadline
// wheel), or with the stop.
class pressure_episodes final : public runtime::shard_affine {
public:
    // Told an episode that ended, how long it was, and why it ended.
    using ending = seastar::noncopyable_function<void(
      const pressure_episode&,
      std::uint64_t length_ms,
      const char* why) noexcept>;

    // `readiness` outlives this.
    pressure_episodes(
      const readiness_hook* readiness,
      runtime::deadlines_handle deadlines,
      readiness_reason reason,
      readiness_devices devices,
      ending ended) noexcept
      : readiness_(readiness)
      , deadlines_(deadlines)
      , reason_(reason)
      , devices_(devices)
      , ended_(std::move(ended)) {}
    pressure_episodes(const pressure_episodes&) = delete;
    pressure_episodes& operator=(const pressure_episodes&) = delete;
    ~pressure_episodes();

    // It presses, for the first time or again. Whether an episode begins.
    [[nodiscard]] bool press() noexcept;
    void clear() noexcept;
    // Ends what is open. Nothing more is told.
    void stop() noexcept;

    [[nodiscard]] const std::optional<pressure_episode>& open() const noexcept {
        return open_;
    }
    [[nodiscard]] bool stopped() const noexcept { return stopped_; }

private:
    struct quiet_timer final : runtime::wheel_entry {
        explicit quiet_timer(pressure_episodes& owner) noexcept
          : wheel_entry(&quiet_ended)
          , episodes(&owner) {}
        pressure_episodes* episodes;
    };
    static void quiet_ended(runtime::wheel_entry& entry) noexcept;

    void report(bool held) noexcept;
    void arm_quiet(runtime::monotonic_time now) noexcept;
    void end(const char* why) noexcept;

    const readiness_hook* readiness_;
    runtime::deadlines_handle deadlines_;
    readiness_reason reason_;
    readiness_devices devices_;
    ending ended_;
    bool holding_{false};
    bool stopped_{false};
    std::optional<pressure_episode> open_;
    quiet_timer quiet_entry_{*this};
};

} // namespace kwaque::broker
