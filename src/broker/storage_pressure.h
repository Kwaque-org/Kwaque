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

namespace kwaque::storage {
struct local_retention_pressure;
struct sealed_places_pressure;
} // namespace kwaque::storage

namespace kwaque::broker {

// Holds or releases a readiness reason for the devices named, on the calling
// shard: the readiness owner's reporter, as the broker composes it.
using readiness_hook = seastar::noncopyable_function<void(
  readiness_reason, bool held, readiness_devices devices) noexcept>;

// A WAL-ceiling episode merges refusals no further apart than this after the
// pressure cleared: one start line and one end line however often the ceiling
// holds and clears inside it.
inline constexpr std::chrono::seconds storage_pressure_quiet{10};

// One shard's storage pressure as its engine tells it. A refusal at the
// retained-WAL limit holds `wal_ceiling` for the shard's WAL device until the
// pressure clears; the refusals form one episode, logged once as it begins
// and once it ends, 10 s after the pressure last cleared with no refusal
// since (one entry on the shard's deadline wheel). Seals waiting for a place
// among the sealed a restart names are logged once raised and once ended;
// they hold no reason, as the WAL ceiling they lead to withdraws readiness.
class storage_pressure final : public runtime::shard_affine {
public:
    struct episode final {
        runtime::monotonic_time began;
        // When the pressure last cleared, if it has.
        std::optional<runtime::monotonic_time> cleared;
        std::uint64_t refusals{0};
        std::uint64_t clears{0};
    };

    // `readiness` outlives this; `wal` names the shard's WAL device.
    storage_pressure(
      const readiness_hook* readiness,
      runtime::deadlines_handle deadlines,
      std::uint32_t shard,
      readiness_devices wal) noexcept
      : readiness_(readiness)
      , deadlines_(deadlines)
      , shard_(shard)
      , wal_(wal) {}
    storage_pressure(const storage_pressure&) = delete;
    storage_pressure& operator=(const storage_pressure&) = delete;
    ~storage_pressure();

    // The engine's pressure sink. `aside` is the configured index of the
    // device the refusal names, when a start set it aside.
    void ceiling(
      const storage::local_retention_pressure& told,
      std::optional<std::uint32_t> aside) noexcept;

    // The engine's places sink.
    void places(const storage::sealed_places_pressure& told) noexcept;

    // Ends what is open: its quiet entry, and the episode, logged as ended
    // by the stop. Nothing more is told.
    void stop() noexcept;

    [[nodiscard]] const std::optional<episode>& open() const noexcept {
        return open_;
    }

private:
    struct quiet_timer final : runtime::wheel_entry {
        explicit quiet_timer(storage_pressure& owner) noexcept
          : wheel_entry(&quiet_ended)
          , pressure(&owner) {}
        storage_pressure* pressure;
    };
    static void quiet_ended(runtime::wheel_entry& entry) noexcept;

    void report(bool held) noexcept;
    void arm_quiet(runtime::monotonic_time now) noexcept;
    void end_episode(const char* why) noexcept;

    const readiness_hook* readiness_;
    runtime::deadlines_handle deadlines_;
    std::uint32_t shard_;
    readiness_devices wal_;
    bool holding_{false};
    bool places_pressed_{false};
    bool stopped_{false};
    std::optional<episode> open_;
    quiet_timer quiet_entry_{*this};
};

} // namespace kwaque::broker
