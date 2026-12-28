#pragma once

#include "src/base/readiness.h"
#include "src/broker/pressure_episodes.h"
#include "src/runtime/deadlines.h"
#include "src/runtime/shard_affinity.h"

#include <cstdint>
#include <optional>

namespace kwaque::storage {
struct local_retention_pressure;
struct sealed_places_pressure;
} // namespace kwaque::storage

namespace kwaque::broker {

// One shard's storage pressure as its engine tells it. A refusal at the
// retained-WAL limit holds `wal_ceiling` for the shard's WAL device until the
// pressure clears; the refusals form one episode, logged once as it begins
// and once it ends, 10 s after the pressure last cleared with no refusal
// since (one entry on the shard's deadline wheel). Seals waiting for a place
// among the sealed a restart names are logged once raised and once ended;
// they hold no reason, as the WAL ceiling they lead to withdraws readiness.
class storage_pressure final : public runtime::shard_affine {
public:
    using episode = pressure_episode;

    // `readiness` outlives this; `wal` names the shard's WAL device.
    storage_pressure(
      const readiness_hook* readiness,
      runtime::deadlines_handle deadlines,
      std::uint32_t shard,
      readiness_devices wal) noexcept;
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
        return episodes_.open();
    }

private:
    std::uint32_t shard_;
    pressure_episodes episodes_;
    bool places_pressed_{false};
};

} // namespace kwaque::broker
