#pragma once

#include "src/base/readiness.h"
#include "src/broker/pressure_episodes.h"
#include "src/runtime/deadline_wheel.h"
#include "src/runtime/deadlines.h"
#include "src/runtime/shard_affinity.h"

#include <seastar/util/noncopyable_function.hh>

#include <chrono>
#include <cstdint>
#include <optional>
#include <string>

namespace kwaque::broker {

// How long commands wait for room in the metadata journal before it is told: a
// file that is being given back is a matter of milliseconds, and a readiness
// that was withdrawn stays away for ten seconds.
inline constexpr std::chrono::seconds journal_ceiling_after{1};

// One shard's metadata journal at its ceiling: for a second there has been no
// room for a command that was made, in its files or in the memory of its
// groups' histories. Held as `journal_ceiling` for the control device until
// there is some again, and told as episodes, a line for the start of each and
// one for its end.
class journal_pressure final : public runtime::shard_affine {
public:
    // What the line says of the journal beside its shard; empty, or it begins
    // with a space.
    using holding = seastar::noncopyable_function<std::string()>;

    // `readiness` outlives this; `control` names the control device.
    journal_pressure(
      const readiness_hook* readiness,
      runtime::deadlines_handle deadlines,
      std::uint32_t shard,
      readiness_devices control,
      holding what) noexcept;
    journal_pressure(const journal_pressure&) = delete;
    journal_pressure& operator=(const journal_pressure&) = delete;
    ~journal_pressure();

    // The journal's own word for it: whether it has no room for a command.
    void held_back(bool now) noexcept;

    // Ends what is open. Nothing more is told.
    void stop() noexcept;

    [[nodiscard]] const std::optional<pressure_episode>& open() const noexcept {
        return episodes_.open();
    }

private:
    struct wait_timer final : runtime::wheel_entry {
        explicit wait_timer(journal_pressure& owner) noexcept
          : wheel_entry([](runtime::wheel_entry& entry) noexcept {
              static_cast<wait_timer&>(entry).pressure->press();
          })
          , pressure(&owner) {}
        journal_pressure* pressure;
    };
    void press() noexcept;

    runtime::deadlines_handle deadlines_;
    std::uint32_t shard_;
    holding what_;
    pressure_episodes episodes_;
    wait_timer waited_{*this};
};

} // namespace kwaque::broker
