#ifndef KWAQUE_SRC_BASE_READINESS_H_
#define KWAQUE_SRC_BASE_READINESS_H_

#include <array>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <string_view>

namespace kwaque {

// Why a started broker withdraws its readiness while it keeps running. Each
// reason is one bit of a set; reasons are appended and never renumbered.
enum class readiness_reason : std::uint8_t {
    // A WAL rotation was refused at the WAL's ceiling.
    wal_ceiling = 1U << 0U,
    // A device has no space for new appends.
    no_space = 1U << 1U,
    // Commands wait until the metadata journal gives back a file, or memory of
    // its groups' logs.
    journal_ceiling = 1U << 2U,
};

using readiness_reasons = std::uint8_t;

// The storage devices a reason is held for, by their index in the configured
// device list: one bit each, so as many devices as the type has bits.
using readiness_devices = std::uint8_t;
inline constexpr std::size_t readiness_device_count{
  std::numeric_limits<readiness_devices>::digits};

// A reason stays published this long after the last shard released it, so
// readiness is withdrawn at once and restored only after one default probe
// period with no reason held.
inline constexpr std::chrono::seconds readiness_restore_delay{10};

inline constexpr std::array readiness_reason_values{
  readiness_reason::wal_ceiling,
  readiness_reason::no_space,
  readiness_reason::journal_ceiling,
};

[[nodiscard]] constexpr readiness_reasons
readiness_bit(readiness_reason reason) noexcept {
    return static_cast<readiness_reasons>(reason);
}

[[nodiscard]] constexpr std::string_view
readiness_reason_name(readiness_reason reason) noexcept {
    switch (reason) {
    case readiness_reason::wal_ceiling:
        return "wal_ceiling";
    case readiness_reason::no_space:
        return "no_space";
    case readiness_reason::journal_ceiling:
        return "journal_ceiling";
    }
    return {};
}

[[nodiscard]] consteval bool readiness_reasons_are_valid() {
    readiness_reasons seen = 0;
    for (const auto reason : readiness_reason_values) {
        const auto bit = readiness_bit(reason);
        if (
          bit == 0 || (bit & (bit - 1U)) != 0 || (seen & bit) != 0
          || readiness_reason_name(reason).empty()) {
            return false;
        }
        seen |= bit;
    }
    return true;
}

static_assert(readiness_reasons_are_valid());

} // namespace kwaque

#endif // KWAQUE_SRC_BASE_READINESS_H_
