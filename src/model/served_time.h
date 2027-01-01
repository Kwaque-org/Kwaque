#pragma once

#include "src/runtime/time.h"

#include <compare>
#include <cstdint>
#include <optional>

namespace kwaque::model {

// How long the shard that keeps a metadata group has served, in nanoseconds
// since its store was made. It stands still while the broker is down and no
// clock's date moves it, so an age counted in it is never more than what
// passed; times of two groups are not compared. A command's is at least one.
class served_time final {
public:
    using rep = std::uint64_t;

    constexpr served_time() noexcept = default;
    constexpr explicit served_time(rep nanoseconds) noexcept
      : nanoseconds_(nanoseconds) {}

    [[nodiscard]] constexpr rep nanoseconds() const noexcept {
        return nanoseconds_;
    }
    [[nodiscard]] constexpr bool is_valid() const noexcept {
        return nanoseconds_ != 0;
    }

    [[nodiscard]] constexpr std::optional<served_time>
    checked_add(runtime::monotonic_duration duration) const noexcept {
        const auto sum = runtime::monotonic_duration{nanoseconds_}.checked_add(
          duration);
        if (!sum) return std::nullopt;
        return served_time{sum->nanoseconds()};
    }

    auto operator<=>(const served_time&) const = default;

private:
    rep nanoseconds_{0};
};

} // namespace kwaque::model
