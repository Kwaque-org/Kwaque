#pragma once

#include <cstdint>

namespace kwaque::storage::testing {
// A case's own seeded stream of draws (splitmix64): the same draws on every
// platform, as the determinism check requires of a test, which may not use a
// standard engine.
class seeded_stream final {
public:
    explicit seeded_stream(std::uint64_t seed) noexcept
      : state_(seed) {}
    [[nodiscard]] std::uint64_t next() noexcept {
        state_ += 0x9e3779b97f4a7c15ULL;
        auto z = state_;
        z = (z ^ (z >> 30U)) * 0xbf58476d1ce4e5b9ULL;
        z = (z ^ (z >> 27U)) * 0x94d049bb133111ebULL;
        return z ^ (z >> 31U);
    }
    // Uniform in [0, bound) but for the modulo's bias, which no case's
    // bound makes matter.
    [[nodiscard]] std::uint64_t uniform(std::uint64_t bound) noexcept {
        return next() % bound;
    }

private:
    std::uint64_t state_;
};
} // namespace kwaque::storage::testing
