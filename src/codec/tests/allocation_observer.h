#pragma once

#include <cstdint>

namespace kwaque::codec::testing {

// Test-only observation of new native allocations on the calling reactor;
// owners that predate begin() are excluded. Classification needs
// allocation-failure injection compiled in. Live/peak values are conservative
// upper bounds: a free that bypasses link wrapping keeps its charge until
// pointer reuse proves release.
struct allocation_observation final {
    bool observed{false};
    bool complete{false};
    std::uint64_t allocations{0};
    std::uint64_t frees{0};
    std::uint64_t peak_upper_bound{0};
    std::uint64_t live_upper_bound{0};
    std::uint64_t critical_peak_upper_bound{0};
    std::uint64_t largest_allocation{0};
    std::uint64_t native_allocations{0};
    std::uint64_t native_frees{0};
};

// Only one interval on one reactor may use the static workspace. Observation
// allocates nothing; overflow or missed native allocations make the result
// incomplete.
void begin_allocation_observation() noexcept;
[[nodiscard]] allocation_observation end_allocation_observation() noexcept;

} // namespace kwaque::codec::testing
