#pragma once

#include "src/base/allocation.h"
#include "src/base/units.h"

#include <algorithm>
#include <bit>
#include <cstdint>
#include <limits>

namespace kwaque::bytes {
// What charge() answers in a build that links the system's allocator: the
// overhead every product piece made to stay one allocation leaves room for
// (maximum_allocation_overhead_bytes), and a power of two.
constexpr byte_count system_charge(byte_count request) noexcept {
    if (request.value() == 0) return {};
    if (request.value() > (std::uint64_t{1} << 62U))
        return byte_count{std::numeric_limits<std::uint64_t>::max()};
    return byte_count{std::bit_ceil(
      std::max(
        request.value() + kwaque::maximum_allocation_overhead_bytes,
        std::uint64_t{kwaque::maximum_allocation_overhead_bytes}))};
}

// What the allocator this build links serves for one request, as an upper
// bound: every workload budget charges with it. An aligned request is at least
// its alignment. The memory qualification tests compare it with
// malloc_usable_size at every size under each allocator profile.
constexpr byte_count charge(byte_count request) noexcept {
    if (request.value() == 0) return {};
    if (request.value() > (std::uint64_t{1} << 62U))
        return byte_count{std::numeric_limits<std::uint64_t>::max()};
#if defined(SEASTAR_DEFAULT_ALLOCATOR)
    return system_charge(request);
#else
    // The native allocator serves a small request from a pool of one of four
    // sizes a power of two, the largest of them that power, and a larger one
    // from a power of two of pages.
    const auto rounded = std::bit_ceil(
      std::max(request.value(), std::uint64_t{16}));
#if defined(KWAQUE_HEAP_PROFILING)
    // A heap-profiling build serves a small object it samples with the
    // pointer to its allocation site beside it: from the pool that holds the
    // object and eight bytes more, or from the next whole page where that
    // leaves no room. That is never more than twice the power of two that
    // serves it unsampled.
    constexpr std::uint64_t largest_small_object = 16384;
    if (request.value() <= largest_small_object)
        return byte_count{2U * rounded};
#endif
    return byte_count{rounded};
#endif
}

// Whether charge() models the native allocator.
inline constexpr bool native_charge_profile =
#if defined(SEASTAR_DEFAULT_ALLOCATOR)
  false;
#else
  true;
#endif
} // namespace kwaque::bytes
