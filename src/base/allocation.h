#ifndef KWAQUE_SRC_BASE_ALLOCATION_H_
#define KWAQUE_SRC_BASE_ALLOCATION_H_

#include "src/base/units.h"

#include <cstddef>

namespace kwaque {

// Reactor-owned data is split before it reaches this size so ordinary runtime
// work never depends on a large contiguous allocation succeeding after startup.
inline constexpr std::size_t maximum_contiguous_allocation_bytes{128_KiB};
// The most any charge profile adds to one allocation's bytes: the debug and
// sanitizer builds' system allocator is charged bit_ceil(bytes + 32). A piece
// made to stay one allocation in every profile holds at most
// maximum_contiguous_allocation_bytes less this.
inline constexpr std::size_t maximum_allocation_overhead_bytes{32};

} // namespace kwaque

#endif // KWAQUE_SRC_BASE_ALLOCATION_H_
