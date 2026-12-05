#pragma once

#include "src/base/units.h"

namespace kwaque::codec::testing {

// Shared by the complete-owner benchmarks and their native memory probe; not a
// production allocator profile.
inline constexpr byte_count execution_reservation{1_MiB};

inline constexpr byte_count operation_budget{64_MiB};
inline constexpr byte_count residual{
  operation_budget.value() - execution_reservation.value()};

} // namespace kwaque::codec::testing
