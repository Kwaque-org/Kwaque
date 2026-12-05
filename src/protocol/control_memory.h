#pragma once

#include "src/bytes/fragmented_buffer.h"
#include "src/codec/integer.h"
#include "src/protocol/control_schema.h"

namespace kwaque::protocol::detail {

struct control_parse_cost final {
    byte_count generated_peak;
    byte_count input_copy;
    byte_count largest_allocation;
};

// An allocation-free upper bound for a FRESH, non-arena generated message and
// one exact contiguous input copy, including migration overlap and failed parse
// prefixes. Conditional on preflight enforcing this schema's limits, UTF-8 and
// depth. It neither parses, validates nor reserves: before native parsing the
// owner debits generated_peak and input_copy from its residual. charge is the
// caller's verified monotone, nonallocating served-capacity bound.
[[nodiscard]] codec::result<control_parse_cost> bound_control_parse(
  control_message,
  byte_count wire_bytes,
  const codec::limits&,
  bytes::allocation_charge_fn,
  codec::field_context = {}) noexcept;

} // namespace kwaque::protocol::detail
