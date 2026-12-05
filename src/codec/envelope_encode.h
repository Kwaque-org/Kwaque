#pragma once

#include "src/base/units.h"
#include "src/bytes/fragmented_buffer.h"
#include "src/codec/cooperative.h"
#include "src/codec/envelope.h"
#include "src/codec/error.h"
#include "src/codec/format_registry.h"
#include "src/codec/integer.h"
#include "src/codec/limits.h"

#include <seastar/core/future.hh>

namespace kwaque::codec {

// Wrap an already encoded body in the current extension-free envelope. The
// body moves into this coroutine before its first suspension or validation;
// subsequent rejection/exception/abort consumes the donor. Only complete
// immutable output escapes.
[[nodiscard]] seastar::future<result<bytes::fragmented_buffer>> encode_envelope(
  bytes::fragmented_buffer&& body,
  format_family family,
  cooperative_work& work,
  envelope_extent_limits owner_limits,
  operation_usage other_live,
  byte_count parent_remaining,
  bytes::allocation_charge_fn charge,
  field_context context = {});

} // namespace kwaque::codec
