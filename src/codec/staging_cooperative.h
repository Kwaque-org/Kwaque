#pragma once

#include "src/base/units.h"
#include "src/bytes/fragmented_buffer.h"
#include "src/codec/cooperative.h"
#include "src/codec/error.h"
#include "src/codec/integer.h"
#include "src/codec/limits.h"

#include <seastar/core/future.hh>

namespace kwaque::codec {

// Both inputs transfer into the coroutine before its first suspension. If the
// coroutine frame cannot be allocated, the caller retains them. The two input
// objects must be distinct.
[[nodiscard]] seastar::future<result<bytes::fragmented_buffer>>
assemble_buffer_cooperatively(
  bytes::fragmented_buffer&& prefix,
  bytes::fragmented_buffer&& payload,
  cooperative_work& work,
  byte_count logical_cap,
  operation_usage other_live,
  byte_count parent_remaining,
  bytes::allocation_charge_fn charge,
  field_context context = {});

// The same consuming contract for a fixed prefix, payload and suffix. All
// three objects must be distinct.
[[nodiscard]] seastar::future<result<bytes::fragmented_buffer>>
assemble_buffer_cooperatively(
  bytes::fragmented_buffer&& prefix,
  bytes::fragmented_buffer&& payload,
  bytes::fragmented_buffer&& suffix,
  cooperative_work& work,
  byte_count logical_cap,
  operation_usage other_live,
  byte_count parent_remaining,
  bytes::allocation_charge_fn charge,
  field_context context = {});

// The consuming contract is the same.
[[nodiscard]] seastar::future<result<bytes::fragmented_buffer>>
assemble_buffer_cooperatively(
  bytes::fragmented_buffer&& header,
  bytes::fragmented_buffer&& fixed,
  bytes::fragmented_buffer&& payload,
  bytes::fragmented_buffer&& suffix,
  cooperative_work& work,
  byte_count logical_cap,
  operation_usage other_live,
  byte_count parent_remaining,
  bytes::allocation_charge_fn charge,
  field_context context = {});

} // namespace kwaque::codec
