#pragma once

#include "src/bytes/fragmented_buffer.h"
#include "src/codec/cooperative.h"
#include "src/codec/error.h"
#include "src/codec/integer.h"

#include <seastar/core/future.hh>

namespace kwaque::codec {

// Verify only the raw header checksum. It hashes all raw bytes with positions
// 28..31 replaced by four zero bytes, including the stored body CRC and unknown
// extensions. context.origin is the first header byte.
[[nodiscard]] seastar::future<result<void>> verify_envelope_header_crc(
  const bytes::fragmented_buffer& header,
  cooperative_work& work,
  field_context context = {});

void verify_envelope_header_crc(
  const bytes::fragmented_buffer&&,
  cooperative_work&,
  field_context = {}) = delete;

} // namespace kwaque::codec
