#pragma once

#include "src/bytes/fragmented_buffer.h"
#include "src/codec/cooperative.h"
#include "src/codec/xxh3.h"

namespace kwaque::codec {

// Input transfers on every path. work and its abort source must remain alive
// and exclusively used until completion.
[[nodiscard]] seastar::future<result<content_digest>> xxh3_128_cooperatively(
  bytes::fragmented_buffer input,
  cooperative_work& work,
  error anchor = error{errc::success});

} // namespace kwaque::codec
