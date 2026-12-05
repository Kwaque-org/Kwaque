#pragma once

#include "src/base/units.h"
#include "src/bytes/fragmented_buffer_parser.h"
#include "src/codec/cooperative.h"
#include "src/codec/error.h"
#include "src/codec/integer.h"

#include <seastar/core/future.hh>

#include <cstddef>
#include <cstdint>

namespace kwaque::codec {

inline constexpr std::size_t header_extension_prefix_bytes = 8;
// Includes inline initialization/copy/read work and the worst-case visit count
// when each prefix octet occupies its own fragment.
inline constexpr byte_count header_extension_prefix_work_bytes{32};
inline constexpr item_count header_extension_prefix_work_items{16};

enum class header_extension_field : std::uint16_t {
    region = 32,
    count = 33,
    tag = 34,
    flags = 35,
    value_length = 36,
    value = 37,
};

// Scan only after the enclosing header's integrity has been checked, with the
// parser positioned at its extension region. This helper acquires, commits and
// rolls back NO marks; failure may leave speculative advancement. Only unknown
// optional tags are accepted, and their values are skipped without copying.
[[nodiscard]] seastar::future<result<item_count>>
scan_header_extensions_in_transaction(
  bytes::fragmented_buffer_parser& input,
  byte_count extension_bytes,
  byte_count fixed_header_bytes,
  cooperative_work& work,
  field_context context = {});

} // namespace kwaque::codec
