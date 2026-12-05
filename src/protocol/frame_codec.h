#pragma once

#include "src/bytes/fragmented_buffer.h"
#include "src/bytes/fragmented_buffer_parser.h"
#include "src/codec/cooperative.h"
#include "src/codec/integer.h"
#include "src/codec/transaction.h"
#include "src/protocol/frame.h"

#include <array>
#include <cstddef>
#include <cstdint>
#include <variant>

namespace kwaque::protocol {

inline constexpr std::size_t frame_prefix_bytes = 48;
inline constexpr std::size_t frame_header_crc_offset = 40;
inline constexpr std::size_t frame_payload_crc_offset = 44;
using encoded_frame_prefix = std::array<char, frame_prefix_bytes>;
// Includes local initialization/copy/scalar work and one fragment per octet.
inline constexpr byte_count frame_prefix_work_bytes{4 * frame_prefix_bytes};
inline constexpr item_count frame_prefix_work_items{2 * frame_prefix_bytes};

enum class frame_field : std::uint16_t {
    magic = 1,
    protocol_version = 2,
    kind = 3,
    header_bytes = 4,
    flags = 5,
    payload_bytes = 6,
    stream = 7,
    correlation = 8,
    sequence = 9,
    header_crc32c = 10,
    payload_crc32c = 11,
    encoded_bytes = 12,
};

// Extracted scalar bytes only: no integrity, kind/profile, stream or payload
// assertion follows from this value. In particular kind remains a raw integer.
struct unverified_frame_prefix final {
    std::uint16_t protocol_version;
    std::uint16_t kind;
    std::uint16_t header_bytes;
    std::uint16_t flags;
    std::uint32_t payload_bytes;
    std::uint64_t stream;
    std::uint64_t correlation;
    std::uint64_t sequence;
    std::uint32_t header_crc32c;
    std::uint32_t payload_crc32c;

    [[nodiscard]] constexpr byte_count encoded_bytes() const noexcept {
        return byte_count{
          static_cast<std::uint64_t>(header_bytes) + payload_bytes};
    }
    bool operator==(const unverified_frame_prefix&) const noexcept = default;
};

// Independent logical ceilings, intersected with policy. Zero is a real zero
// allowance. A raw payload includes its complete inner batch envelope.
struct frame_extent_limits final {
    byte_count max_payload_bytes;
    byte_count max_encoded_bytes;
};

struct frame_prefix_fields final {
    frame_metadata metadata;
    byte_count payload_bytes;
    std::uint32_t header_crc32c;
    std::uint32_t payload_crc32c;
};

// Descriptive header result, not a reusable validation capability. Payload
// availability, checksum, grammar and expected context are not established.
struct frame_header final {
    frame_metadata metadata;
    byte_count header_bytes;
    byte_count payload_bytes;
    std::uint32_t header_crc32c;
    std::uint32_t payload_crc32c;

    bool operator==(const frame_header&) const noexcept = default;
};

// An owning framing handoff, not an accepted batch/control message. Its owner
// must retain input backing reservations until all resulting aliases die.
struct framed_payload final {
    frame_header header;
    bytes::fragmented_buffer payload;
    codec::decode_budget remaining;
};

// Additional bytes needed to reach the next check boundary, always positive.
// Empty open input needs a prefix; it does not establish transport EOF.
struct need_more final {
    byte_count additional_bytes;
    bool operator==(const need_more&) const noexcept = default;
};

template<typename T>
using frame_read_result = codec::result<std::variant<need_more, T>>;

// Decode exactly one frame under one caller mark. On success, consume H+P bytes
// and return an owning payload with header/payload integrity checked, but no
// nested grammar or authorization asserted. Errors, need_more, exceptions and
// observed cancellation restore the entry cursor and marks.
//
// Open input reports 48-N, H-N or H+P-N at the next check boundary;
// complete-parent shortage is malformed. Retry on a longer immutable snapshot
// only after the prior call ends; no state is retained between calls.
//
// Reserve this parser's input ONCE with reserve_decode_input; memory is the
// residual after native CRC/frame/callback/other live costs. Parent/work/abort
// remain alive, unmoved and exclusive through completion.
[[nodiscard]] seastar::future<frame_read_result<framed_payload>> decode_frame(
  bytes::fragmented_buffer_parser& input,
  frame_extent_limits owner_limits,
  codec::decode_budget memory,
  codec::cooperative_work& work,
  codec::field_context context = {},
  codec::input_boundary boundary = codec::input_boundary::open);

// Fixed inline extraction, without marks, shares or allocation. Open shortage
// is truncated_data; complete shortage is malformed_data.
[[nodiscard]] codec::result<unverified_frame_prefix> peek_frame_prefix(
  const bytes::fragmented_buffer_parser& input,
  const codec::limits& policy,
  frame_extent_limits owner_limits,
  codec::field_context context = {},
  codec::input_boundary boundary = codec::input_boundary::open);

// Inline, extension-free v1 bytes; supplied CRCs are not verified here. Invalid
// kinds or stream combinations are caller errors.
[[nodiscard]] codec::result<encoded_frame_prefix> encode_frame_prefix(
  frame_prefix_fields fields,
  const codec::limits& policy,
  frame_extent_limits owner_limits,
  codec::field_context context = {});

// Raw integrity only, over an exact admitted header alias: checks all bytes
// with 40..43 zeroed. Header, work and abort source stay
// alive/unmoved/exclusive until completion.
[[nodiscard]] seastar::future<codec::result<void>> verify_frame_header_crc(
  const bytes::fragmented_buffer& header,
  codec::cooperative_work& work,
  codec::field_context context = {});
void verify_frame_header_crc(
  const bytes::fragmented_buffer&&,
  codec::cooperative_work&,
  codec::field_context = {}) = delete;

// Verify one complete bounded header, including kind/profile/stream and TLVs,
// without inspecting payload bytes. Restores position/marks on success too and
// requires one free caller mark. reserve_decode_input must have admitted this
// parent ONCE; only temporary header aliases are charged here.
[[nodiscard]] seastar::future<codec::result<frame_header>> inspect_frame_header(
  bytes::fragmented_buffer_parser& input,
  frame_extent_limits owner_limits,
  codec::decode_budget memory,
  codec::cooperative_work& work,
  codec::field_context context = {},
  codec::input_boundary boundary = codec::input_boundary::open);

// Consumes payload before the first await, including on rejection, exception
// and abort. Publishes immutable output only after joined cleanup and final
// polling; does not validate nested payload grammar. other_live and
// parent_remaining exclude this payload and new framing staging.
[[nodiscard]] seastar::future<codec::result<bytes::fragmented_buffer>>
encode_frame(
  bytes::fragmented_buffer&& payload,
  frame_metadata metadata,
  codec::cooperative_work& work,
  frame_extent_limits owner_limits,
  codec::operation_usage other_live,
  byte_count parent_remaining,
  bytes::allocation_charge_fn charge,
  codec::field_context context = {});

} // namespace kwaque::protocol
