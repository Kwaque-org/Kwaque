#pragma once

#include "src/base/units.h"
#include "src/codec/digest.h"
#include "src/codec/envelope.h"
#include "src/storage/format_context.h"
#include "src/storage/segment_format.h"

#include <cstdint>
#include <optional>
#include <utility>

namespace kwaque::storage {
class extent_verifier;
namespace detail {
class footer_codec;
}

inline constexpr byte_count durable_footer_fixed_bytes{216};
// A footer's body and its whole encoding are each at most 64 KiB, whatever the
// policy's page bound: what the writer plans and what it encodes take the same.
inline constexpr codec::envelope_extent_limits durable_footer_limits{
  byte_count{64_KiB}, byte_count{64_KiB}};

namespace detail {
// Whether every footer fits at `alignment`: one that ends a byte past a
// boundary pads alignment - 1 bytes to the next.
[[nodiscard]] constexpr bool footer_fits(std::uint64_t alignment) noexcept {
    const auto body = durable_footer_fixed_bytes.value() + alignment - 1;
    return body <= durable_footer_limits.max_body_bytes.value()
           && codec::envelope_prefix_bytes + body
                <= durable_footer_limits.max_encoded_bytes.value();
}
[[nodiscard]] constexpr std::uint64_t largest_footer_alignment() noexcept {
    std::uint64_t alignment = minimum_storage_alignment_bytes;
    while (footer_fits(alignment * 2))
        alignment *= 2;
    return alignment;
}
} // namespace detail

// The largest alignment a segment may have: at any larger power of two, a
// footer that pads to the next boundary can outgrow its cap, and the group it
// closes could be written but never footed.
inline constexpr byte_count maximum_segment_alignment_bytes{
  detail::largest_footer_alignment()};
static_assert(maximum_segment_alignment_bytes.value() == 32_KiB);
static_assert(detail::footer_fits(maximum_segment_alignment_bytes.value()));
static_assert(
  !detail::footer_fits(2 * maximum_segment_alignment_bytes.value()));
// Whether a segment may have `alignment`: its every footer then fits its own
// cap. A policy whose body bound is narrower than that cap refuses more: the
// writer's bounds and capacity constants refuse an alignment whose footer
// that pads the most does not fit the policy.
[[nodiscard]] constexpr bool
segment_alignment_fits(storage_alignment alignment) noexcept {
    return alignment.bytes() <= maximum_segment_alignment_bytes;
}

// Independently supplied file namespace, layout and original empty boundary.
// data_start is the checked end of the segment header, not a diagnostic origin.
struct segment_history_context final {
    segment_context segment;
    storage_alignment alignment;
    runtime::file_position data_start;
    model::range_logical_end logical_origin;
    model::segment_relative_end physical_origin;
    storage_profile profile{storage_profile::v1};
    bool operator==(const segment_history_context&) const noexcept = default;
};
struct footer_expectation final {
    segment_history_context history;
    runtime::file_position position;
};

// Over the blocks a boundary covers, from the segment's origin; all zero
// when it covers none. A restart that resumes after a pinned footer takes
// them from it instead of reading the prefix again.
struct boundary_times final {
    // The first block's append time.
    runtime::wall_time first_append;
    // The latest append time: the last block's, since it never decreases.
    runtime::wall_time max_append;
    // The latest record time over the blocks.
    runtime::wall_time max_record;
    bool operator==(const boundary_times&) const noexcept = default;
};

struct boundary_fields final {
    storage::coverage coverage;
    std::uint32_t block_count;
    std::optional<storage::coverage> last_block;
    boundary_times times;
    std::uint32_t data_crc32c;
    bool operator==(const boundary_fields&) const noexcept = default;
};

// Evidence for supplied complete objects and their exact bytes, minted only by
// the bounded verifier. A copied/mutated boundary_fields or bare CRC cannot
// construct this value. It establishes neither persistence nor producer ACK.
class verified_extent final {
public:
    [[nodiscard]] segment_history_context context() const noexcept {
        return context_;
    }
    [[nodiscard]] boundary_fields boundary() const noexcept {
        return boundary_;
    }
    // Present only after finishing a walk that requested an exact-byte digest.
    // Prefix checkpoints deliberately carry CRC evidence only.
    [[nodiscard]] std::optional<codec::extent_digest> digest() const noexcept {
        return digest_;
    }

private:
    friend class extent_verifier;
    verified_extent(
      segment_history_context context,
      boundary_fields boundary,
      std::optional<codec::extent_digest> digest = std::nullopt) noexcept
      : context_(context)
      , boundary_(boundary)
      , digest_(digest) {}
    segment_history_context context_;
    boundary_fields boundary_;
    std::optional<codec::extent_digest> digest_;
};

// Parsed representation only. Its referenced data history has not been proved
// by decoding this envelope; use validate_durable_footer with supplied
// evidence.
class durable_footer final {
public:
    [[nodiscard]] footer_expectation location() const noexcept {
        return location_;
    }
    [[nodiscard]] boundary_fields boundary() const noexcept {
        return boundary_;
    }
    [[nodiscard]] model::file_byte_span encoded_extent() const noexcept {
        return extent_;
    }

private:
    friend class detail::footer_codec;
    durable_footer(
      footer_expectation location,
      boundary_fields boundary,
      model::file_byte_span extent) noexcept
      : location_(location)
      , boundary_(boundary)
      , extent_(extent) {}
    footer_expectation location_;
    boundary_fields boundary_;
    model::file_byte_span extent_;
};

// Immutable encoder-owned bytes and the descriptor that produced them. A
// verifier can reuse their validation under the same policy and placement;
// arbitrary bytes still enter through the complete decoder.
// Extraction empties the byte owner; remaining scalar fields are diagnostic.
class encoded_durable_footer final {
public:
    encoded_durable_footer(const encoded_durable_footer&) = delete;
    encoded_durable_footer& operator=(const encoded_durable_footer&) = delete;
    encoded_durable_footer(encoded_durable_footer&&) noexcept = default;
    encoded_durable_footer&
    operator=(encoded_durable_footer&&) noexcept = default;
    [[nodiscard]] const kwaque::bytes::fragmented_buffer&
    bytes() const& noexcept {
        return bytes_;
    }
    const kwaque::bytes::fragmented_buffer& bytes() const&& = delete;
    [[nodiscard]] durable_footer descriptor() const noexcept {
        return descriptor_;
    }
    [[nodiscard]] kwaque::bytes::fragmented_buffer release_bytes() && noexcept {
        return std::exchange(bytes_, kwaque::bytes::fragmented_buffer{});
    }

private:
    friend class detail::footer_codec;
    friend class extent_verifier;
    encoded_durable_footer(
      kwaque::bytes::fragmented_buffer bytes,
      durable_footer descriptor,
      codec::limits policy) noexcept
      : bytes_(std::move(bytes))
      , descriptor_(descriptor)
      , validated_(policy) {}
    mutable kwaque::bytes::fragmented_buffer bytes_;
    durable_footer descriptor_;
    codec::limits validated_;
};

enum class footer_field : std::uint16_t {
    fixed_body = 224,
    cluster,
    topic,
    range,
    segment,
    generation,
    position,
    coverage,
    block_count,
    last_present,
    reserved,
    last_block,
    data_crc32c,
    padding,
    first_append_time,
    max_append_time,
    max_record_time,
};

// No bytes are read here: evidence already binds exact context, coverage,
// complete block count/last block and a CRC of all supplied stored bytes.
[[nodiscard]] codec::result<void> validate_durable_footer(
  const durable_footer& footer,
  const verified_extent& evidence,
  codec::field_context context = {});

// Encode from accumulated evidence rather than an unchecked count/last/CRC
// tuple. A footer may follow the named byte end; bytes outside that span are
// outside its claim. It ends its write: its padding takes its end to the next
// alignment boundary, wherever it starts. parent_remaining excludes all other
// live/native/frame reservations and includes new fixed/padding/envelope
// staging. Work/abort and the verified allocator profile stay alive and
// exclusive until joined return. Fixed scalar validation requires a 1024-byte /
// 64-item work quantum.
[[nodiscard]] seastar::future<codec::result<encoded_durable_footer>>
encode_durable_footer(
  verified_extent evidence,
  footer_expectation expected,
  codec::cooperative_work& work,
  byte_count parent_remaining,
  bytes::allocation_charge_fn charge,
  codec::field_context context = {});

// One envelope transaction; integrity, independent context, structural bounds
// and counted zero padding precede publication. Reserve the input once before
// entry; memory excludes that backing/metadata and other live/native/frame
// costs. No new persistent allocation is returned. Input/work/abort remain
// alive, unmoved and exclusive; failure restores the original cursor/marks.
// Fixed scalar validation uses the same minimum work quantum as the writer.
[[nodiscard]] seastar::future<codec::result<durable_footer>>
decode_durable_footer(
  bytes::fragmented_buffer_parser& input,
  footer_expectation expected,
  codec::decode_budget memory,
  codec::cooperative_work& work,
  codec::field_context context = {},
  codec::input_boundary boundary = codec::input_boundary::open);
} // namespace kwaque::storage
