#pragma once

#include "src/codec/envelope.h"
#include "src/model/batch_codec.h"

#include <array>
#include <cstddef>
#include <cstdint>
#include <span>
#include <utility>

namespace kwaque::model {

namespace detail {
class batch_envelope_access;
} // namespace detail

// One family-1 envelope, verified whole: its exact bytes, what its fixed body
// states, the checksums the verification read, and the limits it was verified
// under. Its body CRC was checked against these bytes, and its fixed-body CRC
// is the running CRC at the end of the fixed body, so assignment derives the
// assigned body CRC without reading the records again. Its assigned form fits
// those limits, its backing as charged under the charge it was verified with
// included: `assign_in_place` refuses only a binding or a span, and every
// later check of the assigned bytes under those limits passes. Moving empties
// the byte owner; scalar metadata stays readable.
class verified_submitted_envelope final {
public:
    verified_submitted_envelope(const verified_submitted_envelope&) = delete;
    verified_submitted_envelope&
    operator=(const verified_submitted_envelope&) = delete;
    verified_submitted_envelope(verified_submitted_envelope&&) noexcept
      = default;
    verified_submitted_envelope&
    operator=(verified_submitted_envelope&&) noexcept = default;
    ~verified_submitted_envelope() = default;

    [[nodiscard]] submitted_batch_context context() const noexcept {
        return context_;
    }
    [[nodiscard]] codec::semantic_batch_digest fingerprint() const noexcept {
        return fingerprint_;
    }
    [[nodiscard]] item_count header_count() const noexcept { return headers_; }
    [[nodiscard]] runtime::wall_time max_record_time() const noexcept {
        return max_record_time_;
    }
    // The encoded record region's length, as the fixed body states it.
    [[nodiscard]] byte_count record_bytes() const noexcept { return records_; }
    // The verified CRC of the whole body, and the running CRC over the fixed
    // body alone.
    [[nodiscard]] std::uint32_t body_crc32c() const noexcept {
        return body_crc_;
    }
    [[nodiscard]] std::uint32_t fixed_crc32c() const noexcept {
        return fixed_crc_;
    }
    [[nodiscard]] const codec::limits& verified_under() const noexcept {
        return verified_;
    }
    [[nodiscard]] const bytes::fragmented_buffer& bytes() const& noexcept {
        return bytes_;
    }
    const bytes::fragmented_buffer& bytes() const&& = delete;

private:
    friend class detail::batch_envelope_access;
    using fixed_body_of_submission
      = std::array<char, submitted_batch_fixed_bytes.value()>;
    verified_submitted_envelope(
      bytes::fragmented_buffer&& bytes,
      fixed_body_of_submission fixed,
      submitted_batch_context context,
      codec::semantic_batch_digest fingerprint,
      item_count headers,
      runtime::wall_time max_record_time,
      std::uint16_t header_bytes,
      byte_count records,
      std::uint32_t body_crc,
      std::uint32_t fixed_crc,
      codec::limits verified) noexcept
      : bytes_(std::move(bytes))
      , fixed_(fixed)
      , context_(context)
      , fingerprint_(fingerprint)
      , headers_(headers)
      , max_record_time_(max_record_time)
      , header_bytes_(header_bytes)
      , records_(records)
      , body_crc_(body_crc)
      , fixed_crc_(fixed_crc)
      , verified_(verified) {}

    bytes::fragmented_buffer bytes_;
    // The fixed body exactly as verified, which assignment writes again.
    fixed_body_of_submission fixed_;
    submitted_batch_context context_;
    codec::semantic_batch_digest fingerprint_;
    item_count headers_;
    runtime::wall_time max_record_time_;
    // Where the body begins in bytes_: the header and its extensions.
    std::uint16_t header_bytes_;
    byte_count records_;
    std::uint32_t body_crc_;
    std::uint32_t fixed_crc_;
    codec::limits verified_;
};

// One family-2 envelope assigned in place: a fresh extension-free header and
// the assigned fixed body in one fragment, then the submitted record region's
// own fragments, never copied. What the batch states, and the limits it was
// verified under, travel with the bytes.
class assigned_envelope final {
public:
    assigned_envelope(const assigned_envelope&) = delete;
    assigned_envelope& operator=(const assigned_envelope&) = delete;
    assigned_envelope(assigned_envelope&&) noexcept = default;
    assigned_envelope& operator=(assigned_envelope&&) noexcept = default;
    ~assigned_envelope() = default;

    [[nodiscard]] assigned_batch_context context() const noexcept {
        return context_;
    }
    [[nodiscard]] codec::semantic_batch_digest fingerprint() const noexcept {
        return fingerprint_;
    }
    [[nodiscard]] item_count header_count() const noexcept { return headers_; }
    [[nodiscard]] runtime::wall_time max_record_time() const noexcept {
        return max_record_time_;
    }
    [[nodiscard]] const codec::limits& verified_under() const noexcept {
        return verified_;
    }
    [[nodiscard]] const bytes::fragmented_buffer& bytes() const& noexcept {
        return bytes_;
    }
    const bytes::fragmented_buffer& bytes() const&& = delete;
    [[nodiscard]] bytes::fragmented_buffer release_bytes() && noexcept {
        return std::exchange(bytes_, bytes::fragmented_buffer{});
    }

private:
    friend class detail::batch_envelope_access;
    assigned_envelope(
      bytes::fragmented_buffer&& bytes,
      assigned_batch_context context,
      codec::semantic_batch_digest fingerprint,
      item_count headers,
      runtime::wall_time max_record_time,
      codec::limits verified) noexcept
      : bytes_(std::move(bytes))
      , context_(context)
      , fingerprint_(fingerprint)
      , headers_(headers)
      , max_record_time_(max_record_time)
      , verified_(verified) {}

    bytes::fragmented_buffer bytes_;
    assigned_batch_context context_;
    codec::semantic_batch_digest fingerprint_;
    item_count headers_;
    runtime::wall_time max_record_time_;
    codec::limits verified_;
};

// The bytes an assignment writes before the record region: the header and
// the assigned fixed body.
inline constexpr std::size_t assigned_envelope_prefix_bytes{
  codec::envelope_prefix_bytes + assigned_batch_fixed_bytes.value()};

// Verifies exactly one submitted envelope under work's policy: its header,
// body CRC, fixed body, every record and its digest, as decoding does, and
// that its assigned form fits the policy as the codec checks a buffer: its
// body 16 bytes longer, its header extension-free, and its header and fixed
// body in a fragment of their own before the record region's fragments,
// each of which keeps all of its allocation, charged under memory's charge.
// Consumes input before the first await, also on refusal. Input is already
// reserved once; memory excludes that reservation, and the decode's temporary
// aliases and expansion are gone before the result is published.
[[nodiscard]] seastar::future<codec::result<verified_submitted_envelope>>
verify_submitted_envelope(
  bytes::fragmented_buffer&& input,
  batch_decode_expectation expected,
  codec::decode_budget memory,
  codec::cooperative_work& work,
  codec::field_context context = {});

// Assigns the submission at base in one synchronous step: a fresh 32-byte
// header (family 2, the body 16 bytes longer, no extensions) and the
// submitted fixed body with the span after it, in one fragment, followed by
// the submitted record region's fragments. The body CRC is derived from the
// verified one and the fixed body's, and the header CRC computed over the
// new header. Refuses a binding other than `expected` with wrong_context and
// a span past the largest logical end with out_of_range, before anything
// is written; the envelope is then left as it was. Allocates the fragment
// and its fragment list, and throws when that fails, also leaving the
// envelope as it was. Consumes the envelope only on success.
[[nodiscard]] result<assigned_envelope> assign_in_place(
  verified_submitted_envelope&& envelope,
  range_logical_end base,
  const producer_stream_binding& expected);

namespace detail {
// The assigned body's CRC from the submitted one: the fixed body's running
// CRC extended over the 16 span bytes gives the assigned fixed body's, and
// the two differ only by the span, so one combination over the record
// region's length moves the verified CRC onto the assigned body. Reads no
// record byte.
[[nodiscard]] std::uint32_t assigned_body_crc32c(
  std::uint32_t fixed_crc,
  std::span<const char, 16> span,
  std::uint32_t body_crc,
  std::size_t record_bytes);
} // namespace detail

} // namespace kwaque::model
