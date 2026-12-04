#pragma once

#include "src/model/batch_codec.h"

#include <array>
#include <cstddef>
#include <cstdint>
#include <optional>
#include <type_traits>

namespace kwaque::model::detail {
// Internal composition under an owning envelope transaction. The caller has
// validated independent expectations, family/integrity and exact body bounds,
// admitted the parent and body alias, and owns final cleanup/poll/commit.
// original is the pre-body-alias residual; remaining excludes that alias.
// Returned residuals become usable only after the envelope's temporary owners
// are destroyed. These helpers validate the entire model body, including the
// digest
// when original content is present; they do not certify envelope bytes alone.
seastar::future<codec::result<decoded_submitted_batch>> decode_submitted_body(
  bytes::fragmented_buffer_parser& input,
  batch_decode_expectation expected,
  codec::decode_budget original,
  codec::decode_budget remaining,
  codec::cooperative_work& work,
  codec::field_context context);
seastar::future<codec::result<decoded_assigned_batch>> decode_assigned_body(
  bytes::fragmented_buffer_parser& input,
  batch_decode_expectation expected,
  codec::decode_budget original,
  codec::decode_budget remaining,
  codec::cooperative_work& work,
  codec::field_context context);

// The fixed body of each family, read whole before it is parsed.
template<bool Assigned>
inline constexpr byte_count fixed_body_bytes = Assigned
                                                 ? assigned_batch_fixed_bytes
                                                 : submitted_batch_fixed_bytes;
template<bool Assigned>
using fixed_body = std::array<char, fixed_body_bytes<Assigned>.value()>;

template<bool Assigned>
using fixed_context = std::
  conditional_t<Assigned, assigned_batch_context, submitted_batch_context>;

// What a fixed body states, checked against its expectation and policy.
template<bool Assigned>
struct fixed_fields final {
    fixed_context<Assigned> context;
    codec::semantic_batch_digest digest;
    item_count headers;
    byte_count encoded_records;
    byte_count expanded_records;
    compression::codec_id encoding;
    // Set by the record walk, over the records it walked.
    runtime::wall_time max_record_time{};
};

// Checks every field of a fixed body: the profile before what it governs,
// the identity and binding against what is expected, the counts and record
// region extents against the policy. Errors name the field at its offset
// from context's origin. Allocates nothing and never suspends.
template<bool Assigned>
[[nodiscard]] codec::result<fixed_fields<Assigned>> parse_fixed(
  const fixed_body<Assigned>& fixed,
  batch_decode_expectation expected,
  const codec::limits& policy,
  codec::field_context context);

extern template codec::result<fixed_fields<false>> parse_fixed<false>(
  const fixed_body<false>&,
  batch_decode_expectation,
  const codec::limits&,
  codec::field_context);
extern template codec::result<fixed_fields<true>> parse_fixed<true>(
  const fixed_body<true>&,
  batch_decode_expectation,
  const codec::limits&,
  codec::field_context);

// The record walk's checks, made record by record as each is scanned:
// logical deltas strictly increase, and in dense data number the records
// from zero with the first at the timestamp base; the headers walked never
// exceed the fixed body's count. Once every retained record is walked, the
// count must be exact and the latest record time is the walk's. Allocates
// nothing and never suspends, so a walk over windows keeps it between them.
class record_walk final {
public:
    // Which check a record failed.
    enum class refusal : std::uint8_t {
        order,
        headers,
    };

    record_walk(
      submitted_batch_context submitted,
      item_count retained,
      item_count headers) noexcept
      : submitted_(submitted)
      , headers_(headers.value())
      , dense_(retained.value() == submitted.original_count().value()) {}

    // The headers the next record may still carry under `policy`.
    [[nodiscard]] item_count
    headers_left(const codec::limits& policy) const noexcept {
        return item_count{policy.config().max_batch_headers.value() - walked_};
    }

    // Checks one scanned record with its fields and header count.
    [[nodiscard]] std::optional<refusal> add(
      range_logical_count delta,
      std::int64_t timestamp_delta,
      std::size_t headers) noexcept {
        const auto index = index_++;
        if (
          (previous_ && delta <= *previous_)
          || (dense_ && (delta.value() != index || (index == 0 && timestamp_delta != 0))))
            return refusal::order;
        previous_ = delta;
        if (index == 0 || timestamp_delta > latest_) latest_ = timestamp_delta;
        walked_ += headers;
        if (walked_ > headers_) return refusal::headers;
        return std::nullopt;
    }

    // Whether every original record was retained: then the records are
    // numbered from zero, and the batch's fingerprint is computed again.
    [[nodiscard]] bool dense() const noexcept { return dense_; }
    // Whether the headers walked are exactly the fixed body's count.
    [[nodiscard]] bool headers_complete() const noexcept {
        return walked_ == headers_;
    }
    // The latest record time walked: the timestamp base plus the largest
    // delta. Each record's time was checked representable when it was
    // scanned.
    [[nodiscard]] std::optional<runtime::wall_time>
    max_record_time() const noexcept {
        return checked_timestamp_from_delta(
          submitted_.original_timestamp_base(), latest_);
    }

private:
    submitted_batch_context submitted_;
    std::uint64_t headers_;
    bool dense_;
    std::uint64_t index_{0};
    std::uint64_t walked_{0};
    std::int64_t latest_{0};
    std::optional<range_logical_count> previous_;
};
} // namespace kwaque::model::detail
