#pragma once

#include "src/model/batch_codec.h"
#include "src/model/batch_envelope.h"

#include <utility>

namespace kwaque::storage {
namespace detail {
class encoded_batch_codec;
}

struct assigned_batch_info final {
    model::assigned_batch_context context;
    codec::semantic_batch_digest fingerprint;
    item_count header_count;
    model::batch_fingerprint_verification verification;
    // Derived from the retained records by the walk that validated them.
    runtime::wall_time max_record_time;
    bool operator==(const assigned_batch_info&) const noexcept = default;
};

// Exactly one validated family-2 envelope: format evidence, not persistence or
// completed-request evidence. Moves and extraction empty the byte owner;
// borrows end on move or destruction.
class encoded_assigned_batch final {
public:
    encoded_assigned_batch(const encoded_assigned_batch&) = delete;
    encoded_assigned_batch& operator=(const encoded_assigned_batch&) = delete;
    encoded_assigned_batch(encoded_assigned_batch&&) noexcept = default;
    encoded_assigned_batch&
    operator=(encoded_assigned_batch&&) noexcept = default;
    [[nodiscard]] assigned_batch_info info() const noexcept { return info_; }
    [[nodiscard]] const kwaque::bytes::fragmented_buffer&
    bytes() const& noexcept {
        return bytes_;
    }
    const kwaque::bytes::fragmented_buffer& bytes() const&& = delete;
    [[nodiscard]] kwaque::bytes::fragmented_buffer release_bytes() && noexcept {
        return std::exchange(bytes_, kwaque::bytes::fragmented_buffer{});
    }

    // Whether validate() under `policy` decodes these bytes: they were last
    // validated under limits looser than it in some member. Without a
    // decode, validate() uses nothing of its memory but the charge.
    [[nodiscard]] bool needs_decode(const codec::limits& policy) const noexcept;

    // Borrow this owner exclusively through joined completion. Semantic
    // validation is reused only under no-stricter limits; otherwise these exact
    // bytes are decoded under the new policy.
    [[nodiscard]] seastar::future<codec::result<void>> validate(
      model::batch_decode_expectation expected,
      codec::decode_budget memory,
      codec::cooperative_work& work,
      codec::field_context context = {});

    // Same borrow/reservation contract. Only additional alias descriptors are
    // charged; the source backing reservation must outlive BOTH owners.
    [[nodiscard]] seastar::future<codec::result<encoded_assigned_batch>> share(
      codec::decode_budget memory,
      codec::cooperative_work& work,
      codec::field_context context = {});

    // validate() for a batch that needs no decode under `policy`, in one
    // synchronous step: the same resource and expectation checks, walking
    // no record. Refused invalid_argument for a batch that would decode.
    [[nodiscard]] codec::result<void> check(
      const model::batch_decode_expectation& expected,
      const codec::limits& policy,
      kwaque::bytes::allocation_charge_fn charge,
      codec::field_context context = {}) const;
    // share() for such a batch, in one synchronous step: check() against
    // its own facts, then an alias whose descriptors `memory` funds.
    [[nodiscard]] codec::result<encoded_assigned_batch> share_checked(
      codec::decode_budget memory,
      const codec::limits& policy,
      codec::field_context context = {});
    // A copy whose bytes are its own, in fragments of at most `fragment`
    // bytes, each sized to what it holds: what was validated of these bytes
    // holds of the copy unchanged, so it is never decoded again. Throws
    // bad_alloc.
    [[nodiscard]] codec::result<encoded_assigned_batch>
    copy(byte_count fragment) const;

private:
    friend class detail::encoded_batch_codec;
    encoded_assigned_batch(
      kwaque::bytes::fragmented_buffer bytes,
      assigned_batch_info info,
      codec::limits validated) noexcept
      : bytes_(std::move(bytes))
      , info_(info)
      , validated_(validated) {}
    kwaque::bytes::fragmented_buffer bytes_;
    assigned_batch_info info_;
    codec::limits validated_;
};

// What a validation that reserved no decode allowance is handed: it funds no
// decode, so it suits only a batch whose needs_decode() is false; a decode
// handed it is refused.
[[nodiscard]] constexpr codec::decode_budget
no_decode_allowance(kwaque::bytes::allocation_charge_fn charge) noexcept {
    return {byte_count{}, byte_count{}, charge};
}

// Whether a batch validated under `validated` needs no decode under
// `policy`: no member of `validated` is looser.
[[nodiscard]] bool validation_holds(
  const codec::limits& validated, const codec::limits& policy) noexcept;

// Assigns a verified submission at `base` in place, with no decode and no copy
// of its records. Refused invalid_argument when its limits do not hold under
// `policy`, wrong_context for another binding, out_of_range past the largest
// logical end; a refusal or an allocation failure leaves the envelope as it
// was.
[[nodiscard]] codec::result<encoded_assigned_batch>
assign_encoded_batch_in_place(
  model::verified_submitted_envelope&& envelope,
  model::range_logical_end base,
  const model::producer_stream_binding& expected,
  const codec::limits& policy,
  codec::field_context context = {});

// Consumes before the first await, including failure/abort. The reservation
// follows the returned exact bytes.
[[nodiscard]] seastar::future<codec::result<encoded_assigned_batch>>
validate_encoded_assigned_batch(
  kwaque::bytes::fragmented_buffer&& input,
  model::batch_decode_expectation expected,
  codec::decode_budget memory,
  codec::cooperative_work& work,
  codec::field_context context = {});

// Encode a checked raw owner without a redundant default-policy decode. A
// narrower record/header policy requires validation of the resulting bytes. No
// recompression fallback.
[[nodiscard]] seastar::future<codec::result<encoded_assigned_batch>>
make_encoded_assigned_batch(
  model::assigned_batch&& input,
  compression::codec_id encoding,
  codec::cooperative_work& work,
  byte_count parent_remaining,
  kwaque::bytes::allocation_charge_fn charge,
  codec::field_context context = {});
} // namespace kwaque::storage
