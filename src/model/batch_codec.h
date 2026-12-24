#pragma once

#include "src/codec/envelope.h"
#include "src/codec/envelope_encode.h"
#include "src/codec/transaction.h"
#include "src/compression/compression.h"
#include "src/model/batch.h"

#include <cstdint>
#include <optional>

namespace kwaque::model {

inline constexpr byte_count submitted_batch_fixed_bytes{168};
inline constexpr byte_count assigned_batch_fixed_bytes{184};

enum class batch_field : std::uint16_t {
    fixed_body = 95,
    producer = 96,
    producer_epoch = 97,
    producer_stream = 98,
    sequence = 99,
    topic = 100,
    range = 101,
    routing_epoch = 102,
    original_segment = 103,
    original_generation = 104,
    fingerprint = 105,
    timestamp_base = 106,
    original_count = 107,
    retained_count = 108,
    header_count = 109,
    codec = 110,
    reserved = 111,
    record_profile = 112,
    encoded_record_bytes = 113,
    expanded_record_bytes = 114,
    logical_begin = 115,
    logical_end = 116,
    records = 117,
};

// Topic/range must be independently known and nonnil. Optional expectations
// come from original append/retry context, never from decoded bytes.
struct batch_decode_expectation final {
    topic_id topic;
    range_id range;
    std::optional<batch_id> id;
    std::optional<producer_stream_binding> original_binding;
    std::optional<codec::semantic_batch_digest> fingerprint;
};

enum class batch_fingerprint_verification : std::uint8_t {
    recomputed,
    carried,
};

struct decoded_submitted_batch final {
    submitted_batch value;
    codec::decode_budget remaining;
};

struct decoded_assigned_batch final {
    assigned_batch value;
    codec::decode_budget remaining;
    // Describes this decode, not a completion/authorization certificate.
    batch_fingerprint_verification fingerprint_verification;
};

// Consumes the validated submitted owner before the first await, on rejection,
// exception and cancellation too. Final context/digest/count/length bytes
// precede record bytes in the body. parent_remaining includes this batch's
// backing/descriptors and all new prefix/assembly/envelope staging.
// Work and abort stay alive, unmoved and exclusive until completion.
[[nodiscard]] seastar::future<codec::result<bytes::fragmented_buffer>>
encode_submitted_batch(
  submitted_batch&& batch,
  codec::cooperative_work& work,
  byte_count parent_remaining,
  bytes::allocation_charge_fn charge,
  codec::field_context context = {});

// Same ownership, work and reservation contract as encode_submitted_batch.
// Logical begin/end follow the 168-byte context in the body and participate in
// fresh envelope checksums.
[[nodiscard]] seastar::future<codec::result<bytes::fragmented_buffer>>
encode_assigned_batch(
  assigned_batch&& batch,
  codec::cooperative_work& work,
  byte_count parent_remaining,
  bytes::allocation_charge_fn charge,
  codec::field_context context = {});

// Explicit compression selection; the overloads above preserve codec none.
// Only the wire record region changes; identity, binding, span and semantic
// digest are preserved.
[[nodiscard]] seastar::future<codec::result<bytes::fragmented_buffer>>
encode_submitted_batch(
  submitted_batch&& batch,
  compression::codec_id encoding,
  codec::cooperative_work& work,
  byte_count parent_remaining,
  bytes::allocation_charge_fn charge,
  codec::field_context context = {});

[[nodiscard]] seastar::future<codec::result<bytes::fragmented_buffer>>
encode_assigned_batch(
  assigned_batch&& batch,
  compression::codec_id encoding,
  codec::cooperative_work& work,
  byte_count parent_remaining,
  bytes::allocation_charge_fn charge,
  codec::field_context context = {});

// Decode exactly one envelope. Integrity and family precede body parsing; all
// fixed fields, counts, records, timestamps and final bytes are checked before
// publication. Submitted and dense assigned data recompute the original digest.
//
// Reserve this parent's backing/descriptors/promotion ONCE before entry using
// reserve_decode_input, and keep it until ALL resulting aliases are freed, even
// after the parser is destroyed. Errors/exceptions/cancellation leave the
// parent position and marks unchanged.
[[nodiscard]] seastar::future<codec::result<decoded_submitted_batch>>
decode_submitted_batch(
  bytes::fragmented_buffer_parser& input,
  batch_decode_expectation expected,
  codec::decode_budget memory,
  codec::cooperative_work& work,
  codec::field_context context = {},
  codec::input_boundary boundary = codec::input_boundary::open);

// What a check of an assigned batch read back from a store gives: every fact
// its fixed body states, with the digest as carried.
struct checked_assigned_batch final {
    assigned_batch_context context;
    codec::semantic_batch_digest fingerprint;
    item_count header_count;
    bool operator==(const checked_assigned_batch&) const noexcept = default;
};

// Checks the assigned envelope of `length` bytes where it lies in the body of a
// container read back from a store, whose verified sum is `cover`'s: its header
// by its own CRC32C; its body, the compressed record region with it, by its own
// too, though no byte of it is read again (see
// codec::detail::inspect_covered_envelope_in_transaction()); and its fixed body
// against `expected` and the policy, as decode_assigned_batch() checks it. No
// record is walked and nothing is decompressed, as recovery from a log checks
// each batch it reads back by its checksum: what only the records could show is
// the full decode's, which every batch passed when it entered the shard. So
// this is for what the shard wrote and reads back; bytes from anywhere else go
// through decode_assigned_batch(). The same transaction contract as it; nothing
// is retained.
[[nodiscard]] seastar::future<codec::result<checked_assigned_batch>>
check_assigned_batch(
  bytes::fragmented_buffer_parser& input,
  byte_count length,
  batch_decode_expectation expected,
  codec::envelope_cover cover,
  codec::decode_budget memory,
  codec::cooperative_work& work,
  codec::field_context context = {});

[[nodiscard]] seastar::future<codec::result<decoded_assigned_batch>>
decode_assigned_batch(
  bytes::fragmented_buffer_parser& input,
  batch_decode_expectation expected,
  codec::decode_budget memory,
  codec::cooperative_work& work,
  codec::field_context context = {},
  codec::input_boundary boundary = codec::input_boundary::open);

} // namespace kwaque::model
