#pragma once

#include "src/bytes/fragmented_buffer.h"
#include "src/codec/cooperative.h"
#include "src/codec/digest.h"
#include "src/codec/xxh3.h"
#include "src/model/batch_context.h"
#include "src/model/checkpoint.h"

#include <span>
#include <utility>

namespace kwaque::model {

// The original semantic digest computed incrementally: the fixed 127-byte
// prefix of `context` when made, then the record bytes in order, every size
// prefix included, in pieces of any size. The digest equals
// compute_submitted_fingerprint over the same records however they are cut,
// so a walk over windows hashes each window as it passes. The native hash
// state lives inside; nothing allocates or suspends, and the caller bounds
// each update's work.
class submitted_fingerprint_hasher final {
public:
    explicit submitted_fingerprint_hasher(
      submitted_batch_context context) noexcept;
    submitted_fingerprint_hasher(const submitted_fingerprint_hasher&) = delete;
    submitted_fingerprint_hasher&
    operator=(const submitted_fingerprint_hasher&) = delete;
    submitted_fingerprint_hasher(submitted_fingerprint_hasher&&) = delete;
    submitted_fingerprint_hasher&
    operator=(submitted_fingerprint_hasher&&) = delete;
    ~submitted_fingerprint_hasher() = default;

    void update(std::span<const char> records) noexcept {
        hasher_.update(records.data(), records.size());
    }
    [[nodiscard]] codec::semantic_batch_digest final() && noexcept {
        return codec::semantic_batch_digest{std::move(hasher_).final()};
    }

private:
    codec::xxh3_128_hasher hasher_;
};

// Computes the original semantic projection, not a validation certificate.
// records must be the complete validated canonical original stream for context;
// sparse survivors cannot be substituted. The checked builder supplies these
// preconditions, or an input owner must finish full record-region validation.
// Borrowed input/work/abort stay alive, immutable and exclusive until
// completion. Caller reserves input backing/descriptors and the native hash
// state, frame and opaque-owner costs before entry. One hash state
// hashes the fixed 127-byte prefix followed by the record bytes, including
// every size prefix.
[[nodiscard]] seastar::future<codec::result<codec::semantic_batch_digest>>
compute_submitted_fingerprint(
  submitted_batch_context context,
  const bytes::fragmented_buffer& records,
  codec::cooperative_work& work,
  codec::error anchor = codec::error{errc::success});

seastar::future<codec::result<codec::semantic_batch_digest>>
compute_submitted_fingerprint(
  submitted_batch_context,
  const bytes::fragmented_buffer&&,
  codec::cooperative_work&,
  codec::error = codec::error{errc::success}) = delete;

// Domain plus TopicID, fixed u32 count and canonical (RangeID, next-u64)
// entries. No envelope fields enter the projection. value/work/abort stay alive
// and unchanged through completion; caller reserves input, native hash and
// frame costs. Native hash state ends before the final abort poll and
// publication.
// Each fixed projection leaf needs at least 256 work bytes and 16 items.
[[nodiscard]] seastar::future<codec::result<codec::checkpoint_digest>>
compute_checkpoint_fingerprint(
  const read_checkpoint& value,
  codec::cooperative_work& work,
  codec::error anchor = codec::error{errc::success});

seastar::future<codec::result<codec::checkpoint_digest>>
compute_checkpoint_fingerprint(
  const read_checkpoint&&,
  codec::cooperative_work&,
  codec::error = codec::error{errc::success}) = delete;

} // namespace kwaque::model
