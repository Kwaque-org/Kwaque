#pragma once

#include "src/codec/digest.h"
#include "src/model/position.h"

#include <cstddef>

namespace kwaque::storage {

// The bytes one batch adds to a segment's content leaf: the leaf so far, the
// batch's logical span as its begin and its end, and its semantic digest.
inline constexpr std::size_t segment_leaf_step_bytes{
  codec::content_digest_bytes + 8 + 8 + codec::content_digest_bytes};

// What one segment generation holds, as one value: from sixteen zero bytes,
// each durable batch in file order folds
//
//   leaf = XXH3-128(leaf ‖ begin ‖ end ‖ digest)
//
// over 48 bytes: the leaf in its canonical form, the logical span's begin
// and end as little-endian u64, and the batch's semantic digest in its
// canonical form. A batch folds where its completed fact is derived: as its
// branch is published durable while the segment is written, and from the
// block a seal's walk verifies, so a live seal and a seal of the same blocks
// recovered from the file give the same leaf. A batch that is lost,
// duplicated or out of order changes every later value. An empty segment's
// leaf is the start value. Nothing here allocates or suspends.
class segment_content_leaf final {
public:
    constexpr segment_content_leaf() noexcept = default;
    void fold(
      model::range_logical_span span,
      codec::semantic_batch_digest digest) noexcept;
    [[nodiscard]] constexpr codec::content_digest value() const noexcept {
        return value_;
    }
    bool operator==(const segment_content_leaf&) const noexcept = default;

private:
    codec::content_digest value_{};
};

} // namespace kwaque::storage
