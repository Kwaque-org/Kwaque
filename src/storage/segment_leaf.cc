#include "src/storage/segment_leaf.h"

#include "src/codec/xxh3.h"
#include "src/storage/format_internal.h"

#include <algorithm>
#include <array>

namespace kwaque::storage {

void segment_content_leaf::fold(
  model::range_logical_span span,
  codec::semantic_batch_digest digest) noexcept {
    std::array<char, segment_leaf_step_bytes> step{};
    std::copy(value_.begin(), value_.end(), step.begin());
    detail::store<16>(step, span.begin().value());
    detail::store<24>(step, span.end().value());
    const auto bytes = digest.bytes();
    std::copy(bytes.begin(), bytes.end(), step.begin() + 32);
    value_ = codec::xxh3_128(step.data(), step.size());
}

} // namespace kwaque::storage
