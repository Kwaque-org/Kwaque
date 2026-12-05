#pragma once

#include "src/storage/extent_verifier.h"
#include "src/storage/local_store_config.h"
#include "src/storage/sealed_format.h"

namespace kwaque::storage {
// Supplied independently of the bytes being opened. Original logical coverage
// can include removed records; file_end includes the pinned sealed root.
struct segment_immutable_expectation final {
    storage::coverage coverage;
    codec::extent_digest digest;
    runtime::file_position file_end;
    bool operator==(const segment_immutable_expectation&) const = default;
};

// Whether a pinned sealed root is the extent `expected` names, from what the
// root says of itself, with no walk.
[[nodiscard]] bool sealed_root_matches(
  const sealed_footer& root,
  const segment_immutable_expectation& expected) noexcept;

// The caller retains the checked read-only file and reserves the decode budget
// before entry. One bounded object is decoded at a time; fixed-prefix fields
// only bound the read. This walk supplies the data-extent proof, not append
// authority.
[[nodiscard]] seastar::future<runtime::result<verified_extent>>
verify_segment_immutable(
  runtime::file&,
  const sealed_footer&,
  segment_immutable_expectation,
  local_layout_kind,
  codec::decode_budget,
  codec::cooperative_work&);
} // namespace kwaque::storage
