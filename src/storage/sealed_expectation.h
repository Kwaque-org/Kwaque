#pragma once

#include "src/codec/error.h"
#include "src/codec/integer.h"
#include "src/runtime/file_position.h"
#include "src/storage/footer_format.h"
#include "src/storage/local_bundle.h"
#include "src/storage/local_metadata.h"
#include "src/storage/local_types.h"
#include "src/storage/segment_immutable.h"

#include <array>
#include <cstddef>
#include <cstdint>
#include <span>
#include <vector>

namespace kwaque::storage {

// What a sealed segment's owner holds it to be, for a segment with no owner
// open on this shard. Nothing of it is taken from the files, and the extent is
// not walked.
struct sealed_segment_expectation final {
    device_store_id device;
    local_publication_generation generation;
    local_object_publication publication;
    local_segment_descriptor descriptor;
    std::vector<local_bundle_context> roots;
    segment_history_context history;
    segment_immutable_expectation extent;
};

// The encoded form, version 1: version u16, root count u16, flags u32, the
// data device, the publication generation u64, the segment descriptor's
// 120-byte payload, the sealed root's 48-byte footer reference, the extent's
// coverage (48 bytes) and digest slot (32), the file end and the data start
// (u64 each), then each root's 60-byte reference in the publication's order:
// 296 bytes and 60 a root, little-endian. The history and the roots' contexts
// are derived, not stored. Flag bit 0: the footer reference and the file end
// are the sealed-retry root's.
inline constexpr std::uint16_t sealed_expectation_version{1};
inline constexpr std::size_t sealed_expectation_fixed_bytes{296};
inline constexpr std::size_t sealed_expectation_root_bytes{60};
// A sealed publication holds an index root and a sealed-retry root, each at
// most once and in that order; a count above that is refused as it is read.
inline constexpr std::size_t sealed_expectation_maximum_roots{2};
// The boundary and file end are the sealed-retry root's.
inline constexpr std::uint32_t sealed_expectation_boundary_is_root{1};
[[nodiscard]] constexpr std::size_t
sealed_expectation_bytes(std::size_t roots) noexcept {
    return sealed_expectation_fixed_bytes
           + roots * sealed_expectation_root_bytes;
}
inline constexpr std::size_t sealed_expectation_maximum_bytes
  = sealed_expectation_bytes(sealed_expectation_maximum_roots);

// What a sealed segment is opened against, from what a start read and verified
// of it. Refused with wrong_context when the publication is not sealed or the
// extent does not begin at `origin`, and with invalid_argument for a root no
// sealed publication holds. Allocates the roots' contexts.
[[nodiscard]] codec::result<sealed_segment_expectation> expect_sealed(
  device_store_id device,
  local_publication_generation generation,
  const local_object_publication& publication,
  const local_segment_descriptor& descriptor,
  model::range_logical_end origin,
  runtime::file_position data_start,
  const segment_immutable_expectation& extent);

class encoded_sealed_expectation;
// Encodes an expectation whose derived fields are exactly those its descriptor,
// extent, publication and data start give; anything else is refused with
// invalid_argument.
[[nodiscard]] codec::result<encoded_sealed_expectation>
encode_sealed_expectation(
  const sealed_segment_expectation&, codec::field_context = {}) noexcept;

// One encoded expectation, held where it was made: no allocation.
class encoded_sealed_expectation final {
public:
    [[nodiscard]] std::span<const char> bytes() const noexcept {
        return {bytes_.data(), size_};
    }

private:
    friend codec::result<encoded_sealed_expectation> encode_sealed_expectation(
      const sealed_segment_expectation&, codec::field_context) noexcept;
    std::array<char, sealed_expectation_maximum_bytes> bytes_{};
    std::size_t size_{0};
};

// Decodes exactly one encoded expectation, the whole of `bytes`. A version
// above 1 is unsupported_format; a root page count past what an object holds is
// resource_exhausted; any other field out of bounds, a byte missing or extra,
// or roots out of order is malformed_data. Allocates the roots and contexts.
[[nodiscard]] codec::result<sealed_segment_expectation>
decode_sealed_expectation(
  std::span<const char> bytes, codec::field_context = {});

} // namespace kwaque::storage
