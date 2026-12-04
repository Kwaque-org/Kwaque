#include "src/storage/local_segment.h"

#include "src/storage/footer_format.h"

#include <algorithm>

namespace kwaque::storage {
runtime::result<storage_alignment>
device_segment_alignment(const runtime::file_geometry& geometry) noexcept {
    const auto needed = std::max(
      {minimum_device_segment_alignment_bytes.value(),
       geometry.write_alignment().value(),
       geometry.read_alignment().value(),
       geometry.overwrite_alignment().value()});
    if (needed > maximum_segment_alignment_bytes.value()) {
        auto refused = detail::path_error(errc::unsupported_format);
        static_cast<void>(refused.add_context(
          runtime::operation_context_key::limit,
          maximum_segment_alignment_bytes.value()));
        static_cast<void>(
          refused.add_context(runtime::operation_context_key::actual, needed));
        return runtime::failure(refused);
    }
    auto made = storage_alignment::make(byte_count{needed});
    if (!made)
        return runtime::failure(detail::path_error(errc::invalid_argument));
    return *made;
}

runtime::result<void> validate_local_segment(
  const local_device_spec& spec,
  std::uint32_t shard,
  const local_segment_descriptor& descriptor,
  segment_header header) {
    if (auto valid = validate_local_device_spec(spec); !valid) return valid;
    if (
      !spec.stores_data() || !spec.shard_owner(shard)
      || descriptor.segment.cluster() != spec.owner.cluster()
      || descriptor.segment != header.context()
      || descriptor.alignment != header.alignment()
      || descriptor.profile != header.profile())
        return runtime::failure(detail::path_error(errc::wrong_context));
    if (
      descriptor.profile != storage_profile::v1
      || descriptor.record_profile != 1)
        return runtime::failure(detail::path_error(errc::unsupported_format));
    if ((descriptor.layout != local_layout_kind::initial
         && descriptor.layout != local_layout_kind::rewrite)
        || (descriptor.layout == local_layout_kind::initial && descriptor.physical_origin.value() != 0)
        || descriptor.retry_depth == 0
        || descriptor.retry_depth > maximum_retry_depth
        || descriptor.maximum_lifetime.nanoseconds() == 0
        || !segment_alignment_fits(descriptor.alignment)
        || descriptor.maximum_data_bytes.value() < descriptor.alignment.bytes().value()
             * (descriptor.layout == local_layout_kind::initial ? 4U : 2U))
        return runtime::failure(detail::path_error(errc::invalid_argument));
    return {};
}
} // namespace kwaque::storage
