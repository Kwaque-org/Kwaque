#include "src/storage/wal_scan.h"

namespace kwaque::storage {

wal_target make_wal_target(const local_located_segment& located) noexcept {
    const auto& header = located.loaded.header;
    return {
      header.value.context(),
      header.value.alignment(),
      header.bytes.end(),
      header.value.profile(),
      located.device};
}

runtime::result<void> wal_scan_limits::validate() const noexcept {
    if (auto valid = metadata.validate(); !valid) return valid;
    if (auto valid = reader.validate(); !valid) return valid;
    if (
      working_bytes.value() == 0 || decode_metadata_bytes.value() == 0
      || !working_bytes.checked_add(reader.maximum_object_bytes))
        return runtime::failure(detail::path_error(errc::invalid_argument));
    return {};
}

} // namespace kwaque::storage
