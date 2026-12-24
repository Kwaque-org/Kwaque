#ifndef KWAQUE_SRC_STORAGE_COMPLETION_RESOURCES_H_
#define KWAQUE_SRC_STORAGE_COMPLETION_RESOURCES_H_

#include "src/base/units.h"
#include "src/runtime/file.h"
#include "src/storage/workload_budget.h"

#include <seastar/core/temporary_buffer.hh>

#include <optional>
#include <span>
#include <utility>

namespace kwaque::storage {

// The handle credits one completion reserve holds for its file.
inline constexpr std::uint32_t completion_handles = 1;

struct completion_resource_limits final {
    byte_count scratch_bytes{4_KiB};
    // Caller-qualified served memory for retained control/work frames and
    // callbacks, independently of scratch backing and reservation bookkeeping.
    byte_count execution_bytes{16_KiB};

    [[nodiscard]] runtime::result<void> validate() const noexcept;
};

// Prepare before ordinary admission. The supplied file owner is pinned by the
// caller and outlives this reserve. Actual workload units, scratch backing and
// a file metadata unit remain owned through completion, even after admission is
// closed. Release the metadata unit before closing the file.
class completion_resources final {
public:
    [[nodiscard]] static runtime::result<completion_resources>
    make(workload_budget&, runtime::file&, completion_resource_limits = {});
    // The most make() reserves for any file the runtime opens, its scratch
    // rounded up to the file's memory alignment beside the execution
    // allowance: that alignment is at most file_geometry::allocation_limit(),
    // which runtime::file refuses to pass, and a budget serves no scratch
    // above that limit (workload_budget::allocation_charge()).
    [[nodiscard]] static runtime::result<byte_count>
    largest_charge(const workload_budget&, const completion_resource_limits&);
    completion_resources(completion_resources&&) noexcept;
    completion_resources& operator=(completion_resources&&) = delete;
    completion_resources(const completion_resources&) = delete;
    completion_resources& operator=(const completion_resources&) = delete;
    ~completion_resources();

    [[nodiscard]] std::span<char> scratch() noexcept;
    [[nodiscard]] byte_count charged_bytes() const noexcept;
    [[nodiscard]] runtime::file::metadata_reservation& metadata();
    void release_metadata() noexcept;

private:
    completion_resources(
      workload_reservation,
      seastar::temporary_buffer<char>,
      runtime::file::metadata_reservation) noexcept;
    runtime::owner_shard owner_;
    workload_reservation reservation_;
    seastar::temporary_buffer<char> scratch_;
    std::optional<runtime::file::metadata_reservation> metadata_;
};

} // namespace kwaque::storage
#endif // KWAQUE_SRC_STORAGE_COMPLETION_RESOURCES_H_
