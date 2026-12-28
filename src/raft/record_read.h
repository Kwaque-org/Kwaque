#pragma once

#include "src/base/units.h"
#include "src/codec/cooperative.h"
#include "src/raft/group_log.h"
#include "src/raft/journal_format.h"
#include "src/raft/journal_types.h"
#include "src/runtime/error.h"
#include "src/runtime/file.h"
#include "src/storage/local_types.h"
#include "src/storage/workload_budget.h"

#include <seastar/core/future.hh>

#include <cstdint>

namespace kwaque::raft {

// What reading one record of entries takes, in pieces that each end at a
// multiple of the most one allocation is charged for.
struct record_read_size final {
    std::uint64_t pieces{0};
    // Of the pieces as the device is read, and of what is decoded of them.
    byte_count data, metadata;
    // The most entries there may be.
    std::uint64_t entries{0};
    [[nodiscard]] byte_count bytes() const noexcept {
        return byte_count{data.value() + metadata.value()};
    }

    // Of `bytes` from `position` on.
    [[nodiscard]] static runtime::result<record_read_size> of(
      const storage::workload_budget&,
      std::uint64_t position,
      std::uint64_t bytes,
      byte_count piece,
      storage::storage_alignment);
};

// The entries that lie at `place` of `file`, whose memory the caller holds.
[[nodiscard]] seastar::future<runtime::result<journal_entries>>
read_entries_record(
  runtime::file& file,
  journal_file_context,
  group_id group,
  record_place place,
  record_read_size size,
  byte_count piece,
  codec::cooperative_work& work);

} // namespace kwaque::raft
