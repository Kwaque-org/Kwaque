#pragma once

#include "src/base/units.h"
#include "src/bytes/fragmented_buffer.h"
#include "src/codec/cooperative.h"
#include "src/raft/group_log.h"
#include "src/raft/journal_format.h"
#include "src/raft/journal_types.h"
#include "src/runtime/error.h"
#include "src/runtime/file.h"
#include "src/runtime/file_position.h"
#include "src/storage/device_latch.h"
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

// The digest of the group's log before `index`, which lies in the record at
// `record`: its entries before that one are read, with memory of `budget`.
[[nodiscard]] seastar::future<runtime::result<entry_chain>> read_chain_before(
  runtime::file& file,
  journal_file_context,
  group_id group,
  const record_history::place& record,
  log_index index,
  storage::workload_budget& budget,
  byte_count piece,
  codec::cooperative_work& work);

// Where a record of entries lies that takes `bytes` from `position` on in the
// file of that sequence, `unpadded` of them its own.
[[nodiscard]] constexpr record_place place_of(
  std::uint64_t sequence,
  runtime::file_position position,
  std::uint64_t bytes,
  std::uint64_t unpadded,
  const entry_chain& before) noexcept {
    return {
      .file = sequence_end(sequence),
      .padding = static_cast<std::uint16_t>(bytes - unpadded),
      .bytes = static_cast<std::uint32_t>(bytes),
      .position = position,
      .before = before};
}

// One synchronized write, durable when it ends: a short one is a failure, and
// so is one that ends after another owner of the device's met its failure.
[[nodiscard]] seastar::future<runtime::result<void>> write_durably(
  runtime::file& file,
  runtime::file_position position,
  bytes::fragmented_buffer data,
  const storage::device_latch_ptr& latch);

// A record that is such a write of its own, whole blocks.
[[nodiscard]] seastar::future<runtime::result<void>> write_record_alone(
  runtime::file& file,
  journal_file_context,
  const journal_fixed_record& record,
  runtime::file_position position,
  runtime::file_position certified_end,
  const storage::device_latch_ptr& latch);

} // namespace kwaque::raft
