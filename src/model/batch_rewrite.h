#pragma once

#include "src/codec/cooperative.h"
#include "src/codec/transaction.h"
#include "src/model/batch.h"

#include <span>

namespace kwaque::model {

// Original identity and coverage after all current records have been removed.
// Contains no payload, retained count, envelope or completion/ACK evidence.
class removed_batch_coverage final {
public:
    [[nodiscard]] submitted_batch_context submitted() const noexcept {
        return submitted_;
    }
    [[nodiscard]] range_logical_span logical_span() const noexcept {
        return logical_span_;
    }
    [[nodiscard]] codec::semantic_batch_digest fingerprint() const noexcept {
        return fingerprint_;
    }
    bool operator==(const removed_batch_coverage&) const noexcept = default;

private:
    friend seastar::future<codec::result<removed_batch_coverage>>
    remove_all_records(assigned_batch&&, codec::cooperative_work&);

    removed_batch_coverage(
      submitted_batch_context submitted,
      range_logical_span logical_span,
      codec::semantic_batch_digest fingerprint) noexcept
      : submitted_(submitted)
      , logical_span_(logical_span)
      , fingerprint_(fingerprint) {}

    submitted_batch_context submitted_;
    range_logical_span logical_span_;
    codec::semantic_batch_digest fingerprint_;
};

// Consume an already validated assigned owner and discard its current record
// bytes, retaining only original metadata. An empty/moved-from donor rejects.
// Transfer occurs before the first await, including cancellation/rejection.
// Work and abort stay alive, unmoved and exclusive.
[[nodiscard]] seastar::future<codec::result<removed_batch_coverage>>
remove_all_records(assigned_batch&& source, codec::cooperative_work& work);

// Select a nonempty, strictly increasing list of original logical deltas from
// this assigned owner's actual current survivors. Missing/duplicate/out-of-span
// selections reject. Original context/span/timestamp base and digest are
// retained; only retained count, header total and record-region lengths change.
// The source transfers before the first await, including
// failure/abort/exception. Use remove_all_records() when the requested output
// has no survivors. Fixed layout work needs 4*sizeof(record_layout) bytes / 64
// items. context.origin names the first source record-region byte.
[[nodiscard]] seastar::future<codec::result<assigned_batch>>
rewrite_assigned_batch(
  assigned_batch&& source,
  std::span<const range_logical_count> selected,
  codec::decode_budget memory,
  codec::cooperative_work& work,
  codec::field_context context = {});

} // namespace kwaque::model
