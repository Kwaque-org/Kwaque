#include "src/raft/journal_charge.h"

#include "src/base/units.h"
#include "src/raft/journal.h"
#include "src/raft/journal_reclaim.h"
#include "src/raft/journal_recovery.h"
#include "src/raft/snapshot_pages.h"
#include "src/storage/local_publication.h"
#include "src/storage/zero_fill.h"

#include <cstdint>

namespace kwaque::raft {
namespace {
// The reservations served at once beside the journal's own: a replay's, a
// carry's and a snapshot's.
constexpr std::uint64_t other_reservations = 16;
} // namespace

runtime::result<storage::workload_charge> journal_charge(
  const storage::workload_budget& budget, const journal_config& config) {
    const auto standing = journal::standing_charge(budget, config);
    const auto zeros = storage::zero_chunk::charge(budget);
    // Of these only one is held at a time: a snapshot's file while it is
    // published, its files as they are read again, and entries to be carried.
    const auto publication = storage::local_publish_charge(
      budget, snapshot_working_bytes);
    const auto pages = snapshot_pages::charge(budget);
    const auto carried = journal_reclaimer::charge(budget, config);
    // The largest record there may be, whatever cohorts it was written in.
    const auto reading = journal::read_charge(
      budget, config, journal_payload_bytes_max);
    if (!reading) return runtime::failure(reading.error());
    if (!standing) return runtime::failure(standing.error());
    if (!zeros) return runtime::failure(zeros.error());
    if (!publication) return runtime::failure(publication.error());
    if (!pages) return runtime::failure(pages.error());
    if (!carried) return runtime::failure(carried.error());
    const auto slots = storage::reservation_units(
      budget,
      byte_count{
        (std::uint64_t{config.pending_proposals} + freeing_proposals)
        * proposal_slot_bytes.value()});
    if (!slots) return runtime::failure(slots.error());
    const storage::workload_charge zeros_held{*zeros, 1, 0};
    auto total = *standing + storage::either({*publication, *pages, *carried})
                 + *reading + *slots + zeros_held;
    total.tasks += other_reservations;
    // A start's read comes before all of that, with the handles of the set and
    // of its repair, which it holds by a reservation of their own.
    const auto start = journal_reading_charge(budget, config);
    if (!start) return runtime::failure(start.error());
    const auto handles = journal_handles_charge(budget, config);
    if (!handles) return runtime::failure(handles.error());
    return storage::either({total, *start + *handles + zeros_held});
}

} // namespace kwaque::raft
