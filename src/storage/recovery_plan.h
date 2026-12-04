#pragma once

#include "src/storage/recovery_merge.h"
#include "src/storage/table_view.h"

#include <span>
#include <vector>

namespace kwaque::storage {

// What startup may change in one scope. No action truncates or deletes, and
// none replaces an intact object with other bytes: a recovered WAL head is
// closed by its successor, a segment's suffix leaves only through a durable
// decision's recovered seal, slots the walk could not read are filled from
// the WAL, and slots above a segment's pin that a PREPARE names and that the
// walk found intact are written again with the same bytes.
enum class recovery_plan_action : std::uint8_t {
    // Proven corruption, a conflict or a misplaced claim: nothing in this
    // scope changes, and its evidence stays for a supplied decision.
    stop,
    // Nothing changes: a sealed segment, a recovering one already pinned at
    // its recovered boundary, or a WAL that was never activated.
    retain,
    // What the WAL fills below the boundary, and what it holds above the
    // pin found intact, is written, then one fresh flush, then a recovering
    // publication pinning that boundary, never below its pin. The segment
    // stays roll-required.
    publish_recovering,
    // One fresh flush of the head, then a successor whose predecessor cursor
    // is the head's classified content end.
    activate_successor,
};
enum class recovery_plan_reason : std::uint8_t {
    none,
    // Damage below pinned certification.
    corruption,
    // Differing copies, a target out of WAL order or a slot that cannot be
    // placed.
    conflict,
    // A PREPARE claims a position its target cannot hold.
    misplaced,
};

struct recovery_segment_plan final {
    segment_context segment;
    recovery_plan_action action{recovery_plan_action::stop};
    recovery_plan_reason reason{recovery_plan_reason::none};
    // What a recovering publication pins: the recovered boundary, or nothing
    // for a segment with no footer.
    std::optional<local_footer_reference> boundary;
    // The logical end that boundary covers, or the segment's logical origin
    // without one. Nothing after it is certified here. And the times that
    // boundary carries, which the restart found as it verified it.
    model::range_logical_end recovered_end{};
    std::optional<boundary_times> recovered_times;
    // Slots below the boundary that the WAL fills or that were found intact
    // after the recovered one: written, then flushed with it. Those among
    // them filled below what the segment proves certified.
    std::uint32_t materialized{0}, repaired{0};
    // Slots above the pin found intact and identical to the PREPARE that
    // names them, in runs whose every block a PREPARE names: written again,
    // from the bytes found identical to that PREPARE, and flushed with the
    // rest, since bytes a failed flush left readable are not made durable by
    // one that succeeds later on every stack. Those found after the
    // recovered boundary are materialized too.
    std::uint32_t rewritten{0};
    // Kept for a supplied resolution; never served or truncated here.
    std::uint32_t candidates{0}, suffix{0};
    // PREPAREs a sealed segment's seal left out, which its decision
    // discarded: never content, and nothing holds them.
    std::uint32_t discarded{0};
    // Why the walk's content ends, and where it first met bytes it could not
    // read: `end` at the file's end; `unwritten` at all-zero space, which a
    // file zero-written past its writes holds there; any other at a write
    // that did not verify. A sealed one is not walked and ends at `end`.
    segment_scan_stop stop{segment_scan_stop::end};
    std::optional<runtime::file_position> first_damage;
    // The walk stopped before the file's end, nothing proves what follows
    // the boundary certified, and nothing fills it: retained, never content.
    // Zero-written space past the last write counts as damage does; `stop`
    // tells the two apart.
    bool uncertified_tail{false};
};
struct recovery_wal_plan final {
    recovery_plan_action action{recovery_plan_action::retain};
    recovery_plan_reason reason{recovery_plan_reason::none};
    // The successor's predecessor cursor.
    std::optional<local_wal_cursor> predecessor;
    // Chain files the scan read, from the file it began in to the head.
    std::uint64_t files{0};
    // The WAL files the shard still holds, oldest first: the chain from the
    // file the scan began in to the head, and how many it has. The names
    // fall short of that count when the chain has more files than a shard
    // may hold.
    retained_wal chain;
    std::uint64_t chain_files{0};
    // PREPAREs without an independent target; the WAL holding them stays.
    std::uint64_t unresolved{0};
    // Rotated files with nonzero bytes after their sealed end.
    std::uint32_t nonzero_slack{0};
};

namespace detail {
// One segment's plan from its merged report alone. A boundary below the
// segment's pin is an invariant violation: the walk starts at the pin.
[[nodiscard]] runtime::result<recovery_segment_plan>
plan_recovery_segment(const recovery_segment_report&);
// The WAL's plan from its scan and whether any of its regions was proven
// corruption.
[[nodiscard]] recovery_wal_plan
plan_recovery_wal(const wal_scan_result&, bool corrupt_region) noexcept;
} // namespace detail

// The read-only plan of one complete merge, observed item by item in delivery
// order. It reads and writes no storage and keeps one entry per target.
class recovery_planner final {
public:
    [[nodiscard]] static runtime::result<recovery_planner>
    make(table_view<recovery_target> targets, workload_budget& budget);

    [[nodiscard]] runtime::result<void> observe(const recovery_item& item);
    // After the merge returned: it must have run to completion and every
    // target must have been reported.
    [[nodiscard]] runtime::result<void>
    finish(const recovery_merge_result& merged);

    [[nodiscard]] const recovery_wal_plan& wal() const noexcept { return wal_; }
    [[nodiscard]] table_view<recovery_segment_plan> segments() const noexcept {
        return segments_;
    }
    // No scope stopped. Otherwise no mutation of the plan may run.
    [[nodiscard]] bool ready() const noexcept { return ready_; }

private:
    struct observed final {
        std::optional<recovery_segment_report> report;
    };
    recovery_planner(
      workload_reservation held,
      seastar::chunked_vector<recovery_segment_plan> segments,
      seastar::chunked_vector<observed> reports,
      seastar::chunked_vector<std::uint32_t> order) noexcept
      : held_(std::move(held))
      , segments_(std::move(segments))
      , reports_(std::move(reports))
      , order_(std::move(order)) {}

    workload_reservation held_;
    seastar::chunked_vector<recovery_segment_plan> segments_;
    seastar::chunked_vector<observed> reports_;
    // Plans in their segments' canonical order, for lookup.
    seastar::chunked_vector<std::uint32_t> order_;
    recovery_wal_plan wal_;
    bool wal_corrupt_{false}, finished_{false}, ready_{false};
};

} // namespace kwaque::storage
