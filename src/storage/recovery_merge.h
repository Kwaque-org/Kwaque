#pragma once

#include "src/base/units.h"
#include "src/codec/limits.h"
#include "src/storage/local_discovery.h"
#include "src/storage/page_internal.h"
#include "src/storage/recovery_cases.h"
#include "src/storage/recovery_tail.h"
#include "src/storage/retained_wal.h"
#include "src/storage/segment_scan.h"
#include "src/storage/segment_writer_state.h"
#include "src/storage/storage_scan.h"
#include "src/storage/table_view.h"
#include "src/storage/wal_scan.h"

#include <seastar/core/coroutine.hh>

#include <algorithm>
#include <exception>
#include <limits>
#include <memory>
#include <optional>
#include <span>
#include <utility>
#include <variant>
#include <vector>

namespace kwaque::storage {

// One segment generation the merge reconciles, from independent catalog state
// only.
struct recovery_target final {
    local_segment_descriptor descriptor;
    segment_header header;
    model::range_logical_end logical_origin;
    // Active, recovering or sealed. Deleting objects belong to their
    // reconciliation, not to this merge.
    local_object_state state;
    local_publication_generation generation;
    // The newest independently pinned footer: the publication's boundary or
    // checkpoint evidence. Required for a sealed target: its sealed root.
    std::optional<local_footer_reference> pin;
    // Where restart already located it; absent, the merge locates it.
    std::optional<wal_target> placement;
};

// One batch slot, classified.
struct recovery_slot_report final {
    segment_context segment;
    runtime::file_position position;
    // The exact WAL source of the PREPARE that names the slot, if one does.
    std::optional<local_wal_cursor> begin, end;
    // The evidence and the one case it matches.
    recovery_parameters evidence{};
    const recovery_case* matched{nullptr};
    recovery_copy_difference difference{recovery_copy_difference::none};
};
// A PREPARE whose claimed target has no independent placement: WAL content
// without authority.
struct recovery_unresolved_report final {
    local_wal_cursor begin, end;
    wal_target_resolution resolution;
    segment_context claimed;
    runtime::file_position position;
};
// A byte range of one file: exactly one of wal and segment is present.
struct recovery_region_report final {
    std::optional<model::wal_incarnation_id> wal;
    std::optional<segment_context> segment;
    runtime::file_position begin, end;
    // A slack region's damage predicate says whether it holds nonzero bytes.
    recovery_parameters evidence{};
    const recovery_case* matched{nullptr};
};
// One segment's recovered boundary, verdict and slot counts.
struct recovery_segment_report final {
    segment_context segment;
    local_object_state state;
    local_publication_generation generation;
    std::optional<local_footer_reference> pin;
    // The boundary restart publishes: the last footer verified before the first
    // damage, or past it with the WAL's PREPAREs. Absent when none exists or
    // the pin is damaged.
    std::optional<segment_scan_boundary> boundary;
    // False for a sealed target, whose extent is cold and not read here.
    bool scanned{false};
    // Where the walk ended: the end of the last object it verified or filled.
    // What stops the segment for corruption begins there.
    runtime::file_position content_end;
    // The lowest slots among `conflicts` and among `misplaced`.
    std::optional<runtime::file_position> first_conflict, first_misplaced;
    std::uint64_t file_bytes{0};
    segment_scan_stop stop{segment_scan_stop::end};
    // Corrupt when the boundary does not reach what the segment proves
    // certified.
    segment_scan_verdict verdict{segment_scan_verdict::clean};
    // The most of the pin's end and the certified end every intact block of
    // the segment and every PREPARE naming it carries.
    runtime::file_position proven_end;
    std::uint32_t satisfied{0}, footer_only{0}, materialize{0}, candidates{0},
      suffix{0}, conflicts{0};
    // PREPAREs of a sealed segment whose slots its seal left out.
    std::uint32_t discarded{0};
    // Unresolved PREPAREs claiming this segment, misplaced ones among them.
    std::uint32_t unresolved{0}, misplaced{0};
    // Slots filled below the proven end; and the blocks made from PREPAREs
    // and the footers derived, which restart writes before it publishes.
    std::uint32_t repaired{0}, blocks{0}, footers{0};
    // Slots found intact and identical to the PREPARE that names them, in runs
    // whose every block a PREPARE names: restart writes them again before it
    // publishes them.
    std::uint32_t rewritten{0};
};
// The obligations one WAL file holds toward one segment, rebuilt for the
// checkpoint owner: the append path's in-memory rows do not survive restart.
struct recovery_obligation final {
    model::wal_incarnation_id wal;
    segment_context segment;
    // PREPAREs whose segment copy is certified, or whose slot a sealed
    // root left out: dischargeable once that boundary is durable.
    std::uint32_t satisfied{0};
    // Candidates, suffix, conflicts and unresolved claims: pinned until a
    // supplied resolution.
    std::uint32_t pinned{0};
    // The first pinned PREPARE in WAL order.
    std::optional<local_wal_cursor> first_pinned;
};
// Slots of one run that a full record pool counted rather than kept, delivered
// where their slot reports would be.
struct recovery_run_report final {
    segment_context segment;
    // Where the first and the last of them lie: every slot between that
    // another item reports lies in no run of this one.
    runtime::file_position begin, end;
    std::uint32_t satisfied{0}, materialize{0}, candidates{0}, conflicts{0},
      footer_only{0}, suffix{0};
    std::uint32_t rewritten{0};
};
using recovery_item = std::variant<
  recovery_slot_report,
  recovery_unresolved_report,
  recovery_region_report,
  recovery_segment_report,
  recovery_obligation,
  recovery_run_report>;

// Where an enumeration stopped by its visitor resumes, bound to every object
// and generation the merge read: a mutation of any of them changes the binding.
struct recovery_resume final {
    std::uint64_t items{0};
    codec::content_digest binding{};
    bool operator==(const recovery_resume&) const = default;
};
struct recovery_merge_result final {
    wal_scan_result wal;
    // Items handed to the visitor by this call, after any resumed prefix.
    std::uint64_t delivered{0};
    // Segment walks resumed after a suspension, the merge's and the tail
    // walks'.
    std::uint32_t reloads{0}, tail_resumptions{0};
    // Present when the visitor stopped the merge early.
    std::optional<recovery_resume> resume;
};

inline constexpr std::uint32_t maximum_recovery_cursors = 8;
// The most records one merge keeps: 48 MiB of them.
inline constexpr std::uint32_t maximum_recovery_records = 1U << 20;
// The least and the most a tail pass holds of kept PREPAREs. Any window lets a
// pass go on: a PREPARE that does not fit is served from the scan's hands.
inline constexpr byte_count minimum_recovery_tail_window{4_KiB};
inline constexpr byte_count maximum_recovery_tail_window{1_GiB};
// The most obligation rows one restart rebuilds: one per catalog segment
// (`maximum_recovery_catalog`) in each WAL file a shard may keep.
inline constexpr std::uint32_t maximum_recovery_obligations
  = 8192 * maximum_retained_wal_files;
struct recovery_merge_limits final {
    wal_scan_limits wal{};
    segment_scan_limits segment{};
    // Segment walks open at once; the least recently advanced is suspended and
    // later resumed, reading nothing again. Changes how often walks resume,
    // never what is delivered.
    std::uint32_t cursors{2};
    // Per segment, the PREPAREs queued for its walk; a full queue runs the
    // walk. Changes the delivery order, never what is classified.
    std::uint32_t pending{128};
    // (WAL file, segment) obligation rows; the table is charged a fragment at a
    // time as rows appear.
    std::uint32_t obligations{maximum_recovery_obligations};
    // The most a writing restart joins into one write of a segment, reserved by
    // each writing walk: a power of two, at least the largest segment
    // alignment, at most one file write.
    byte_count write_bytes{detail::recovery_write_bytes};
    // Queued PREPAREs and slots waiting for coverage, one fixed record each,
    // reserved once. A full pool runs every queue and may count open runs
    // instead of keeping them (recovery_run_report); never changes what is
    // classified.
    std::uint32_t records{65536};
    // The kept PREPAREs a tail pass holds before it serves them, reserved once
    // for each pass. Never changes what is classified or written.
    byte_count tail_window{detail::recovery_tail_window};

    bool operator==(const recovery_merge_limits&) const noexcept = default;
    [[nodiscard]] runtime::result<void> validate() const noexcept;
};

// Has the passes over `tails` run under the merge's own bounds.
void bound_tails(
  recovery_tails& tails, const recovery_merge_limits& limits) noexcept;

namespace detail {
// No record: the end of a list of them.
inline constexpr std::uint32_t recovery_no_record
  = std::numeric_limits<std::uint32_t>::max();
// The most a record's WAL order counts: past it, more PREPAREs than any WAL
// region holds (each at least 416 bytes).
inline constexpr std::uint64_t maximum_recovery_order = (1ULL << 47U) - 1U;
// The WAL files a merge's records may lie in.
inline constexpr std::size_t maximum_recovery_record_files = 256;

// One slot the merge keeps for a segment: a resolved PREPARE queued for its
// walk, or a slot waiting for coverage. Its copy is gone, so it keeps the
// digest of the PREPARE's claims and exact child.
struct recovery_record final {
    runtime::file_position position;
    // The PREPARE's begin in its WAL file, and its length: a PREPARE lies in
    // one file.
    runtime::file_position wal;
    codec::immutable_object_digest identity{codec::content_digest{}};
    std::uint32_t length{0};
    // The next record of its segment's queue or waiting slots.
    std::uint32_t next{recovery_no_record};
    // Its PREPARE's place in WAL order, and its file among those the merge
    // met (recovery_tails::files).
    std::uint64_t order : 47 = 0;
    std::uint64_t file : 8 = 0;
    // Waiting, not queued; a PREPARE names it; a block starts there; the
    // slot fits the layout; queued, its target strictly increases in WAL
    // order; it keeps its identity; and how the copies differ.
    std::uint64_t waiting : 1 = 0;
    std::uint64_t prepare : 1 = 0;
    std::uint64_t block : 1 = 0;
    std::uint64_t placed : 1 = 0;
    std::uint64_t ordered : 1 = 0;
    std::uint64_t identified : 1 = 0;
    std::uint64_t difference : 3 = 0;
};
static_assert(sizeof(recovery_record) == 48);
// A segment's list of records, oldest first.
struct recovery_fifo final {
    std::uint32_t head{recovery_no_record}, tail{recovery_no_record};
    std::uint32_t count{0};
};
// What a full pool counted of the run a segment's walk is in, which it no
// longer keeps: its PREPAREs' span, its slots by case, and where the first and
// the last lie. What a footer then settles is delivered as one
// recovery_run_report.
struct recovery_run final {
    std::optional<recovery_tail_span> prepares;
    std::uint32_t identical{0}, differing{0}, misplaced{0}, filled{0},
      unnamed{0};
    // Where the first lies, once one was counted, and then the last.
    std::optional<runtime::file_position> begin;
    runtime::file_position end;
    // The lowest slot differing or misplaced.
    std::optional<runtime::file_position> first_conflict;
    [[nodiscard]] bool folded() const noexcept { return begin.has_value(); }
};

// No obligation row.
inline constexpr std::uint32_t recovery_no_row
  = std::numeric_limits<std::uint32_t>::max();
// No cursor: a segment whose walk is not open. Every cursor's index is
// below it.
inline constexpr std::uint8_t recovery_no_cursor
  = std::numeric_limits<std::uint8_t>::max();
static_assert(maximum_recovery_cursors < recovery_no_cursor);

// Everything the merge keeps per target; it survives a walk's suspension.
struct recovery_segment_state final {
    explicit recovery_segment_state(const recovery_target& value)
      : target(&value)
      , resume(value.pin)
      , report{
          value.descriptor.segment, value.state, value.generation, value.pin} {}

    const recovery_target* target;
    std::optional<segment_history_context> history;
    const local_device_spec* device{nullptr};
    // The last target position in WAL order, and the child length of the
    // PREPARE that named it: a tail's last, should the walk stop.
    std::optional<runtime::file_position> last_target;
    byte_count last_child;
    // PREPAREs queued for its walk, and slots after the newest verified
    // footer, until a later one covers them or the walk ends.
    recovery_fifo queued, waiting;
    recovery_run run;
    // The first of its obligation rows, one for each WAL file its PREPAREs
    // lie in; each names the next.
    std::uint32_t rows{recovery_no_row};
    // While its walk is open, the merge's cursor it is open in.
    std::uint8_t cursor{recovery_no_cursor};
    // A writing merge: whether the run being walked is all blocks found
    // identical to their PREPAREs.
    bool writable{true};
    bool reported{false}, stopped{false};
    // Once the walk has stopped: the span of the PREPAREs after its newest
    // verified footer, which restart fills.
    std::optional<recovery_tail_span> tail;
    // Its tail, once handed to the proving tail pass, whose walk then settles
    // its waiting slots.
    recovery_tail* walked{nullptr};
    // The most certified end the WAL's PREPAREs naming it carry.
    runtime::file_position proven;
    // The newest verified footer, else the pin.
    std::optional<local_footer_reference> resume;
    // Where a walk another closed resumes, with nothing read again.
    std::optional<segment_scan_position> suspended;
    // A writing merge: where the walk's bytes are written through, and the
    // segment's first write failure, after which none is made.
    runtime::file_position written;
    std::optional<runtime::operation_error> write_failure;
    // The end of the last object the merge processed.
    runtime::file_position processed;
    // Once stopped: where and why the walk ended.
    segment_scan_report ended;
    recovery_segment_report report;
};
// The merge keeps one per target: a change here changes what every target
// costs.
static_assert(sizeof(recovery_segment_state) == 1984);

struct recovery_obligation_row final {
    recovery_obligation value;
    std::uint64_t first{std::numeric_limits<std::uint64_t>::max()};
    std::uint32_t next{recovery_no_row};
    // What its segment's run, counted by a full pool, obliges here once its
    // coverage is known: satisfied by a covering footer, or pinned.
    std::uint32_t folded_satisfied{0}, folded_pinned{0};
    std::uint64_t folded_first{std::numeric_limits<std::uint64_t>::max()},
      folded_first_satisfied{std::numeric_limits<std::uint64_t>::max()};
    std::optional<local_wal_cursor> folded_first_pinned, folded_satisfied_at;
};

// Each target on its own: its header and placement name its segment, and its
// state and pin agree. That no two name one segment is checked on their
// canonical order (segments_distinct()), which each caller keeps.
[[nodiscard]] runtime::result<void>
  validate_recovery_targets(table_view<recovery_target>) noexcept;
// The resume binding: the control's WAL head and checkpoint, the cutoff, every
// target, and the bounds that decide where slots fall in the enumeration.
[[nodiscard]] codec::content_digest recovery_binding(
  const local_shard_control&,
  std::optional<local_wal_cursor> cutoff,
  table_view<recovery_target>,
  std::uint32_t pending,
  std::uint32_t records,
  byte_count tail_window) noexcept;
[[nodiscard]] runtime::file_position
footer_end(const local_footer_reference&) noexcept;
// Where certified bytes end so far: the recovered boundary or pin, else the
// data start.
[[nodiscard]] runtime::file_position
certified_end(const recovery_segment_state&) noexcept;
// Keeps the lower of `kept`, once there is one, and `at`.
void keep_lowest(
  std::optional<runtime::file_position>& kept,
  runtime::file_position at) noexcept;
// Counts one classified slot at `at`.
void count_slot(
  recovery_segment_report&,
  recovery_classification,
  runtime::file_position at) noexcept;
// One segment walk of a merge while it is open, and in a writing merge the
// write it assembles.
struct recovery_merge_cursor final {
    std::optional<workload_reservation> handle;
    std::optional<runtime::file> file;
    std::unique_ptr<segment_scanner> scanner;
    // Borrowed from the scanner until its next call.
    std::optional<segment_scanned_object> current;
    std::optional<recovery_run_writer> writer;
    std::uint64_t used{0};
    // The target whose walk is open in it; none while it is free.
    std::optional<std::uint32_t> target;
};
// A change here changes what every open walk costs, and is seen here.
// Seastar's debug build lists the holders of the file's gate
// (SEASTAR_GATE_HOLDER_DEBUG), 24 bytes more.
#if defined(SEASTAR_DEBUG)
static_assert(sizeof(recovery_merge_cursor) == 1128);
#else
static_assert(sizeof(recovery_merge_cursor) == 1104);
#endif
// What a merge over `count` targets reserves when it prepares: a catalog
// entry and a state for each target, its cursors, and the record pool and its
// WAL files at their most.
[[nodiscard]] inline runtime::result<byte_count> recovery_merge_tables(
  const workload_budget& budget,
  const recovery_merge_limits& limits,
  std::size_t count) {
    return chunked_tables_charge(
      budget,
      {{count, sizeof(local_wal_target_entry)},
       {count, sizeof(recovery_segment_state)},
       {limits.cursors, sizeof(recovery_merge_cursor)},
       {limits.records, sizeof(recovery_record)},
       {maximum_recovery_record_files, sizeof(model::wal_incarnation_id)}});
}
// What the obligation rows a merge has grown to `rows` hold of `budget`:
// whole fragments, charged into one reservation as each is begun.
[[nodiscard]] inline runtime::result<workload_charge>
recovery_obligation_rows_charge(
  const workload_budget& budget, std::size_t rows) {
    if (rows == 0) return workload_charge{};
    const auto fragment = chunked_fragment_elements(
      sizeof(recovery_obligation_row));
    const auto grown = chunked_allocation_charge(
      budget,
      (rows + fragment - 1) / fragment * fragment,
      sizeof(recovery_obligation_row));
    if (!grown) return runtime::failure(grown.error());
    return reservation_units(budget, *grown);
}
// What the proving pass's member table holds for `count` members.
[[nodiscard]] inline runtime::result<byte_count>
recovery_tail_members_bytes(const workload_budget& budget, std::size_t count) {
    return chunked_allocation_charge(
      budget, count, sizeof(recovery_tail_member));
}
template<
  runtime::file_system_backend Backend,
  local_directory_owner Owner,
  typename Visitor>
class recovery_merge final {
public:
    recovery_merge(
      Backend& files,
      Owner& ownership,
      std::span<const local_device_spec> devices,
      const local_device_spec& wal_device,
      std::uint32_t shard,
      table_view<recovery_target> targets,
      workload_budget& budget,
      recovery_merge_limits limits,
      codec::cooperative_work& work,
      Visitor& visit,
      std::uint64_t skip,
      codec::content_digest binding,
      recovery_tails& tails,
      recovery_writes writes) noexcept
      : files_(files)
      , ownership_(ownership)
      , devices_(devices)
      , wal_device_(wal_device)
      , shard_(shard)
      , targets_(targets)
      , budget_(budget)
      , limits_(limits)
      , work_(work)
      , visit_(visit)
      , skip_(skip)
      , binding_(binding)
      , tails_(tails)
      , writes_(writes) {}

    seastar::future<runtime::result<recovery_merge_result>> run(
      const local_shard_control& control,
      std::optional<local_wal_cursor> cutoff) {
        auto prepared = co_await prepare();
        if (!prepared) co_return runtime::failure(prepared.error());
        tails_.control = control;
        runtime::first_failure failed;
        recovery_merge_result output;
        try {
            failed.observe(co_await merge(control, cutoff, output));
        } catch (...) {
            failed.observe(std::current_exception());
        }
        // Every walk is closed, whatever an earlier close threw. A merge
        // that did not finish writes nothing more.
        const bool settles = !failed.failed() && !stopped_;
        for (const auto& walk : cursors_) {
            if (!walk.target) continue;
            try {
                failed.observe(co_await unload(*walk.target, settles));
            } catch (...) {
                failed.observe(std::current_exception());
            }
        }
        catalog_.reset();
        if (failed.failed()) {
            auto error = failed.outcome();
            co_return runtime::failure(error.error());
        }
        output.delivered = delivered_;
        output.reloads = reloads_;
        if (stopped_) output.resume = recovery_resume{ordinal_, binding_};
        co_return output;
    }

private:
    using catalog_type = local_wal_target_catalog<Backend, Owner>;
    using cursor = recovery_merge_cursor;
    // The proving tail pass's handler: what each tail walk settles goes to the
    // visitor as the merge's own walks' does.
    struct proving final {
        recovery_merge* merge;
        using member = recovery_tail_member;
        seastar::future<runtime::result<bool>>
        slot(const member& at, const recovery_tail_slot& value) {
            return merge->slot(
              at.index,
              value.position,
              value.begin,
              value.end,
              value.order,
              value.evidence,
              value.rewrite);
        }
        seastar::future<runtime::result<bool>>
        wait(const member& at, const recovery_tail_slot& value) {
            return merge->wait_tail(at.index, value);
        }
        seastar::future<runtime::result<bool>>
        cover(const member& at, bool intact, bool run) {
            return merge->settle_tail(at.index, intact, run);
        }
        seastar::future<runtime::result<bool>> uncover(const member& at) {
            return merge->settle_tail(at.index, std::nullopt, false);
        }
        seastar::future<runtime::result<bool>>
        region(const member& at, const recovery_tail_region& value) {
            return merge->deliver(merge->segment_region(
              at.index,
              value.begin,
              value.end,
              true,
              value.certified,
              value.filled));
        }
        seastar::future<runtime::result<bool>>
        prepare(const member& at, const recovery_tail_prepare& entry) {
            recovery_slot_evidence evidence;
            evidence.prepare = true;
            evidence.ordered = true;
            evidence.placed = entry.position()
                              >= merge->segments_[at.index].ended.content_end;
            return merge->slot(
              at.index,
              entry.position(),
              entry.begin,
              entry.end,
              entry.order,
              evidence);
        }
        seastar::future<runtime::result<bool>>
        finished(const member& at, const recovery_tail_outcome& outcome) {
            merge->walked(at.index, outcome);
            return seastar::make_ready_future<runtime::result<bool>>(true);
        }
        // The walk's own operation on its segment's file failed the merge:
        // the caller may take that for its device's failure.
        bool failed(const member& at, const runtime::operation_error&) {
            merge->walk_failed(at.index);
            return false;
        }
    };

    seastar::future<runtime::result<void>> prepare() {
        if (auto valid = limits_.validate(); !valid) co_return valid;
        if (auto valid = validate_recovery_targets(targets_); !valid)
            co_return valid;
        const auto count = targets_.size();
        // The record pool and its WAL files are charged here once at their
        // most; the obligation rows are charged as they grow.
        const auto total = recovery_merge_tables(budget_, limits_, count);
        if (!total) co_return runtime::failure(total.error());
        auto held = budget_.try_reserve(*total);
        if (!held) co_return runtime::failure(held.error());
        held_.emplace(std::move(*held));
        entries_.reserve(count);
        segments_.reserve(count);
        cursors_.reserve(limits_.cursors);
        // The first fragments whole, so that no record or file moves.
        records_.reserve(
          std::min<std::size_t>(
            limits_.records,
            chunked_fragment_elements(sizeof(recovery_record))));
        incarnations_.reserve(maximum_recovery_record_files);
        // A state is close to 2 KiB, so a whole catalog's are made with yields
        // between them.
        for (const auto& target : targets_) {
            entries_.push_back({target.descriptor, target.header});
            segments_.emplace_back(target);
            if (auto ready = co_await path_checkpoint(work_); !ready)
                co_return ready;
        }
        for (std::uint32_t i = 0; i < limits_.cursors; ++i)
            cursors_.emplace_back();
        bound_tails(tails_, limits_);
        auto made = catalog_type::make(
          files_,
          ownership_,
          devices_,
          shard_,
          entries_,
          budget_,
          limits_.wal.metadata,
          work_);
        if (!made) co_return runtime::failure(made.error());
        catalog_ = std::move(*made);
        for (std::size_t i = 0; i < count; ++i)
            if (const auto& placement = targets_[i].placement)
                if (auto taken = catalog_->located(i, *placement); !taken)
                    co_return taken;
        co_return co_await path_checkpoint(work_);
    }

    seastar::future<runtime::result<void>> merge(
      const local_shard_control& control,
      std::optional<local_wal_cursor> cutoff,
      recovery_merge_result& output) {
        // The head is read on after its content for what its stamps prove.
        auto wal = limits_.wal;
        wal.prove = true;
        std::optional<model::wal_incarnation_id> reading;
        auto scanned = co_await scan_local_wal(
          files_,
          ownership_,
          wal_device_,
          shard_,
          control,
          cutoff,
          budget_,
          wal,
          work_,
          *catalog_,
          [this](const wal_scanned_prepare& value) {
              return on_prepare(value);
          },
          [this](const wal_file_scan& value) { return on_file(value); },
          {},
          &reading);
        if (!scanned) {
            if (!tails_.walk_failure) tails_.wal_failure = reading;
            co_return runtime::failure(scanned.error());
        }
        output.wal = *scanned;
        if (stopped_) co_return runtime::result<void>{};
        for (std::size_t i = 0; i < segments_.size(); ++i) {
            auto ended = co_await finish_segment(i);
            if (!ended) co_return runtime::failure(ended.error());
            if (!*ended) co_return runtime::result<void>{};
        }
        // Every tail, read again from the WAL in one proving pass, which writes
        // nothing.
        auto proved = co_await prove_tails(output);
        if (!proved) co_return runtime::failure(proved.error());
        if (!*proved) co_return runtime::result<void>{};
        for (std::size_t i = 0; i < segments_.size(); ++i) {
            auto& state = segments_[i];
            if (state.walked) {
                auto proceed = co_await content(i);
                if (proceed && *proceed)
                    proceed = co_await deliver(state.report);
                if (!proceed) co_return runtime::failure(proceed.error());
                if (!*proceed) co_return runtime::result<void>{};
            } else if (state.reported) {
                auto proceed = co_await complete_segment(i);
                if (!proceed) co_return runtime::failure(proceed.error());
                if (!*proceed) co_return runtime::result<void>{};
            }
        }
        for (const auto& row : rows_) {
            auto proceed = co_await deliver(row.value);
            if (!proceed) co_return runtime::failure(proceed.error());
            if (!*proceed) co_return runtime::result<void>{};
        }
        co_return runtime::result<void>{};
    }

    // The proving tail pass (recovery_writes::none): every tail in target
    // order, and every segment whose damaged pin reports its tail.
    seastar::future<runtime::result<bool>>
    prove_tails(recovery_merge_result& output) {
        std::size_t count = 0;
        for (const auto& state : segments_)
            if (state.walked || state.reported) ++count;
        if (count == 0) co_return true;
        auto charged = recovery_tail_members_bytes(budget_, count);
        if (!charged) co_return runtime::failure(charged.error());
        auto held = budget_.try_reserve(*charged);
        if (!held) co_return runtime::failure(held.error());
        seastar::chunked_vector<recovery_tail_member> members;
        members.reserve(count);
        for (std::size_t i = 0; i < segments_.size(); ++i) {
            const auto& state = segments_[i];
            if (!state.walked && !state.reported) continue;
            const auto& history = *state.history;
            members.push_back(
              {i,
               state.walked ? &state.walked->span : &*state.tail,
               wal_target{
                 history.segment,
                 history.alignment,
                 history.data_start,
                 history.profile,
                 state.device->owner.device()},
               state.walked,
               state.device});
        }
        proving handler{this};
        auto passed = co_await run_recovery_tail_pass(
          files_,
          ownership_,
          wal_device_,
          shard_,
          tails_,
          table_view<recovery_tail_member>{members},
          recovery_writes::none,
          budget_,
          work_,
          handler);
        if (!passed) co_return runtime::failure(passed.error());
        output.tail_resumptions = passed->resumptions;
        co_return passed->complete && !stopped_;
    }

    // Hands one item to the visitor, or skips it when a resumed enumeration
    // already delivered it. False once the visitor stops.
    seastar::future<runtime::result<bool>> deliver(recovery_item item) {
        if (stopped_) co_return false;
        if (ordinal_ < skip_) {
            ++ordinal_;
            co_return true;
        }
        auto proceed = co_await visit_(item);
        if (!proceed) co_return runtime::failure(proceed.error());
        ++ordinal_;
        ++delivered_;
        if (!*proceed) stopped_ = true;
        co_return *proceed;
    }

    // Placement comes from the catalog's verified header and device, never
    // from a PREPARE.
    runtime::result<void> start(std::size_t index, const wal_target& target) {
        auto& state = segments_[index];
        if (state.history) return {};
        const auto& descriptor = state.target->descriptor;
        const auto device = std::find_if(
          devices_.begin(), devices_.end(), [&target](const auto& spec) {
              return spec.owner.device() == target.device;
          });
        if (device == devices_.end())
            return runtime::failure(detail::path_error(errc::unavailable));
        state.device = &*device;
        state.history = segment_history_context{
          descriptor.segment,
          target.alignment,
          target.data_start,
          state.target->logical_origin,
          descriptor.physical_origin,
          target.profile};
        state.processed = state.target->pin ? footer_end(*state.target->pin)
                                            : target.data_start;
        state.written = state.processed;
        state.report.content_end = state.processed;
        return {};
    }

    // A record from the pool: a free one, else one more of those charged,
    // else none.
    runtime::result<std::optional<std::uint32_t>> take_record() {
        if (free_ != recovery_no_record) {
            const auto at = free_;
            free_ = records_[at].next;
            return std::optional{at};
        }
        if (records_.size() == limits_.records)
            return std::optional<std::uint32_t>{};
        try {
            records_.emplace_back();
        } catch (const std::bad_alloc&) {
            return runtime::failure(
              detail::path_error(errc::resource_exhausted));
        }
        return std::optional{static_cast<std::uint32_t>(records_.size() - 1)};
    }
    void give_back(std::uint32_t at) noexcept {
        records_[at].next = free_;
        free_ = at;
    }
    void push_back(recovery_fifo& list, std::uint32_t at) noexcept {
        records_[at].next = recovery_no_record;
        if (list.tail == recovery_no_record)
            list.head = at;
        else
            records_[list.tail].next = at;
        list.tail = at;
        ++list.count;
    }
    recovery_record pop_front(recovery_fifo& list) noexcept {
        const auto at = list.head;
        const auto value = records_[at];
        list.head = value.next;
        if (list.head == recovery_no_record) list.tail = recovery_no_record;
        --list.count;
        give_back(at);
        return value;
    }

    // Where the PREPARE a record names begins and ends in its WAL file.
    runtime::result<local_wal_cursor> begin_of(const recovery_record& value) {
        auto made = local_wal_cursor::make(
          incarnations_[value.file], value.wal);
        if (!made)
            return runtime::failure(
              detail::path_error(errc::invariant_violation));
        return *made;
    }
    runtime::result<local_wal_cursor> end_of(const recovery_record& value) {
        auto made = local_wal_cursor::make(
          incarnations_[value.file],
          runtime::file_position{value.wal.value() + value.length});
        if (!made)
            return runtime::failure(
              detail::path_error(errc::invariant_violation));
        return *made;
    }
    runtime::result<recovery_tail_prepare>
    entry_of(const recovery_record& value) {
        if (!value.prepare)
            return runtime::failure(
              detail::path_error(errc::invariant_violation));
        auto begin = begin_of(value);
        if (!begin) return runtime::failure(begin.error());
        auto end = end_of(value);
        if (!end) return runtime::failure(end.error());
        return recovery_tail_prepare{*begin, *end, value.order, value.position};
    }

    // The obligation row a WAL file holds toward a segment, made when none is.
    runtime::result<std::size_t> row_for(
      model::wal_incarnation_id wal,
      const segment_context& segment,
      std::optional<std::size_t> index) {
        const auto matches = [&](const recovery_obligation_row& row) {
            return row.value.wal == wal && row.value.segment == segment;
        };
        std::optional<std::size_t> last;
        if (index) {
            for (auto at = segments_[*index].rows; at != recovery_no_row;
                 at = rows_[at].next) {
                if (matches(rows_[at])) return std::size_t{at};
                last = at;
            }
        } else {
            for (std::size_t at = 0; at != rows_.size(); ++at)
                if (matches(rows_[at])) return at;
        }
        if (rows_.size() == limits_.obligations)
            return runtime::failure(detail::bound_error(limits_.obligations));
        if (auto room = row_room(); !room)
            return runtime::failure(room.error());
        try {
            rows_.push_back({{wal, segment, 0, 0, {}}});
        } catch (const std::bad_alloc&) {
            return runtime::failure(
              detail::path_error(errc::resource_exhausted));
        }
        const auto added = rows_.size() - 1;
        if (last)
            rows_[*last].next = static_cast<std::uint32_t>(added);
        else if (index)
            segments_[*index].rows = static_cast<std::uint32_t>(added);
        return added;
    }
    static void oblige(
      recovery_obligation_row& row,
      std::uint32_t satisfied,
      std::uint32_t pinned,
      std::uint64_t order,
      const std::optional<local_wal_cursor>& begin) noexcept {
        row.value.satisfied += satisfied;
        row.value.pinned += pinned;
        if (pinned != 0 && order < row.first) {
            row.first = order;
            row.value.first_pinned = begin;
        }
    }

    // Room for one more obligation row; the first fragment is made whole at
    // once, so that no row moves.
    runtime::result<void> row_room() {
        if (rows_.size() < rows_.capacity()) return {};
        const auto fragment = chunked_fragment_elements(
          sizeof(recovery_obligation_row));
        const auto before = chunked_allocation_charge(
          budget_, rows_.capacity(), sizeof(recovery_obligation_row));
        const auto after = chunked_allocation_charge(
          budget_,
          rows_.capacity() + fragment,
          sizeof(recovery_obligation_row));
        if (!before) return runtime::failure(before.error());
        if (!after) return runtime::failure(after.error());
        if (
          auto taken = hold_more(
            grown_, budget_, byte_count{after->value() - before->value()});
          !taken)
            return taken;
        try {
            if (rows_.empty()) rows_.reserve(fragment);
        } catch (const std::bad_alloc&) {
            return runtime::failure(
              detail::path_error(errc::resource_exhausted));
        }
        return {};
    }

    seastar::future<runtime::result<bool>> slot(
      std::size_t index,
      runtime::file_position position,
      std::optional<local_wal_cursor> begin,
      std::optional<local_wal_cursor> end,
      std::uint64_t order,
      recovery_slot_evidence evidence,
      bool rewrite = false) {
        auto& state = segments_[index];
        const auto parameters = batch_parameters(evidence);
        const auto& matched = classify_recovery(parameters);
        count_slot(state.report, matched.classification, position);
        // A slot found intact in a run restart writes again.
        if (
          rewrite
          && (matched.classification == recovery_classification::satisfied
              || matched.classification == recovery_classification::materialize))
            ++state.report.rewritten;
        if (begin) {
            // A slot restart fills or adopts below what it publishes is met
            // once that publication is durable; one a sealed root left out
            // is met by that root.
            const bool satisfied = matched.classification
                                     == recovery_classification::satisfied
                                   || matched.classification
                                        == recovery_classification::materialize
                                   || matched.classification
                                        == recovery_classification::discarded;
            auto row = row_for(
              begin->incarnation(), state.target->descriptor.segment, index);
            if (!row) co_return runtime::failure(row.error());
            oblige(
              rows_[*row], satisfied ? 1 : 0, satisfied ? 0 : 1, order, begin);
        }
        co_return co_await deliver(
          recovery_slot_report{
            state.target->descriptor.segment,
            position,
            begin,
            end,
            parameters,
            &matched,
            evidence.difference});
    }
    seastar::future<runtime::result<bool>> slot(
      std::size_t index,
      recovery_record value,
      recovery_slot_evidence evidence,
      bool rewrite = false) {
        std::optional<local_wal_cursor> begin, end;
        if (value.prepare) {
            auto from = begin_of(value);
            if (!from) co_return runtime::failure(from.error());
            auto to = end_of(value);
            if (!to) co_return runtime::failure(to.error());
            begin = *from;
            end = *to;
        }
        co_return co_await slot(
          index, value.position, begin, end, value.order, evidence, rewrite);
    }

    // Whether the run waiting holds nothing but blocks PREPAREs name, each
    // compared with its block: a run of WAL-placed groups.
    bool sourced(const recovery_segment_state& state) const noexcept {
        if (state.waiting.count == 0 && !state.run.folded()) return false;
        if (state.run.misplaced != 0 || state.run.unnamed != 0) return false;
        for (auto at = state.waiting.head; at != recovery_no_record;
             at = records_[at].next)
            if (!records_[at].prepare || !records_[at].block) return false;
        return true;
    }

    // Classifies every waiting slot now that its coverage is known: covered,
    // they are no tail; with `rewrite`, the footer closed a run that restart
    // writes again.
    seastar::future<runtime::result<bool>>
    settle(std::size_t index, bool covered, bool rewrite) {
        auto& state = segments_[index];
        if (state.run.folded()) {
            auto proceed = co_await settle_run(index, covered, rewrite);
            if (!proceed || !*proceed) co_return proceed;
        }
        while (state.waiting.count != 0) {
            const auto waiting = pop_front(state.waiting);
            --waiting_;
            recovery_slot_evidence evidence;
            evidence.prepare = waiting.prepare;
            evidence.block = waiting.block;
            evidence.covered = covered;
            evidence.ordered = true;
            evidence.placed = waiting.placed;
            evidence.difference = static_cast<recovery_copy_difference>(
              waiting.difference);
            auto proceed = co_await slot(index, waiting, evidence, rewrite);
            if (!proceed || !*proceed) co_return proceed;
        }
        co_return true;
    }
    // The run a full pool counted, settled as its slot reports would have been.
    seastar::future<runtime::result<bool>>
    settle_run(std::size_t index, bool covered, bool rewrite) {
        auto& state = segments_[index];
        auto& run = state.run;
        if (!covered && run.prepares)
            co_return runtime::failure(
              detail::path_error(errc::invariant_violation));
        recovery_run_report counted{
          state.target->descriptor.segment, *run.begin, run.end};
        counted.satisfied = covered ? run.identical : 0;
        counted.candidates = covered ? 0 : run.identical;
        counted.conflicts = run.differing + run.misplaced;
        counted.footer_only = covered ? run.unnamed : 0;
        counted.suffix = covered ? 0 : run.unnamed;
        counted.rewritten = rewrite ? counted.satisfied : 0;
        auto& report = state.report;
        report.satisfied += counted.satisfied;
        report.candidates += counted.candidates;
        report.conflicts += counted.conflicts;
        if (run.first_conflict)
            keep_lowest(report.first_conflict, *run.first_conflict);
        report.footer_only += counted.footer_only;
        report.suffix += counted.suffix;
        report.rewritten += counted.rewritten;
        for (auto at = state.rows; at != recovery_no_row; at = rows_[at].next) {
            auto& row = rows_[at];
            oblige(
              row,
              row.folded_satisfied,
              row.folded_pinned,
              row.folded_first,
              row.folded_first_pinned);
        }
        let_go_run(index);
        co_return co_await deliver(counted);
    }
    void let_go_run(std::size_t index) noexcept {
        auto& state = segments_[index];
        for (auto at = state.rows; at != recovery_no_row; at = rows_[at].next) {
            auto& row = rows_[at];
            row.folded_satisfied = 0;
            row.folded_pinned = 0;
            row.folded_first = std::numeric_limits<std::uint64_t>::max();
            row.folded_first_satisfied
              = std::numeric_limits<std::uint64_t>::max();
            row.folded_first_pinned.reset();
            row.folded_satisfied_at.reset();
        }
        state.run = {};
    }

    // A tail walk's slot that a footer may still cover, kept in a record of
    // the pool as the merge's own walks' are (wait()).
    seastar::future<runtime::result<bool>>
    wait_tail(std::size_t index, const recovery_tail_slot& value) {
        recovery_record waiting;
        waiting.position = value.position;
        waiting.order = value.order;
        waiting.prepare = value.evidence.prepare ? 1 : 0;
        waiting.block = value.evidence.block ? 1 : 0;
        waiting.placed = value.evidence.placed ? 1 : 0;
        waiting.ordered = value.evidence.ordered ? 1 : 0;
        waiting.difference = static_cast<std::uint8_t>(
          value.evidence.difference);
        if (value.begin) {
            if (!value.end)
                co_return runtime::failure(
                  detail::path_error(errc::invariant_violation));
            auto file = file_of(value.begin->incarnation());
            if (!file) co_return runtime::failure(file.error());
            waiting.file = *file;
            waiting.wal = value.begin->position();
            waiting.length = static_cast<std::uint32_t>(
              value.end->position().value() - value.begin->position().value());
        }
        if (auto waited = co_await wait(index, waiting); !waited)
            co_return runtime::failure(waited.error());
        co_return true;
    }
    // Where an incarnation lies among the WAL files the merge met.
    runtime::result<std::uint8_t>
    file_of(model::wal_incarnation_id incarnation) const {
        for (std::size_t at = incarnations_.size(); at != 0; --at)
            if (incarnations_[at - 1] == incarnation)
                return static_cast<std::uint8_t>(at - 1);
        return runtime::failure(detail::path_error(errc::invariant_violation));
    }
    // Settles a tail walk's waiting slots: a footer covers them (found intact
    // or, without `intact`, derived; with `run`, closing a run of PREPAREs'
    // blocks), or the walk ended uncovered.
    seastar::future<runtime::result<bool>>
    settle_tail(std::size_t index, std::optional<bool> intact, bool run) {
        auto& state = segments_[index];
        if (state.run.folded()) {
            auto proceed = co_await settle_tail_run(index, intact, run);
            if (!proceed || !*proceed) co_return proceed;
        }
        while (state.waiting.count != 0) {
            const auto waiting = pop_front(state.waiting);
            --waiting_;
            recovery_slot_evidence evidence;
            evidence.prepare = waiting.prepare;
            evidence.block = waiting.block;
            evidence.ordered = waiting.ordered;
            evidence.placed = waiting.placed;
            evidence.covered = intact.value_or(false) && waiting.block;
            evidence.contiguous = intact.has_value();
            evidence.difference = static_cast<recovery_copy_difference>(
              waiting.difference);
            const bool rewrite = intact && run && waiting.prepare
                                 && waiting.block;
            auto proceed = co_await slot(index, waiting, evidence, rewrite);
            if (!proceed || !*proceed) co_return proceed;
        }
        co_return true;
    }
    // A tail walk's run a full pool counted, settled as settle_tail() would
    // have settled its slots.
    seastar::future<runtime::result<bool>> settle_tail_run(
      std::size_t index, std::optional<bool> intact, bool rewrite) {
        auto& state = segments_[index];
        auto& run = state.run;
        recovery_run_report counted{
          state.target->descriptor.segment, *run.begin, run.end};
        const bool covered = intact.has_value();
        const bool found = intact.value_or(false);
        const auto add = [&](
                           recovery_slot_evidence evidence,
                           std::uint32_t n) -> runtime::result<void> {
            if (n == 0) return {};
            const auto& matched = classify_recovery(batch_parameters(evidence));
            switch (matched.classification) {
            case recovery_classification::satisfied:
                counted.satisfied += n;
                break;
            case recovery_classification::materialize:
                counted.materialize += n;
                break;
            case recovery_classification::candidate:
                counted.candidates += n;
                break;
            case recovery_classification::footer_only:
                counted.footer_only += n;
                break;
            case recovery_classification::suffix:
                counted.suffix += n;
                break;
            default:
                return runtime::failure(
                  detail::path_error(errc::invariant_violation));
            }
            return {};
        };
        recovery_slot_evidence identical;
        identical.prepare = identical.block = identical.ordered = true;
        identical.placed = true;
        identical.covered = found;
        identical.contiguous = covered;
        recovery_slot_evidence filled;
        filled.prepare = filled.ordered = filled.placed = true;
        filled.contiguous = covered;
        recovery_slot_evidence unnamed;
        unnamed.block = true;
        unnamed.covered = found;
        for (const auto& [evidence, n] :
             {std::pair{identical, run.identical},
              std::pair{filled, run.filled},
              std::pair{unnamed, run.unnamed}})
            if (auto added = add(evidence, n); !added)
                co_return runtime::failure(added.error());
        if (run.differing + run.misplaced != 0)
            co_return runtime::failure(
              detail::path_error(errc::invariant_violation));
        counted.rewritten = covered && rewrite ? run.identical : 0;
        auto& report = state.report;
        report.satisfied += counted.satisfied;
        report.materialize += counted.materialize;
        report.candidates += counted.candidates;
        report.footer_only += counted.footer_only;
        report.suffix += counted.suffix;
        report.rewritten += counted.rewritten;
        for (auto at = state.rows; at != recovery_no_row; at = rows_[at].next) {
            auto& row = rows_[at];
            if (covered)
                oblige(row, row.folded_satisfied, 0, row.folded_first, {});
            else
                oblige(
                  row,
                  0,
                  row.folded_satisfied,
                  row.folded_first_satisfied,
                  row.folded_satisfied_at);
        }
        let_go_run(index);
        co_return co_await deliver(counted);
    }
    // What a segment's tail walk found, once the proving pass finished it.
    void walked(std::size_t index, const recovery_tail_outcome& outcome) {
        auto& state = segments_[index];
        auto& tail = *state.walked;
        auto& report = state.report;
        tail.boundary = outcome.boundary;
        tail.blocks = outcome.blocks;
        tail.footers = outcome.footers;
        tail.rewritten = outcome.rewritten;
        report.boundary = outcome.boundary;
        report.content_end = outcome.content_end;
        report.file_bytes = outcome.file_bytes;
        report.stop = outcome.stop;
        report.verdict = outcome.verdict;
        report.repaired = outcome.repaired;
        report.blocks = outcome.blocks;
        report.footers = outcome.footers;
    }

    // Keeps a slot waiting for coverage in a record; a full pool first counts
    // every open run (fold()).
    seastar::future<runtime::result<void>>
    wait(std::size_t index, recovery_record value) {
        auto taken = take_record();
        if (!taken) co_return runtime::failure(taken.error());
        if (!*taken) {
            if (auto folded = fold(); !folded) co_return folded;
            taken = take_record();
            if (!taken) co_return runtime::failure(taken.error());
            if (!*taken)
                co_return runtime::failure(
                  detail::path_error(errc::invariant_violation));
        }
        value.waiting = 1;
        records_[**taken] = value;
        push_back(segments_[index].waiting, **taken);
        ++waiting_;
        co_return runtime::result<void>{};
    }
    // Counts every open run instead of keeping its waiting slots: each
    // segment's slots after its newest verified footer (fold_run()).
    runtime::result<void> fold() {
        for (std::size_t i = 0; i < segments_.size(); ++i)
            if (segments_[i].waiting.count != 0)
                if (auto folded = fold_run(i); !folded) return folded;
        return {};
    }
    // Each PREPARE of a tail walk's run is satisfied once a footer covers the
    // run, and pinned if the walk ends first.
    runtime::result<void> fold_run(std::size_t index) {
        auto& state = segments_[index];
        auto& run = state.run;
        const bool tail = state.walked != nullptr;
        while (state.waiting.count != 0) {
            const auto waiting = pop_front(state.waiting);
            --waiting_;
            if (!run.begin) run.begin = waiting.position;
            run.end = waiting.position;
            if (!waiting.prepare) {
                ++run.unnamed;
                continue;
            }
            auto entry = entry_of(waiting);
            if (!entry) return runtime::failure(entry.error());
            extend_tail(run.prepares, *entry);
            const bool identical = waiting.block
                                   && static_cast<recovery_copy_difference>(
                                        waiting.difference)
                                        == recovery_copy_difference::none;
            if (identical)
                ++run.identical;
            else if (tail && !waiting.block)
                ++run.filled;
            else {
                if (waiting.block)
                    ++run.differing;
                else
                    ++run.misplaced;
                keep_lowest(run.first_conflict, waiting.position);
            }
            auto row = row_for(
              incarnations_[waiting.file],
              state.target->descriptor.segment,
              index);
            if (!row) return runtime::failure(row.error());
            auto& counted = rows_[*row];
            if (identical || tail) {
                ++counted.folded_satisfied;
                if (waiting.order < counted.folded_first_satisfied) {
                    counted.folded_first_satisfied = waiting.order;
                    counted.folded_satisfied_at = entry->begin;
                }
            } else {
                ++counted.folded_pinned;
                if (waiting.order < counted.folded_first) {
                    counted.folded_first = waiting.order;
                    counted.folded_first_pinned = entry->begin;
                }
            }
        }
        return {};
    }

    // Adds a PREPARE after the newest verified footer to the segment's tail
    // span once its walk has ended; the tail passes read it again from the WAL.
    runtime::result<void>
    defer(std::size_t index, const recovery_record& queued) {
        auto entry = entry_of(queued);
        if (!entry) return runtime::failure(entry.error());
        extend_tail(segments_[index].tail, *entry);
        return {};
    }
    // The walk stopped: the PREPAREs of its run become the first of the
    // segment's tail, whose walk settles that run again, so nothing else of the
    // run is kept. A run with no PREPARE keeps its blocks no PREPARE names for
    // the report.
    runtime::result<void> stopped_walk(std::size_t index) {
        auto& state = segments_[index];
        auto& run = state.run;
        state.tail = run.prepares;
        for (auto at = state.waiting.head; at != recovery_no_record;
             at = records_[at].next)
            if (records_[at].prepare) {
                auto entry = entry_of(records_[at]);
                if (!entry) return runtime::failure(entry.error());
                extend_tail(state.tail, *entry);
            }
        if (!state.tail) return {};
        let_go_run(index);
        while (state.waiting.count != 0) {
            static_cast<void>(pop_front(state.waiting));
            --waiting_;
        }
        return {};
    }

    cursor* walk_of(std::size_t index) noexcept {
        const auto at = segments_[index].cursor;
        return at == recovery_no_cursor ? nullptr : &cursors_[at];
    }

    // Closes the walk, if open; with `settles`, its write first writes what is
    // owed. A close answers its file's first failed write, the segment's to
    // answer, not the merge's.
    seastar::future<runtime::result<void>>
    unload(std::size_t index, bool settles = true) {
        auto* open = walk_of(index);
        if (!open) co_return runtime::result<void>{};
        auto& walk = *open;
        auto& state = segments_[index];
        walk.current.reset();
        runtime::first_failure failed;
        if (walk.writer && settles && walk.file) {
            auto write = writes_to(index);
            auto read = reads_from(index);
            if (
              auto settled = co_await walk.writer->settle(write, read);
              !settled)
                unwritten(index, settled.error());
        }
        walk.writer.reset();
        if (walk.scanner) {
            co_await walk.scanner->close();
            walk.scanner.reset();
        }
        if (walk.file) {
            try {
                auto closed = co_await walk.file->close();
                if (!closed && !state.write_failure) failed.observe(closed);
            } catch (...) {
                failed.observe(std::current_exception());
            }
            walk.file.reset();
        }
        walk.handle.reset();
        walk.target.reset();
        state.cursor = recovery_no_cursor;
        if (failed.failed()) walk_failed(index);
        co_return failed.outcome();
    }
    // Suspends the walk where it stands, to open another, then closes it
    // (recovery_run_writer::suspend()).
    seastar::future<runtime::result<void>> suspend(std::size_t index) {
        auto& walk = *walk_of(index);
        auto& state = segments_[index];
        auto at = walk.scanner->position(
          walk.current ? segment_scan_resume::returned
                       : segment_scan_resume::after);
        if (!at) co_return runtime::failure(at.error());
        state.suspended.emplace(std::move(*at));
        if (walk.writer && walk.file) {
            auto write = writes_to(index);
            auto read = reads_from(index);
            if (
              auto suspended = co_await walk.writer->suspend(write, read);
              !suspended)
                unwritten(index, suspended.error());
            else if (state.writable) {
                const auto unit = state.history->alignment.bytes().value();
                state.written = std::max(
                  state.written,
                  runtime::file_position{
                    state.processed.value() / unit * unit});
            }
        }
        co_return co_await unload(index, false);
    }

    // The walk's own operation on its segment's file failed the merge
    // (recovery_tails).
    void walk_failed(std::size_t index) noexcept {
        if (!tails_.walk_failure) tails_.walk_failure = index;
    }

    // A write of the segment's failed: the merge writes no more of it, and
    // its publication answers that failure, as it would its own.
    void unwritten(std::size_t index, const runtime::operation_error& why) {
        auto& state = segments_[index];
        if (!state.write_failure) state.write_failure = why;
        state.writable = false;
        if (auto* walk = walk_of(index)) walk->writer.reset();
    }

    // The run being walked is not written again: what the walk's write owes is
    // written, and the rest let go.
    seastar::future<runtime::result<void>> unwritable(std::size_t index) {
        auto& state = segments_[index];
        auto* walk = walk_of(index);
        if (!state.writable) co_return runtime::result<void>{};
        state.writable = false;
        if (!walk || !walk->writer) co_return runtime::result<void>{};
        auto write = writes_to(index);
        auto read = reads_from(index);
        if (auto settled = co_await walk->writer->settle(write, read); !settled)
            unwritten(index, settled.error());
        co_return runtime::result<void>{};
    }

    // The open walk's writes go to its file, which it reads only for the head
    // of the unit a suspension left it in.
    auto writes_to(std::size_t index) {
        return [file = &*walk_of(index)->file](
                 runtime::file_position at, bytes::fragmented_buffer data) {
            return detail::write_whole(*file, at, std::move(data));
        };
    }
    auto reads_from(std::size_t index) {
        return [file = &*walk_of(index)->file](
                 runtime::file_position at, byte_count length) {
            return detail::read_surviving(*file, at, length);
        };
    }

    // Adds `object` at `at` to the write the walk assembles; writes what
    // reached a whole write.
    seastar::future<runtime::result<void>> assemble(
      std::size_t index,
      runtime::file_position at,
      const bytes::fragmented_buffer& object) {
        auto& state = segments_[index];
        auto* walk = walk_of(index);
        if (!state.writable || !walk || !walk->writer)
            co_return runtime::result<void>{};
        const auto next = walk->writer->next();
        if (!next || *next < at) co_return co_await unwritable(index);
        auto write = writes_to(index);
        if (
          auto added = co_await walk->writer->add(write, at, object); !added) {
            unwritten(index, added.error());
            co_return runtime::result<void>{};
        }
        if (const auto first = walk->writer->first())
            state.written = std::max(state.written, *first);
        co_return runtime::result<void>{};
    }

    // A free cursor: one no walk is open in, else the least recently
    // advanced open walk's, which is suspended first.
    seastar::future<runtime::result<std::uint8_t>> free_cursor() {
        std::uint8_t oldest = 0;
        for (std::uint8_t at = 0; at < cursors_.size(); ++at) {
            if (!cursors_[at].target) co_return at;
            if (cursors_[at].used < cursors_[oldest].used) oldest = at;
        }
        if (auto closed = co_await suspend(*cursors_[oldest].target); !closed)
            co_return runtime::failure(closed.error());
        co_return oldest;
    }

    // Opens the walk at its pin, or resumes it where a suspension left it, in a
    // free cursor.
    seastar::future<runtime::result<void>> load(std::size_t index) {
        if (auto* open = walk_of(index)) {
            open->used = ++clock_;
            co_return runtime::result<void>{};
        }
        auto at = co_await free_cursor();
        if (!at) co_return runtime::failure(at.error());
        auto& walk = cursors_[*at];
        walk.used = ++clock_;
        auto& state = segments_[index];
        auto handle = budget_.try_reserve(
          limits_.segment.metadata.execution_bytes);
        if (!handle) co_return runtime::failure(handle.error());
        walk.handle.emplace(std::move(*handle));
        walk.target = static_cast<std::uint32_t>(index);
        state.cursor = *at;
        const bool writes = writes_ == recovery_writes::rewrite
                            && !state.write_failure;
        auto opened = co_await open_local_segment_data(
          files_,
          ownership_,
          *state.device,
          shard_,
          *state.history,
          *walk.handle,
          work_,
          writes ? runtime::file_access::read_write
                 : runtime::file_access::read_only);
        if (!opened) co_return runtime::failure(opened.error());
        walk.file.emplace(std::move(*opened));
        // The write's staging is bounded while the file is idle, before the
        // scanner reads, and sized to the extent from the pin's end to what the
        // file holds now.
        if (writes) {
            auto size = co_await walk.file->size();
            if (!size) co_return runtime::failure(size.error());
            const auto unit = state.history->alignment.bytes().value();
            const auto from = footer_start(state).value() / unit * unit;
            const auto to = (*size + unit - 1) / unit * unit;
            const auto write_bytes = recovery_write_size(
              state.history->alignment,
              limits_.write_bytes,
              to > from ? to - from : 0);
            auto staging = recovery_run_writer::file_staging(
              budget_, *walk.file, state.history->alignment, write_bytes);
            if (!staging) co_return runtime::failure(staging.error());
            auto writer = recovery_run_writer::make(
              budget_, state.history->alignment, write_bytes, *staging);
            if (!writer) co_return runtime::failure(writer.error());
            walk.writer.emplace(std::move(*writer));
        }
        const bool resumed = state.suspended.has_value();
        auto made = resumed ? co_await segment_scanner::make(
                                *walk.file,
                                budget_,
                                *state.history,
                                *state.suspended,
                                limits_.segment,
                                work_)
                            : co_await segment_scanner::make(
                                *walk.file,
                                budget_,
                                *state.history,
                                state.resume,
                                limits_.segment,
                                work_);
        if (!made) co_return runtime::failure(made.error());
        walk.scanner = std::move(*made);
        if (resumed) {
            ++reloads_;
            state.suspended.reset();
        }
        // A resumed walk assembles again from the unit boundary its suspension
        // wrote through.
        if (walk.writer && state.writable) {
            if (auto started = walk.writer->start(state.written); !started)
                co_return runtime::failure(started.error());
            if (resumed) {
                auto write = writes_to(index);
                auto read = reads_from(index);
                if (
                  auto copied = co_await walk.writer->copy(
                    write, read, state.processed);
                  !copied)
                    unwritten(index, copied.error());
            }
        }
        co_return runtime::result<void>{};
    }

    runtime::file_position footer_start(const recovery_segment_state& state) {
        return state.target->pin ? footer_end(*state.target->pin)
                                 : state.history->data_start;
    }

    // The next unprocessed object, or false once the walk has ended; a resumed
    // walk reads nothing again.
    seastar::future<runtime::result<bool>> next_object(std::size_t index) {
        auto& state = segments_[index];
        if (const auto* open = walk_of(index); open && open->current)
            co_return true;
        if (state.stopped) co_return false;
        if (auto loaded = co_await load(index); !loaded) {
            walk_failed(index);
            co_return runtime::failure(loaded.error());
        }
        auto& walk = *walk_of(index);
        if (walk.current) co_return true;
        auto next = co_await walk.scanner->next(work_);
        if (!next) {
            walk_failed(index);
            co_return runtime::failure(next.error());
        }
        if (!*next) {
            // What survives after the damage still proves how far the
            // segment was certified.
            if (auto proved = co_await walk.scanner->prove(work_); !proved) {
                walk_failed(index);
                co_return runtime::failure(proved.error());
            }
            state.stopped = true;
            state.ended = walk.scanner->report();
            if (auto stopped = stopped_walk(index); !stopped)
                co_return runtime::failure(stopped.error());
            if (auto closed = co_await unload(index); !closed)
                co_return runtime::failure(closed.error());
            co_return false;
        }
        const auto& object = **next;
        // Every object before the first unconsumed one was processed.
        if (scanned_begin(object) != state.processed)
            co_return runtime::failure(
              detail::path_error(errc::invariant_violation));
        walk.current = object;
        co_return true;
    }

    // Consumes the current object: a block waits for coverage, a footer covers
    // every waiting slot.
    seastar::future<runtime::result<bool>> process(std::size_t index) {
        auto& state = segments_[index];
        auto& walk = *walk_of(index);
        const auto object = *walk.current;
        walk.current.reset();
        state.processed = scanned_end(object);
        if (object.block) {
            // A block no PREPARE names: its run has one copy.
            if (auto stopped = co_await unwritable(index); !stopped)
                co_return runtime::failure(stopped.error());
            recovery_record waiting;
            waiting.position = scanned_begin(object);
            waiting.block = 1;
            if (auto waited = co_await wait(index, waiting); !waited)
                co_return runtime::failure(waited.error());
            co_return true;
        }
        auto closed = co_await close_run(index, object);
        if (!closed) co_return runtime::failure(closed.error());
        state.resume = object.footer->footer;
        co_return co_await settle(index, true, *closed);
    }

    // A verified footer closes the run being walked; a run of blocks each found
    // identical to its PREPARE is written again with its footer. True when the
    // run is one restart writes again.
    seastar::future<runtime::result<bool>>
    close_run(std::size_t index, const segment_scanned_object& object) {
        auto& state = segments_[index];
        auto& walk = *walk_of(index);
        const auto& footer = object.footer->footer;
        const bool rewrite = state.writable && sourced(state);
        if (rewrite && walk.writer) {
            if (!object.footer_bytes)
                co_return runtime::failure(
                  detail::path_error(errc::invariant_violation));
            if (
              auto added = co_await assemble(
                index, footer.position(), *object.footer_bytes);
              !added)
                co_return runtime::failure(added.error());
            if (walk.writer) walk.writer->owe();
        } else if (auto stopped = co_await unwritable(index); !stopped) {
            co_return runtime::failure(stopped.error());
        }
        const bool written = rewrite && state.writable;
        state.writable = !state.write_failure;
        state.written = footer_end(footer);
        if (walk.writer)
            if (auto started = walk.writer->start(state.written); !started)
                co_return runtime::failure(started.error());
        co_return written;
    }

    // Moves the walk to the first object at or after `position`, processing
    // everything before it.
    seastar::future<runtime::result<bool>>
    advance(std::size_t index, runtime::file_position position) {
        for (;;) {
            auto more = co_await next_object(index);
            if (!more) co_return runtime::failure(more.error());
            if (!*more) co_return true;
            if (scanned_begin(*walk_of(index)->current) >= position)
                co_return true;
            auto proceed = co_await process(index);
            if (!proceed || !*proceed) co_return proceed;
        }
    }

    seastar::future<runtime::result<bool>>
    on_prepare(const wal_scanned_prepare& value) {
        const auto& stamps = value.claims.stamps;
        // An intact PREPARE after the head's content: its target's stamp is
        // evidence, nothing else of it.
        if (value.survival) {
            if (auto index = catalog_->find(value.claims.target)) {
                auto& proven = segments_[*index].proven;
                proven = std::max(proven, stamps.target_certified_end);
            }
            co_return true;
        }
        const auto order = order_++;
        if (value.resolution != wal_target_resolution::resolved) {
            const auto& claims = value.claims;
            const auto index = catalog_->find(claims.target);
            if (index) {
                auto& report = segments_[*index].report;
                ++report.unresolved;
                if (value.resolution == wal_target_resolution::misplaced) {
                    ++report.misplaced;
                    keep_lowest(report.first_misplaced, claims.target_position);
                }
            }
            auto row = row_for(value.begin.incarnation(), claims.target, index);
            if (!row) co_return runtime::failure(row.error());
            oblige(rows_[*row], 0, 1, order, value.begin);
            co_return co_await deliver(
              recovery_unresolved_report{
                value.begin,
                value.end,
                value.resolution,
                claims.target,
                claims.target_position});
        }
        const auto& prepare = *value.prepare;
        const auto placement = prepare.target();
        const auto index = catalog_->find(placement.segment());
        if (!index)
            co_return runtime::failure(
              detail::path_error(errc::invariant_violation));
        if (auto started = start(*index, *value.target); !started)
            co_return runtime::failure(started.error());
        auto file = wal_file(value);
        if (!file) co_return runtime::failure(file.error());
        if (order > maximum_recovery_order)
            co_return runtime::failure(detail::path_error(errc::out_of_range));
        auto& state = segments_[*index];
        state.proven = std::max(state.proven, stamps.target_certified_end);
        const auto at = placement.position();
        const bool ordered = !state.last_target || at > *state.last_target;
        if (ordered) {
            state.last_target = at;
            state.last_child = prepare.batch().bytes().size();
        }
        recovery_record queued;
        queued.position = at;
        queued.wal = value.begin.position();
        queued.length = static_cast<std::uint32_t>(
          value.end.position().value() - value.begin.position().value());
        queued.order = order;
        queued.file = *file;
        queued.prepare = 1;
        queued.ordered = ordered ? 1 : 0;
        // Only a slot the walk will compare with a block keeps the digest of
        // its copy's identity: not one inside pinned evidence, after a
        // sealed root or out of WAL order.
        const auto& pin = state.target->pin;
        if (
          ordered && !(pin && at < footer_end(*pin))
          && state.target->state != local_object_state::sealed) {
            auto child = co_await detail::hash_exact(
              prepare.batch().bytes(), work_, {});
            if (!child)
                co_return runtime::failure(
                  detail::path_error(child.error().code()));
            queued.identity = recovery_identity_digest(
              recovery_identity(prepare, *child));
            queued.identified = 1;
        }
        if (state.queued.count == limits_.pending) {
            auto served = co_await serve(*index);
            if (!served || !*served) co_return served;
        }
        auto taken = take_record();
        if (!taken) co_return runtime::failure(taken.error());
        if (!*taken) {
            // A full pool runs every queue, then counts every open run while
            // more than half of it still waits.
            auto drained = co_await drain();
            if (!drained || !*drained) co_return drained;
            taken = take_record();
            if (!taken) co_return runtime::failure(taken.error());
            if (!*taken)
                co_return runtime::failure(
                  detail::path_error(errc::invariant_violation));
        }
        records_[**taken] = queued;
        push_back(segments_[*index].queued, **taken);
        co_return true;
    }
    // The place of a resolved PREPARE's WAL file among those the merge met,
    // first met here.
    runtime::result<std::uint8_t> wal_file(const wal_scanned_prepare& value) {
        const auto incarnation = value.begin.incarnation();
        if (incarnations_.empty() || incarnations_.back() != incarnation) {
            if (incarnations_.size() == maximum_recovery_record_files)
                return runtime::failure(detail::path_error(errc::out_of_range));
            incarnations_.push_back(incarnation);
            if (
              auto kept = keep_file(
                {incarnation,
                 value.prepare->wal().alignment(),
                 value.prepare->profile(),
                 value.data_start});
              !kept)
                return runtime::failure(kept.error());
        }
        return static_cast<std::uint8_t>(incarnations_.size() - 1);
    }
    // Where a tail walk reads this file's PREPAREs again: once for each.
    runtime::result<void> keep_file(recovery_tail_file value) {
        if (
          !tails_.files.empty()
          && tails_.files.back().incarnation == value.incarnation)
            return {};
        return tails_.files.push(value, budget_, tails_.held);
    }

    // Runs every segment's queue in target order: the pool is full.
    seastar::future<runtime::result<bool>> drain() {
        for (std::size_t i = 0; i < segments_.size(); ++i)
            if (segments_[i].queued.count != 0) {
                auto served = co_await serve(i);
                if (!served || !*served) co_return served;
            }
        if (waiting_ > limits_.records / 2)
            if (auto folded = fold(); !folded)
                co_return runtime::failure(folded.error());
        co_return true;
    }

    // Runs a segment's walk through its queued PREPAREs in WAL order. False
    // once the visitor stops.
    seastar::future<runtime::result<bool>> serve(std::size_t index) {
        auto& queued = segments_[index].queued;
        while (queued.count != 0) {
            auto proceed = co_await reconcile(index, pop_front(queued));
            if (!proceed || !*proceed) co_return proceed;
        }
        co_return true;
    }

    // How the block at a queued slot differs from its PREPARE: nothing when
    // their digests agree, else as that PREPARE, read again from the WAL, says.
    seastar::future<runtime::result<recovery_copy_difference>> difference_of(
      std::size_t index, recovery_record queued, const segment_block& block) {
        auto same = co_await recovery_identity_matches(
          queued.identity, block, work_);
        if (!same) co_return runtime::failure(same.error());
        if (*same) co_return recovery_copy_difference::none;
        auto entry = entry_of(queued);
        if (!entry) co_return runtime::failure(entry.error());
        const auto& state = segments_[index];
        const auto& history = *state.history;
        co_return co_await difference_from_wal(
          files_,
          ownership_,
          wal_device_,
          shard_,
          tails_,
          *entry,
          wal_target{
            history.segment,
            history.alignment,
            history.data_start,
            history.profile,
            state.device->owner.device()},
          block,
          budget_,
          work_);
    }

    // One queued PREPARE's slot against its segment's walk.
    seastar::future<runtime::result<bool>>
    reconcile(std::size_t index, recovery_record queued) {
        auto& state = segments_[index];
        const auto at = queued.position;
        recovery_slot_evidence evidence;
        evidence.prepare = true;
        evidence.ordered = queued.ordered != 0;
        const auto& pin = state.target->pin;
        // A slot at or after a sealed root is one the seal left out: its
        // decision discarded every candidate there. The WAL keeps the PREPARE
        // until a cut passes it, so a start after a crash in between finds it
        // here.
        if (
          state.target->state == local_object_state::sealed
          && at >= pin->position()) {
            evidence.excluded = true;
            co_return co_await slot(index, queued, evidence);
        }
        // A slot inside pinned evidence gets a layout check only: it must
        // start before the pinned footer or sealed root.
        if (pin && at < footer_end(*pin)) {
            evidence.pinned = true;
            evidence.covered = true;
            evidence.placed = at < pin->position();
            co_return co_await slot(index, queued, evidence);
        }
        if (!queued.ordered) {
            // The walk only moves forward, so an earlier target is compared
            // with what is still known: certified bytes have no unmatched slot
            // start, and a waiting block may start there.
            evidence.covered = at < certified_end(state);
            if (!evidence.covered)
                for (auto waiting = state.waiting.head;
                     waiting != recovery_no_record;
                     waiting = records_[waiting].next)
                    if (
                      records_[waiting].block
                      && records_[waiting].position == at)
                        evidence.block = true;
            evidence.placed = evidence.block;
            co_return co_await slot(index, queued, evidence);
        }
        auto moved = co_await advance(index, at);
        if (!moved || !*moved) co_return moved;
        if (state.stopped) {
            // Inside certified content the slot starts within another
            // object. After it, the tail walk settles the slot.
            if (at < certified_end(state)) {
                evidence.covered = true;
                co_return co_await slot(index, queued, evidence);
            }
            if (auto deferred = defer(index, queued); !deferred)
                co_return runtime::failure(deferred.error());
            co_return true;
        }
        // A walk that has not stopped holds the object at or after the slot.
        auto& walk = *walk_of(index);
        const auto& current = *walk.current;
        if (scanned_begin(current) == at && current.block) {
            if (!queued.identified)
                co_return runtime::failure(
                  detail::path_error(errc::invariant_violation));
            auto difference = co_await difference_of(
              index, queued, *current.block);
            if (!difference) co_return runtime::failure(difference.error());
            // Written again from the bytes just compared, while the scanner
            // still holds them; a block that differs is not.
            auto assembled = *difference == recovery_copy_difference::none
                               ? co_await assemble(
                                   index, at, current.block->bytes())
                               : co_await unwritable(index);
            if (!assembled) co_return runtime::failure(assembled.error());
            auto matched = queued;
            matched.block = 1;
            matched.placed = 1;
            matched.difference = static_cast<std::uint8_t>(*difference);
            state.processed = scanned_end(current);
            walk.current.reset();
            if (auto waited = co_await wait(index, matched); !waited)
                co_return runtime::failure(waited.error());
            co_return true;
        }
        if (scanned_begin(current) == at) {
            // A verified footer occupies the slot.
            auto proceed = co_await process(index);
            if (!proceed || !*proceed) co_return proceed;
            evidence.covered = true;
            co_return co_await slot(index, queued, evidence);
        }
        // The slot starts inside the last processed object.
        if (at < certified_end(state)) {
            evidence.covered = true;
            co_return co_await slot(index, queued, evidence);
        }
        // A PREPARE whose slot holds no block.
        if (auto stopped = co_await unwritable(index); !stopped)
            co_return runtime::failure(stopped.error());
        if (auto waited = co_await wait(index, queued); !waited)
            co_return runtime::failure(waited.error());
        co_return true;
    }

    seastar::future<runtime::result<void>> on_file(const wal_file_scan& value) {
        if (
          auto kept = keep_file(
            {value.incarnation,
             value.alignment,
             value.profile,
             value.data_start});
          !kept)
            co_return runtime::failure(kept.error());
        const bool rotated = value.sealed_end.has_value();
        const auto region = [&](
                              runtime::file_position begin,
                              runtime::file_position end,
                              bool slack,
                              bool damage,
                              bool certified) {
            const auto parameters = region_parameters(slack, damage, certified);
            return recovery_region_report{
              value.incarnation,
              std::nullopt,
              begin,
              end,
              parameters,
              &classify_recovery(parameters)};
        };
        std::array<std::optional<recovery_region_report>, 3> regions;
        if (value.begin < value.content_end)
            regions[0] = region(
              value.begin, value.content_end, false, false, rotated);
        if (value.stop != wal_scan_stop::end) {
            // A rotated file's damage lies inside its sealed prefix; the
            // head's is certified when a stamp proves it was.
            const runtime::file_position end{
              rotated
                ? std::max(value.sealed_end->value(), value.content_end.value())
                : std::max(value.file_bytes, value.content_end.value())};
            regions[1] = region(
              value.content_end,
              end,
              false,
              true,
              rotated || value.content_end < value.proven_end);
        }
        if (rotated && value.slack.value() != 0)
            regions[2] = region(
              *value.sealed_end,
              runtime::file_position{value.file_bytes},
              true,
              value.nonzero_slack,
              false);
        for (const auto& item : regions) {
            if (!item) continue;
            auto proceed = co_await deliver(*item);
            if (!proceed) co_return runtime::failure(proceed.error());
            if (!*proceed) break;
        }
        co_return runtime::result<void>{};
    }

    recovery_region_report segment_region(
      std::size_t index,
      runtime::file_position begin,
      runtime::file_position end,
      bool damage,
      bool certified,
      bool filled = false) const {
        const auto parameters = region_parameters(
          false, damage, certified, filled);
        return recovery_region_report{
          std::nullopt,
          segments_[index].report.segment,
          begin,
          end,
          parameters,
          &classify_recovery(parameters)};
    }

    // Serves the segment's queue, walks the rest of it, then reports it; a
    // segment with a tail goes on with its tail walk.
    seastar::future<runtime::result<bool>> finish_segment(std::size_t index) {
        auto& state = segments_[index];
        auto& report = state.report;
        if (auto served = co_await serve(index); !served || !*served)
            co_return served;
        if (state.target->state == local_object_state::sealed)
            co_return co_await deliver(report);
        if (!state.history) {
            auto found = co_await (*catalog_)(state.target->descriptor.segment);
            if (!found) co_return runtime::failure(found.error());
            if (!*found)
                co_return runtime::failure(
                  detail::path_error(errc::invariant_violation));
            if (auto started = start(index, **found); !started)
                co_return runtime::failure(started.error());
        }
        auto moved = co_await advance(
          index,
          runtime::file_position{std::numeric_limits<std::uint64_t>::max()});
        if (!moved || !*moved) co_return moved;
        // The walk ended, and with it the merge's writes of the segment.
        if (state.write_failure)
            if (
              auto kept = tails_.failures.push(
                {index, *state.write_failure}, budget_, tails_.held);
              !kept)
                co_return runtime::failure(kept.error());
        const auto& ended = state.ended;
        report.scanned = true;
        report.proven_end = std::max(state.proven, ended.proven_end);
        if (state.tail) {
            // Its slots are settled again by the proving tail pass from its
            // recovered boundary; with a damaged pin, the pass reports each
            // PREPARE of its tail a candidate. Its report waits for the pass.
            if (ended.verdict != segment_scan_verdict::corrupt) {
                let_go_run(index);
                while (state.waiting.count != 0) {
                    static_cast<void>(pop_front(state.waiting));
                    --waiting_;
                }
                state.tail->last_child = state.last_child;
                const auto& descriptor = state.target->descriptor;
                if (
                  auto kept = tails_.segments.push(
                    {index,
                     *state.history,
                     state.device->owner.device(),
                     state.resume,
                     runtime::file_position{
                       descriptor.maximum_data_bytes.value()},
                     report.proven_end,
                     *state.tail,
                     std::nullopt,
                     0,
                     0,
                     0},
                    budget_,
                    tails_.held);
                  !kept)
                    co_return runtime::failure(kept.error());
                state.walked = &tails_.segments.back();
            } else {
                state.reported = true;
            }
            co_return true;
        }
        co_return co_await complete_segment(index);
    }

    // The rest of a segment's items once its walks have ended.
    seastar::future<runtime::result<bool>> complete_segment(std::size_t index) {
        auto& state = segments_[index];
        auto& report = state.report;
        const auto& ended = state.ended;
        // Blocks after the boundary with no PREPARE: suffix.
        if (
          auto settled = co_await settle(index, false, false);
          !settled || !*settled)
            co_return settled;
        if (auto proceed = co_await content(index); !proceed || !*proceed)
            co_return proceed;
        report.boundary = ended.boundary;
        report.content_end = ended.content_end;
        report.file_bytes = ended.file_bytes;
        report.stop = ended.stop;
        report.verdict = ended.verdict;
        if (certified_end(state) < report.proven_end)
            report.verdict = segment_scan_verdict::corrupt;
        if (ended.stop != segment_scan_stop::end) {
            const runtime::file_position end{
              std::max(ended.file_bytes, ended.content_end.value())};
            auto proceed = co_await deliver(segment_region(
              index,
              ended.content_end,
              end,
              true,
              ended.content_end < report.proven_end));
            if (!proceed || !*proceed) co_return proceed;
        }
        co_return co_await deliver(report);
    }

    // The verified content before the segment's first damage.
    seastar::future<runtime::result<bool>> content(std::size_t index) {
        const auto& state = segments_[index];
        const auto data_start = state.history->data_start;
        const auto end = state.ended.content_end;
        if (data_start >= end) co_return true;
        co_return co_await deliver(
          segment_region(index, data_start, end, false, true));
    }

    Backend& files_;
    Owner& ownership_;
    std::span<const local_device_spec> devices_;
    const local_device_spec& wal_device_;
    std::uint32_t shard_;
    table_view<recovery_target> targets_;
    workload_budget& budget_;
    recovery_merge_limits limits_;
    codec::cooperative_work& work_;
    Visitor& visit_;
    std::uint64_t skip_;
    codec::content_digest binding_;
    recovery_tails& tails_;
    recovery_writes writes_;
    // The fixed tables, and what the obligation rows grew to.
    std::optional<workload_reservation> held_, grown_;
    seastar::chunked_vector<local_wal_target_entry> entries_;
    std::unique_ptr<catalog_type> catalog_;
    seastar::chunked_vector<recovery_segment_state> segments_;
    // The walks open at once: a target names its cursor while its walk is
    // open (walk_of()).
    seastar::chunked_vector<cursor> cursors_;
    seastar::chunked_vector<recovery_obligation_row> rows_;
    // The pool every segment's queue and waiting slots take their records
    // from, the first free one, and how many wait; and the WAL files they
    // lie in, in the order the scan met them.
    seastar::chunked_vector<recovery_record> records_;
    std::uint32_t free_{recovery_no_record};
    std::uint64_t waiting_{0};
    seastar::chunked_vector<model::wal_incarnation_id> incarnations_;
    std::uint64_t ordinal_{0}, delivered_{0}, order_{0}, clock_{0};
    std::uint32_t reloads_{0};
    bool stopped_{false};
};
} // namespace detail

// What a restart's merge works over: its targets, of them those not sealed
// (only they are walked or have a tail), the WAL files its chain may hold, and
// the obligation rows it may rebuild (recovery_merge_limits::obligations at
// most).
struct recovery_merge_shape final {
    std::size_t targets{0}, unsealed{0};
    std::uint64_t files{0};
    std::size_t rows{0};
};
// The most reconcile_local_recovery() holds of `budget` at once over `shape`
// with `limits` over objects no larger than `objects`, beside what its
// visitor holds: its
// tables and catalog, its obligation rows and the tails it keeps for its
// caller, and the larger of its WAL scan, with a walk open in each cursor
// and either one PREPARE read again to name a difference or one target
// resolved, and its proving pass (by then every walk has ended and the scan
// is closed).
[[nodiscard]] inline runtime::result<workload_charge> recovery_merge_charge(
  const workload_budget& budget,
  const recovery_merge_limits& limits,
  byte_count objects,
  const recovery_merge_shape& shape,
  recovery_writes writes) {
    if (auto valid = limits.validate(); !valid)
        return runtime::failure(valid.error());
    const auto tables = detail::recovery_merge_tables(
      budget, limits, shape.targets);
    const auto catalog = local_wal_target_catalog_bytes(budget, shape.targets);
    const auto members = detail::recovery_tail_members_bytes(
      budget, shape.unsealed);
    if (!tables) return runtime::failure(tables.error());
    if (!catalog) return runtime::failure(catalog.error());
    if (!members) return runtime::failure(members.error());
    const auto held = reservation_units(budget, *tables);
    const auto listed = reservation_units(budget, *catalog);
    const auto rows = detail::recovery_obligation_rows_charge(
      budget, std::min<std::size_t>(shape.rows, limits.obligations));
    const auto kept = recovery_tails::charge(
      budget, shape.unsealed, shape.files, shape.unsealed);
    auto wal = limits.wal;
    wal.prove = true;
    const auto scan = wal_scan_charge(budget, wal, objects, shape.files);
    const auto walk = segment_walk_charge(budget, limits.segment, objects);
    const auto run = writes == recovery_writes::rewrite
                       ? detail::recovery_run_writer::charge(
                           budget, limits.write_bytes)
                       : runtime::result<workload_charge>{workload_charge{}};
    const auto difference = detail::difference_from_wal_charge(
      budget, limits.wal, objects);
    const auto resolve = resolve_segment_charge(budget, limits.wal.metadata);
    const auto table = reservation_units(budget, *members);
    recovery_tails tails;
    bound_tails(tails, limits);
    const auto pass = detail::recovery_tail_pass_charge(
      budget,
      tails,
      objects,
      shape.unsealed,
      shape.files,
      recovery_writes::none);
    for (const auto* part :
         {&held,
          &listed,
          &rows,
          &kept,
          &scan,
          &walk,
          &run,
          &difference,
          &resolve,
          &table,
          &pass})
        if (!*part) return runtime::failure(part->error());
    // Only a target not sealed is walked; a PREPARE is read again for one
    // walked, and a target resolved for a PREPARE that names one.
    const auto walks = std::min<std::uint64_t>(limits.cursors, shape.unsealed);
    const auto aside = shape.unsealed != 0 ? either({*difference, *resolve})
                                           : *resolve;
    const auto scanning = *scan + walks * (*walk + *run) + aside;
    const auto proving = shape.unsealed != 0 ? *table + *pass
                                             : workload_charge{};
    return *held + *listed + *rows + *kept + either({scanning, proving});
}

// Reconciles every resolved PREPARE with its segment's surviving copy in one
// pass over the WAL. Formation submits one group at a time, so within a segment
// PREPARE targets strictly increase in WAL order: each segment's walk only
// moves forward, and a non-increasing target is a conflict. A block is compared
// with the PREPARE that names its slot by digest; only one that differs reads
// its PREPARE again to name the field. Sealed targets are not read.
//
// Stamps are evidence wherever an intact, self-identified object holds them:
// the boundary restart publishes must reach each segment's proven end, or the
// segment is proven corrupt.
//
// A segment with PREPAREs after its recovered boundary is walked again from
// there by one proving tail pass once every walk has ended
// (detail::run_recovery_tail_pass()); what it can fill is its tail, kept in
// `tails` for the restart that writes it before publishing.
//
// With recovery_writes::rewrite (`tails` required), the merge's walks write
// again each run whose every block is found identical to its PREPARE, with its
// closing footer. Those bytes are what the segment holds, so a crash mid-merge
// finds the segment as it would have; only the fresh flush of the publication
// after a ready plan makes them durable, and the WAL keeps the PREPAREs until a
// checkpoint after that publication. A failed write ends the merge's writes of
// that segment, whose publication then answers it. With recovery_writes::none
// nothing is written.
//
// visit(const recovery_item&) returns future<result<bool>> and receives every
// item in one deterministic order that no walk bound changes; false stops the
// merge with a resume token, valid while the control, cutoff, targets, queue
// bound, record pool and tail window are unchanged. Devices list every device
// that may hold a target; the WAL and control live on `wal_device`. Every
// argument taken by reference or span is borrowed until the returned future
// resolves.
template<
  runtime::file_system_backend Backend,
  local_directory_owner Owner,
  typename Visitor>
seastar::future<runtime::result<recovery_merge_result>>
reconcile_local_recovery(
  Backend& files,
  Owner& ownership,
  std::span<const local_device_spec> devices,
  const local_device_spec& wal_device,
  std::uint32_t shard,
  const local_shard_control& control,
  std::optional<local_wal_cursor> cutoff,
  table_view<recovery_target> targets,
  workload_budget& budget,
  recovery_merge_limits limits,
  codec::cooperative_work& work,
  Visitor visit,
  recovery_writes writes,
  std::optional<recovery_resume> resume = std::nullopt,
  recovery_tails* tails = nullptr) {
    static_assert(sizeof(Visitor) <= 8_KiB);
    const auto binding = detail::recovery_binding(
      control,
      cutoff,
      targets,
      limits.pending,
      limits.records,
      limits.tail_window);
    if (resume && resume->binding != binding)
        co_return runtime::failure(detail::path_error(errc::wrong_context));
    // A write that fails is answered through `tails`: none is made without
    // it.
    if (writes == recovery_writes::rewrite && !tails)
        co_return runtime::failure(detail::path_error(errc::invalid_argument));
    std::optional<recovery_tails> own;
    if (!tails) tails = &own.emplace();
    detail::recovery_merge<Backend, Owner, Visitor> merge{
      files,
      ownership,
      devices,
      wal_device,
      shard,
      targets,
      budget,
      limits,
      work,
      visit,
      resume ? resume->items : 0,
      binding,
      *tails,
      writes};
    co_return co_await merge.run(control, cutoff);
}

} // namespace kwaque::storage
