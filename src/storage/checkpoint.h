#pragma once

#include "src/base/allocation.h"
#include "src/base/invariant.h"
#include "src/base/units.h"
#include "src/runtime/task_scope.h"
#include "src/runtime/waiting.h"
#include "src/storage/device_latch.h"
#include "src/storage/local_append.h"
#include "src/storage/local_bundle.h"
#include "src/storage/local_generation.h"
#include "src/storage/local_paths.h"
#include "src/storage/recovery_decision.h"
#include "src/storage/recovery_inventory.h"
#include "src/storage/recovery_publication.h"
#include "src/storage/wal_reclaimer.h"

#include <seastar/core/abort_source.hh>
#include <seastar/core/chunked_vector.hh>
#include <seastar/core/coroutine.hh>
#include <seastar/core/shared_future.hh>
#include <seastar/core/with_scheduling_group.hh>
#include <seastar/util/noncopyable_function.hh>

#include <boost/intrusive/list.hpp>

#include <algorithm>
#include <array>
#include <cstdint>
#include <exception>
#include <memory>
#include <optional>
#include <span>
#include <utility>
#include <vector>

namespace kwaque::storage {

// Folds one obligation row a restart rebuilt into `pins`, one per segment, at
// the oldest PREPARE the segment has pinned: only a segment's oldest unresolved
// PREPARE bounds a checkpoint.
[[nodiscard]] runtime::result<void> fold_pinned_obligation(
  seastar::chunked_vector<local_pinned_obligation>& pins,
  const recovery_obligation& row,
  const local_store_context& owner);

// Where the next checkpoint ends: the lowest of where the oldest open or pinned
// obligation begins, the WAL-durable end, and `held`, where the oldest
// recovered-seal or WAL-scan hold begins. Each is a complete PREPARE boundary,
// and so is the result; a result below `previous`, the durable checkpoint's
// end, is refused.
[[nodiscard]] runtime::result<local_wal_cursor> checkpoint_cutoff(
  const local_store_context& owner,
  const local_obligation_snapshot& obligations,
  const std::optional<local_wal_cursor>& held,
  const std::optional<local_wal_cursor>& previous) noexcept;

inline constexpr std::uint32_t maximum_checkpoint_segments
  = 2 * maximum_local_append_segments;
inline constexpr std::uint32_t maximum_checkpoint_decisions
  = maximum_recovery_discard_decisions;
// A shard's seal decisions: one for each segment a restart would take in
// unsealed, at most twice what one append owner attaches.
static_assert(
  maximum_recovery_seal_decisions == 2 * maximum_local_append_segments);
// The most segments a pin table counts as covered since the durable checkpoint
// was cut, held in one allocation so covering and adopting allocate nothing;
// past it, every segment is taken to be named until the next cut is adopted.
inline constexpr std::uint32_t maximum_covered_segments = 1024;
static_assert(
  std::uint64_t{maximum_covered_segments} * sizeof(segment_context)
  <= maximum_contiguous_allocation_bytes);
struct checkpoint_pin_limits final {
    // Unsealed segments pinned or waiting for a pin.
    std::uint32_t segments{128};
    // Discard decisions held until their segment's publication covers them.
    std::uint32_t decisions{maximum_checkpoint_decisions};
    [[nodiscard]] runtime::result<void> validate() const noexcept;
};

// A durable checkpoint as a reopen read it, with the table in canonical order.
struct loaded_checkpoint final {
    // Declared first: released after the table it admitted.
    workload_reservation held;
    local_root_reference reference;
    // The WAL below `end` is no longer needed: the cutoff a restart scans
    // from.
    local_wal_cursor begin, end;
    seastar::chunked_vector<local_checkpoint_entry> entries;
};

// What a durable checkpoint's table changed in a restart's inventory.
struct checkpoint_resume final {
    // Segments whose scan resumes at the checkpoint's pin, above the one
    // their own publication carries.
    std::uint32_t raised{0};
    // Entries of a segment its own publication or a pending seal decides.
    std::uint32_t superseded{0};
    // Discard entries matched to their durable decision.
    std::uint32_t discards{0};
    // Entries of a segment the catalog lists as prepared: each is marked a
    // conflict.
    std::uint32_t conflicts{0};
};

// Before the merge: each active or recovering segment resumes at the higher of
// its publication's boundary and its checkpoint entry, since the WAL below the
// cutoff is gone. A sealed or deleting publication, or a pending seal decision,
// supersedes its entries. Fails on a boundary entry whose segment the catalog
// lacks or names on another device, or a discard whose decision is absent or
// differs, `reading` then the segment of the entry it failed on. `decisions`
// are in sequence order.
[[nodiscard]] runtime::result<checkpoint_resume> resume_from_checkpoint(
  const seastar::chunked_vector<local_checkpoint_entry>& table,
  recovery_inventory& inventory,
  table_view<recovery_decision_record> decisions,
  std::optional<segment_context>& reading);

// One cut of the pin table. Once every footer's pin is installed, entries() is
// the checkpoint's table in canonical order.
class checkpoint_capture final {
public:
    checkpoint_capture(checkpoint_capture&&) noexcept = default;
    checkpoint_capture& operator=(checkpoint_capture&&) noexcept = default;
    checkpoint_capture(const checkpoint_capture&) = delete;
    checkpoint_capture& operator=(const checkpoint_capture&) = delete;

    [[nodiscard]] local_wal_cursor end() const noexcept { return end_; }
    [[nodiscard]] const seastar::chunked_vector<local_checkpoint_entry>&
    entries() const& noexcept {
        return entries_;
    }
    const seastar::chunked_vector<local_checkpoint_entry>&
    entries() const&& = delete;
    // Segments whose newest durable footer is not the one their entry pins, in
    // segment order.
    [[nodiscard]] const seastar::chunked_vector<local_durable_boundary>&
    refresh() const& noexcept {
        return refresh_;
    }
    const seastar::chunked_vector<local_durable_boundary>&
    refresh() const&& = delete;
    [[nodiscard]] std::size_t installed() const noexcept { return installed_; }
    [[nodiscard]] bool complete() const noexcept {
        return installed_ == refresh_.size();
    }
    [[nodiscard]] std::uint64_t cut() const noexcept { return cut_; }
    // Installs the pin read for refresh()[installed()]; the reference must name
    // that footer's exact span. A native allocation failure throws, with no
    // effect.
    [[nodiscard]] runtime::result<void>
    install(const local_footer_reference& reference);

private:
    friend class checkpoint_pins;
    checkpoint_capture(
      workload_reservation held,
      local_wal_cursor end,
      std::uint64_t cut) noexcept
      : held_(std::move(held))
      , end_(end)
      , cut_(cut) {}
    // Declared first: released after the tables it admitted.
    workload_reservation held_;
    local_wal_cursor end_;
    std::uint64_t cut_;
    seastar::chunked_vector<local_checkpoint_entry> entries_;
    seastar::chunked_vector<local_durable_boundary> refresh_;
    std::size_t installed_{0};
};

// Told on the shard each time a checkpoint becomes durable, with its cut and
// its cutoff. It must not throw.
using checkpoint_sink
  = seastar::noncopyable_function<void(const checkpoint_mark&) noexcept>;

// The pins checkpoints carry in place of reclaimed WAL: each unsealed segment's
// newest durable footer below the cutoff, and each discard decision the cutoff
// passed. An entry leaves only when the segment's own durable publication
// covers it; a cut's copy becomes the table once its checkpoint is durable.
//
// Nothing is flushed for a pin: a WAL-placed PREPARE stays above the cutoff
// until the append owner's sync covers its group, so a pinned footer never
// stands in for bytes only the WAL holds. Tables are held in fragments within
// the contiguous allocation bound.
class checkpoint_pins final {
public:
    [[nodiscard]] static runtime::result<checkpoint_pins>
    make(workload_budget& budget, checkpoint_pin_limits limits);
    // What a table made with `limits` holds of `budget` while it lives:
    // make()'s reservation, and beside it the reservation of the table of
    // entries it keeps: the one restored from the durable checkpoint (no more
    // entries than it may pin), or the last cut it adopted, whose capture's
    // reservation it keeps (cut_charge()).
    [[nodiscard]] static runtime::result<workload_charge>
    charge(const workload_budget& budget, checkpoint_pin_limits limits);
    // The most one capture() reserves of `budget` under `limits`: a table of
    // its entries, beside the table of the newer footers it pins. Each
    // segment has an entry and may have a newer footer waiting for its pin,
    // and each discard has an entry, so the entries are at most two a
    // segment and one a discard, and the footers one a segment.
    [[nodiscard]] static runtime::result<workload_charge>
    cut_charge(const workload_budget& budget, checkpoint_pin_limits limits);
    checkpoint_pins(checkpoint_pins&&) noexcept = default;
    checkpoint_pins& operator=(checkpoint_pins&&) noexcept = default;
    checkpoint_pins(const checkpoint_pins&) = delete;
    checkpoint_pins& operator=(const checkpoint_pins&) = delete;

    // The table as the durable checkpoint carries it, less what a
    // publication has covered since, in canonical order.
    [[nodiscard]] const seastar::chunked_vector<local_checkpoint_entry>&
    entries() const& noexcept {
        return entries_;
    }
    const seastar::chunked_vector<local_checkpoint_entry>&
    entries() const&& = delete;
    // Segments with a durable footer newer than the one their entry pins.
    [[nodiscard]] std::size_t stale() const noexcept { return pending_.size(); }
    // Whether the durable checkpoint may carry an entry for `segment`,
    // including one covered since it was cut: a restart still looks for a
    // segment this names.
    [[nodiscard]] bool names(const segment_context& segment) const noexcept;
    // Whether the durable checkpoint carries an entry the table has let go of;
    // only a later adopted cut drops it, whether or not the cutoff has moved.
    [[nodiscard]] bool lingering() const noexcept {
        return !covered_.empty() || uncounted_;
    }

    // Records an unsealed segment's newest durable footer; footers only
    // advance, on one device, or are rejected. A native allocation failure
    // throws, with no effect; so it does for hold().
    [[nodiscard]] runtime::result<void>
    observe(const local_durable_boundary& boundary);
    // Holds a durable discard decision: a cut carries it once its end passes
    // the PREPARE it names, until the segment's publication covers it. The same
    // decision again changes nothing.
    [[nodiscard]] runtime::result<void>
    hold(const recovery_decision_record& decision);
    // The append owner is about to release, or with `released` has released,
    // the PREPARE a discard names. Refused for a decision never held or already
    // seen released.
    [[nodiscard]] runtime::result<void>
    discharge(const local_recovery_decision& decision, bool released) noexcept;
    // The segment's own durable publication takes over from its entries: a
    // sealed or deleting one releases its boundary and discards, a recovering
    // one the boundary only when it pins at least the newest known footer.
    // Answers the cut a restart mark of the segment names: the next cut, or
    // zero when no checkpoint can still carry an entry of it.
    [[nodiscard]] runtime::result<std::uint64_t>
    cover(const local_object_publication& publication);
    // Before the first cut and any restore: cuts are numbered above `floor`,
    // the newest any earlier start told or marked, so they compare across
    // starts. Refused once a cut was taken.
    [[nodiscard]] runtime::result<void> number_above(std::uint64_t floor);

    // The discard decisions a sealed or deleting publication covered are
    // retired once no durable checkpoint can carry them; with more than the
    // table's decisions, the oldest is let go for the next start to retire. The
    // smallest such sequence above `after` that may be retired now.
    [[nodiscard]] std::optional<std::uint64_t>
    next_retirable(std::uint64_t after) const noexcept;
    // Its file is gone.
    void retired(std::uint64_t sequence) noexcept;
    [[nodiscard]] std::size_t retiring() const noexcept {
        return retiring_.size();
    }

    // Cuts the table for a checkpoint that ends at `end`, in one synchronous
    // step; a refusal only means no checkpoint now.
    [[nodiscard]] runtime::result<checkpoint_capture>
    capture(const local_store_context& owner, local_wal_cursor end);
    // The checkpoint carrying this cut is durable: the cut's entries become the
    // table, except those a publication covered meanwhile. Only the latest cut,
    // complete, is adopted, and only once; it allocates nothing.
    [[nodiscard]] runtime::result<void> adopt(checkpoint_capture&& cut);
    // After a restart, before anything else is recorded: the durable
    // checkpoint's table becomes the table.
    [[nodiscard]] runtime::result<void> restore(loaded_checkpoint&& durable);
    // The durable checkpoint this table continues, none before the first; a cut
    // is published only as the successor of exactly that one.
    [[nodiscard]] const std::optional<local_root_reference>&
    continues() const& noexcept {
        return continues_;
    }
    const std::optional<local_root_reference>& continues() const&& = delete;
    void continue_from(const local_root_reference& durable) noexcept {
        continues_.emplace(durable);
    }

private:
    static runtime::result<byte_count>
    held_bytes(const workload_budget& budget, checkpoint_pin_limits limits);
    // What a capture of `entries` entries and `footers` newer footers
    // reserves: an empty cut still holds one entry's worth.
    static runtime::result<byte_count> cut_bytes(
      const workload_budget& budget, std::size_t entries, std::size_t footers);
    struct held_discard final {
        local_checkpoint_entry pin;
        local_wal_cursor prepare;
        bool released{false};
    };
    struct retiring_discard final {
        std::uint64_t sequence;
        // The first cut whose adoption lets it go; zero for one that no cut
        // could carry.
        std::uint64_t after_cut;
    };
    checkpoint_pins(
      workload_budget& budget,
      checkpoint_pin_limits limits,
      workload_reservation held,
      std::vector<segment_context> covered,
      std::vector<retiring_discard> retiring) noexcept
      : held_(std::move(held))
      , budget_(&budget)
      , limits_(limits)
      , covered_(std::move(covered))
      , retiring_(std::move(retiring)) {}
    void linger(const segment_context& segment) noexcept;
    void retire_after(std::uint64_t sequence, std::uint64_t after_cut) noexcept;

    // Declared first: released after the tables they admitted. The second
    // came with the adopted cut and covers the table.
    workload_reservation held_;
    std::optional<workload_reservation> table_held_;
    workload_budget* budget_;
    checkpoint_pin_limits limits_;
    seastar::chunked_vector<local_checkpoint_entry> entries_;
    // Newest durable footers not pinned yet, in segment order.
    seastar::chunked_vector<local_durable_boundary> pending_;
    // Held discards no cut has carried durably yet, in pin order.
    seastar::chunked_vector<held_discard> discards_;
    // Segments with a boundary entry or a pending footer, and discards held
    // or carried.
    std::uint32_t segments_{0}, decisions_{0};
    // Segments a publication covered whose entries the durable checkpoint still
    // carries, until a later cut is adopted; with more than it holds, every
    // segment is taken to be one.
    std::vector<segment_context> covered_;
    bool uncounted_{false};
    // Discards covered and not yet retired, oldest first; reserved when the
    // owner is made, so a cover allocates nothing.
    std::vector<retiring_discard> retiring_;
    // Cuts are numbered above the floor.
    std::uint64_t floor_{0}, cut_{0}, adopted_{0};
    bool cut_open_{false};
    std::optional<local_root_reference> continues_;
};

namespace detail {
// Encodes a cut's table as pages, one per call in table order. Deterministic: a
// first pass yields the references the root pins, and a second pass the same
// bytes for the file.
struct checkpoint_pages final {
    const seastar::chunked_vector<local_checkpoint_entry>* entries;
    local_store_context owner;
    storage_alignment alignment;
    local_object_sequence sequence;
    // Entries one page holds.
    std::uint32_t capacity;
    local_store_io_limits limits;
    std::uint32_t first{0}, ordinal{0};
    std::optional<page_ref> last;

    seastar::future<runtime::result<std::optional<bytes::fragmented_buffer>>>
    next(codec::cooperative_work& work);
};
struct encoded_checkpoint_root final {
    local_root_reference reference;
    local_metadata_expectation expected;
    bytes::fragmented_buffer bytes;
};
// The root over the pages a first pass of `pages` yields; `pages` is left at
// its start for the second pass.
[[nodiscard]] seastar::future<runtime::result<encoded_checkpoint_root>>
encode_checkpoint_root(
  checkpoint_pages& pages,
  local_wal_cursor begin,
  local_wal_cursor end,
  codec::cooperative_work& work);
} // namespace detail

namespace detail {
// Reads a durable footer's exact bytes once and returns the reference that pins
// them; they must decode as this segment's footer at this position.
[[nodiscard]] seastar::future<runtime::result<local_footer_reference>>
pin_durable_footer(
  runtime::file& data,
  local_durable_boundary boundary,
  local_store_io_limits limits,
  codec::cooperative_work& work);
} // namespace detail

// The handle a footer read back holds: its segment's data file.
inline constexpr std::uint32_t durable_boundary_handles = 1;
// What read_durable_boundary() holds of `budget` under `limits` while it reads
// one footer back: its execution reserve, with the data file's handle.
[[nodiscard]] inline runtime::result<workload_charge>
durable_boundary_read_charge(
  const workload_budget& budget, const local_store_io_limits& limits) {
    return reservation_units(
      budget, limits.execution_bytes, durable_boundary_handles);
}
// Pins one segment's durable footer as read in place: the digest comes from the
// bytes on the device, never from what the writer remembers writing.
template<runtime::file_system_backend Backend, local_directory_owner Owner>
seastar::future<runtime::result<local_footer_reference>> read_durable_boundary(
  Backend& files,
  Owner& ownership,
  std::span<const local_device_spec> devices,
  std::uint32_t shard,
  local_durable_boundary boundary,
  workload_budget& budget,
  local_store_io_limits limits,
  codec::cooperative_work& work) {
    if (auto valid = limits.validate(); !valid)
        co_return runtime::failure(valid.error());
    const auto device = std::find_if(
      devices.begin(), devices.end(), [&boundary](const auto& spec) {
          return spec.owner.device() == boundary.device;
      });
    if (device == devices.end() || !device->stores_data())
        co_return runtime::failure(detail::path_error(errc::wrong_context));
    const auto& spec = *device;
    if (auto valid = co_await ownership.validate(spec); !valid)
        co_return runtime::failure(valid.error());
    const auto paths = local_paths::make(spec.root);
    if (!paths) co_return runtime::failure(paths.error());
    const auto& segment = boundary.history.segment;
    auto path = paths->segment_file(
      shard,
      {segment.segment(), segment.generation()},
      local_segment_file::data);
    if (!path) co_return runtime::failure(path.error());
    auto handle = budget.try_reserve(limits.execution_bytes);
    if (!handle) co_return runtime::failure(handle.error());
    if (
      auto held = handle->try_acquire_handles(durable_boundary_handles); !held)
        co_return runtime::failure(held.error());
    if (
      auto inspected = co_await inspect_local_path(
        files, spec.root, *path, runtime::file_kind::regular, work);
      !inspected)
        co_return runtime::failure(inspected.error());
    auto opened = co_await files.open(*path, {});
    if (!opened) co_return runtime::failure(opened.error());
    auto data = std::move(*opened);
    runtime::first_failure failed;
    std::optional<local_footer_reference> pinned;
    try {
        auto read = co_await detail::pin_durable_footer(
          data, boundary, limits, work);
        if (!read)
            failed.observe(read);
        else
            pinned.emplace(*read);
    } catch (...) {
        failed.observe(std::current_exception());
    }
    try {
        failed.observe(co_await data.close());
    } catch (...) {
        failed.observe(std::current_exception());
    }
    if (failed.failed()) {
        auto error = failed.outcome();
        co_return runtime::failure(error.error());
    }
    co_return *pinned;
}

// Installs the pin of every footer a cut still needs. The first failure leaves
// the cut incomplete, and a checkpoint is never published from an incomplete
// cut; a footer that no longer reads back is corruption found while its WAL
// copy still exists.
template<runtime::file_system_backend Backend, local_directory_owner Owner>
seastar::future<runtime::result<void>> pin_durable_boundaries(
  Backend& files,
  Owner& ownership,
  std::span<const local_device_spec> devices,
  std::uint32_t shard,
  checkpoint_capture& cut,
  workload_budget& budget,
  local_store_io_limits limits,
  codec::cooperative_work& work) {
    while (!cut.complete()) {
        if (auto ready = work.poll(); !ready)
            co_return runtime::failure(
              detail::path_error(ready.error().code()));
        auto pinned = co_await read_durable_boundary(
          files,
          ownership,
          devices,
          shard,
          cut.refresh()[cut.installed()],
          budget,
          limits,
          work);
        if (!pinned) co_return runtime::failure(pinned.error());
        if (auto installed = cut.install(*pinned); !installed)
            co_return runtime::failure(installed.error());
    }
    co_return runtime::result<void>{};
}

namespace detail {
// What the table of a durable checkpoint of `entries` entries reserves as it
// is read back: one entry's worth when it has none.
[[nodiscard]] runtime::result<byte_count>
checkpoint_table_bytes(const workload_budget& budget, std::size_t entries);
[[nodiscard]] runtime::result<loaded_checkpoint> admit_checkpoint_table(
  workload_budget& budget,
  const local_root_reference& reference,
  const local_checkpoint_root& root);
// One page's entries from its exact bytes, under the reference the root pins
// it with and after the entry the page before it ended with.
[[nodiscard]] seastar::future<
  runtime::result<std::vector<local_checkpoint_entry>>>
decode_checkpoint_page(
  bytes::fragmented_buffer raw,
  local_store_context owner,
  storage_alignment alignment,
  local_object_sequence sequence,
  page_ref reference,
  std::optional<local_checkpoint_entry> previous,
  local_store_io_limits limits,
  codec::cooperative_work& work);
} // namespace detail

// The handle a durable checkpoint's load holds while it reads its pages: the
// bundle's.
inline constexpr std::uint32_t checkpoint_bundle_handles = 1;
// The most load_checkpoint() holds of `budget` at once under `limits`, for a
// durable checkpoint whose table fits `pins` (a larger one is refused once
// restored): the root it read, the table it admits, and the bundle's handle
// while its pages are read. The table outlives the load: a restart keeps it
// until the checkpoint owner restores it (checkpoint_pins::charge()).
[[nodiscard]] inline runtime::result<workload_charge> load_checkpoint_charge(
  const workload_budget& budget,
  const local_store_io_limits& limits,
  checkpoint_pin_limits pins) {
    const auto root = local_metadata_read_charge(budget, limits);
    const auto table = detail::checkpoint_table_bytes(
      budget, std::size_t{pins.segments} + pins.decisions);
    if (!root) return runtime::failure(root.error());
    if (!table) return runtime::failure(table.error());
    const auto admitted = reservation_units(budget, *table);
    const auto pages = reservation_units(
      budget, limits.execution_bytes, checkpoint_bundle_handles);
    if (!admitted) return runtime::failure(admitted.error());
    if (!pages) return runtime::failure(pages.error());
    return *root + *admitted + *pages;
}
// Loads the checkpoint the control's head names; nothing when the store has
// none. A missing or damaged root or page fails: there is no older checkpoint
// or empty table to fall back to.
template<runtime::file_system_backend Backend, local_directory_owner Owner>
seastar::future<runtime::result<std::optional<loaded_checkpoint>>>
load_checkpoint(
  Backend& files,
  Owner& ownership,
  const local_device_spec& spec,
  std::uint32_t shard,
  const local_shard_control& control,
  workload_budget& budget,
  local_store_io_limits limits,
  codec::cooperative_work& work) {
    using output = std::optional<loaded_checkpoint>;
    if (!control.checkpoint) co_return output{};
    const auto reference = *control.checkpoint;
    const auto owner = spec.shard_owner(shard);
    if (!owner || !spec.controls())
        co_return runtime::failure(detail::path_error(errc::wrong_context));
    if (auto valid = co_await ownership.validate(spec); !valid)
        co_return runtime::failure(valid.error());
    auto root = co_await load_local_checkpoint_root(
      files, spec, shard, reference, budget, limits, work);
    if (!root) co_return runtime::failure(root.error());
    const auto& fields = std::get<local_checkpoint_root>(root->value.payload());
    auto loaded = detail::admit_checkpoint_table(budget, reference, fields);
    if (!loaded) co_return runtime::failure(loaded.error());
    if (fields.pages.empty()) {
        if (fields.entry_count != 0)
            co_return runtime::failure(
              detail::path_error(errc::malformed_data));
        co_return output{std::move(*loaded)};
    }
    const auto paths = local_paths::make(spec.root);
    if (!paths) co_return runtime::failure(paths.error());
    const auto path = paths->sequence_file(
      shard, local_sequence_file::checkpoint, reference.sequence().value());
    if (!path) co_return runtime::failure(path.error());
    auto handle = budget.try_reserve(limits.execution_bytes);
    if (!handle) co_return runtime::failure(handle.error());
    if (
      auto held = handle->try_acquire_handles(checkpoint_bundle_handles); !held)
        co_return runtime::failure(held.error());
    auto opened = co_await files.open(*path, {});
    if (!opened) co_return runtime::failure(opened.error());
    auto bundle = std::move(*opened);
    runtime::first_failure failed;
    try {
        auto position = runtime::file_position{reference.bytes().value()};
        std::optional<local_checkpoint_entry> previous;
        for (const auto& page : fields.pages) {
            auto raw = co_await detail::read_local_extent(
              bundle, position, page.encoded_bytes(), work);
            if (!raw) {
                failed.observe(raw);
                break;
            }
            auto entries = co_await detail::decode_checkpoint_page(
              std::move(*raw),
              *owner,
              spec.identity.metadata_alignment,
              reference.sequence(),
              page,
              previous,
              limits,
              work);
            if (!entries) {
                failed.observe(entries);
                break;
            }
            for (auto& entry : *entries)
                loaded->entries.push_back(std::move(entry));
            previous = loaded->entries.back();
            const auto next = position.checked_add(page.encoded_bytes());
            if (!next) {
                failed.observe(detail::path_error(errc::out_of_range));
                break;
            }
            position = *next;
        }
    } catch (...) {
        failed.observe(std::current_exception());
    }
    try {
        failed.observe(co_await bundle.close());
    } catch (...) {
        failed.observe(std::current_exception());
    }
    if (failed.failed()) {
        auto error = failed.outcome();
        co_return runtime::failure(error.error());
    }
    if (loaded->entries.size() != fields.entry_count)
        co_return runtime::failure(detail::path_error(errc::malformed_data));
    co_return output{std::move(*loaded)};
}

// At reopen: removes every checkpoint bundle of the shard but the one the head
// names, read from the open control owner at the moment of the sweep. Sequences
// are never used twice, so no other bundle can become the head. Returns how
// many bundles were removed, or the first removal that fails.
template<runtime::file_system_backend Backend, local_directory_owner Owner>
seastar::future<runtime::result<std::uint32_t>> remove_stale_checkpoints(
  Backend& files,
  Owner& ownership,
  const local_device_spec& spec,
  std::uint32_t shard,
  const local_control_owner<Backend, Owner>& head,
  codec::cooperative_work& work) {
    if (!spec.shard_owner(shard) || !spec.controls())
        co_return runtime::failure(detail::path_error(errc::wrong_context));
    const auto current = head.snapshot();
    if (!current) co_return runtime::failure(current.error());
    // Kept by value: the sweep suspends, and no run can replace the head
    // meanwhile, since the owner that would is made after a reopen has
    // finished.
    const auto kept = current->fields.checkpoint;
    if (auto valid = co_await ownership.validate(spec); !valid)
        co_return runtime::failure(valid.error());
    const auto paths = local_paths::make(spec.root);
    if (!paths) co_return runtime::failure(paths.error());
    const auto first = paths->sequence_file(
      shard, local_sequence_file::checkpoint, 1);
    if (!first) co_return runtime::failure(first.error());
    const auto directory = runtime::file_path::make(
      first->value().substr(0, first->value().rfind('/')));
    if (!directory) co_return runtime::failure(directory.error());
    if (
      auto inspected = co_await inspect_local_path(
        files, spec.root, *directory, runtime::file_kind::directory, work);
      !inspected)
        co_return runtime::failure(inspected.error());
    auto opened = co_await files.open_directory(*directory);
    if (!opened) co_return runtime::failure(opened.error());
    auto cursor = std::move(*opened);
    std::uint32_t removed = 0;
    runtime::first_failure failed;
    try {
        bool end = false;
        while (!end && !failed.failed()) {
            if (auto ready = co_await detail::path_checkpoint(work); !ready) {
                failed.observe(ready);
                break;
            }
            auto page = co_await cursor.next(
              {.maximum_entries = item_count{16},
               .maximum_name_bytes = byte_count{4_KiB}});
            if (!page) {
                failed.observe(page);
                break;
            }
            end = page->end();
            for (const auto& entry : page->entries()) {
                const auto sequence = parse_local_sequence_name(
                  entry.name.value(), false);
                if (
                  !sequence || entry.kind != runtime::file_kind::regular
                  || (kept && kept->sequence().value() == *sequence))
                    continue;
                auto path = local_child_path(*directory, entry.name);
                if (!path) {
                    failed.observe(path);
                    break;
                }
                auto gone = co_await files.remove_file(*path);
                if (!gone && gone.error().code() != errc::not_found) {
                    failed.observe(gone);
                    break;
                }
                ++removed;
            }
        }
    } catch (...) {
        failed.observe(std::current_exception());
    }
    try {
        failed.observe(co_await cursor.close());
    } catch (...) {
        failed.observe(std::current_exception());
    }
    if (failed.failed()) {
        auto error = failed.outcome();
        co_return runtime::failure(error.error());
    }
    co_return removed;
}

struct checkpoint_limits final {
    checkpoint_pin_limits pins{};
    local_store_io_limits metadata{};
    [[nodiscard]] runtime::result<void> validate() const noexcept;
};

// The entries one checkpoint page carries: as many as its encoded size allows,
// and no more than a reader held to the same limits can decode, at most half of
// its metadata budget and a quarter of its operation budget. Limits too small
// for one entry are refused.
[[nodiscard]] runtime::result<std::uint32_t> checkpoint_page_entries(
  const local_store_io_limits& limits,
  storage_alignment alignment,
  const codec::limits& policy) noexcept;

struct checkpoint_outcome final {
    local_wal_cursor end;
    // False when the cutoff could not move: nothing was written.
    bool published{false};
    std::uint32_t entries{0};
    // Earlier bundles whose removal is still owed.
    std::uint32_t unretired{0};
    // WAL files below the cutoff's file removed by this run, kept as spares,
    // and still owed. Removal is never reported as durable.
    std::uint32_t wal_removed{0}, wal_recycled{0}, wal_owed{0};
    // Why the oldest of the files still there could not be removed.
    std::optional<runtime::operation_error> wal_failed;
};

// Keeps the cutoff where it is while it lives: a WAL scan holds one, and so
// does a seal that reads the WAL until it is published, since both read from
// the cutoff. The owner outlives it.
class checkpoint_hold final {
public:
    checkpoint_hold(checkpoint_hold&& other) noexcept
      : holds_(std::exchange(other.holds_, nullptr))
      , from_(other.from_) {}
    checkpoint_hold& operator=(checkpoint_hold&&) noexcept = delete;
    checkpoint_hold(const checkpoint_hold&) = delete;
    checkpoint_hold& operator=(const checkpoint_hold&) = delete;
    ~checkpoint_hold() {
        if (holds_) --*holds_;
    }
    // Absent before the first checkpoint, when the whole chain is still needed.
    [[nodiscard]] std::optional<local_wal_cursor> from() const noexcept {
        return from_;
    }

private:
    template<
      runtime::file_system_backend Backend,
      local_directory_owner Owner,
      runtime::monotonic_clock Clock>
    friend class local_checkpoint;
    checkpoint_hold(
      std::uint32_t& holds, std::optional<local_wal_cursor> from) noexcept
      : holds_(&holds)
      , from_(from) {
        ++holds;
    }
    std::uint32_t* holds_;
    std::optional<local_wal_cursor> from_;
};

// One shard's checkpoints. A run cuts the pin table, publishes it as one
// immutable bundle and then replaces the control's checkpoint head. Nothing is
// flushed for it: the cutoff stops at the oldest WAL-placed PREPARE no sync of
// the append owner has covered, so the WAL below the cutoff holds nothing a
// segment lacks.
//
// One run is in flight at a time, and requests made meanwhile are served
// together by one run after it. What the old checkpoint alone kept stays until
// the new head is durable, and a run that fails changes nothing durable that
// anything depends on. Removing a WAL file, an old bundle or a decision waits
// for no directory sync: one that reappears after a crash is referenced by
// nothing and removed again at the next open. An uncertain head update fences
// the control, and this owner with it.
//
// Runs are asked for, never timed. Every provider outlives joined close(), and
// close() precedes closing them.
template<
  runtime::file_system_backend Backend,
  local_directory_owner Owner,
  runtime::monotonic_clock Clock>
class local_checkpoint final : public runtime::shard_affine {
public:
    using control_type = local_control_owner<Backend, Owner>;
    using allocator_type = local_id_allocator<Backend, Owner>;
    using append_type = local_append<Backend, Owner, Clock>;
    using output = runtime::result<checkpoint_outcome>;

    // `origin` is where the unreclaimed WAL begins while no checkpoint exists,
    // in the oldest WAL file the shard holds; one in a later file is refused.
    // `devices` is borrowed until joined close().
    [[nodiscard]] static runtime::result<std::unique_ptr<local_checkpoint>>
    make(
      Backend& files,
      Owner& ownership,
      std::span<const local_device_spec> devices,
      local_device_spec control,
      std::uint32_t shard,
      control_type& head,
      allocator_type& ids,
      append_type& append,
      workload_budget& budget,
      checkpoint_limits limits,
      codec::limits policy,
      local_wal_cursor origin) {
        if (auto valid = limits.validate(); !valid)
            return runtime::failure(valid.error());
        if (auto valid = validate_local_device_spec(control); !valid)
            return runtime::failure(valid.error());
        const auto owner = control.shard_owner(shard);
        if (!control.controls() || !owner)
            return runtime::failure(detail::path_error(errc::invalid_argument));
        if (auto free = append.can_bind_checkpointer(); !free)
            return runtime::failure(free.error());
        if (!head.checkpoint_end()) {
            const auto oldest = append.retained_wal().oldest();
            if (!oldest || origin.incarnation() != *oldest)
                return runtime::failure(
                  detail::path_error(errc::invalid_argument));
        }
        const auto capacity = checkpoint_page_entries(
          limits.metadata, control.identity.metadata_alignment, policy);
        if (!capacity) return runtime::failure(capacity.error());
        // A full table must still fit one bundle's pages, or every run would
        // fail once it grew past them and the WAL would never be reclaimed.
        if (
          std::uint64_t{*capacity} * maximum_object_pages
          < std::uint64_t{limits.pins.segments} + limits.pins.decisions)
            return runtime::failure(detail::path_error(errc::invalid_argument));
        auto pins = checkpoint_pins::make(budget, limits.pins);
        if (!pins) return runtime::failure(pins.error());
        const auto bytes = held_bytes(budget, limits);
        if (!bytes) return runtime::failure(bytes.error());
        auto held = budget.try_reserve(*bytes);
        if (!held) return runtime::failure(held.error());
        std::unique_ptr<local_checkpoint> made{new local_checkpoint(
          files,
          ownership,
          devices,
          std::move(control),
          shard,
          *owner,
          *capacity,
          head,
          ids,
          append,
          budget,
          limits,
          policy,
          origin,
          std::move(*pins),
          std::move(*held))};
        // Checked above, and nothing ran since.
        const auto bound = append.bind_checkpointer(
          local_checkpointer{
            [self = made.get()](
              const local_durable_boundary& boundary) noexcept {
                return self->take_boundary(boundary);
            },
            [self = made.get()](
              const local_recovery_decision& decision, bool released) noexcept {
                return self->pins_.discharge(decision, released);
            },
            {&budget, &head.budget()},
            [self = made.get()]() noexcept { self->demand(); },
            [self = made.get()]() noexcept {
                try {
                    return self->relieve();
                } catch (...) {
                    return seastar::current_exception_as_future<
                      runtime::result<void>>();
                }
            },
            [self = made.get()]() noexcept { self->release_marks(); }});
        KWAQUE_INVARIANT(
          invariant_id{"KQ-CHECKPOINT-BOUND"},
          bound.has_value(),
          "an append owner refused the checkpoint owner it had room for");
        return made;
    }
    // The most the owner holds of `budget` at once under `limits`: what
    // make() holds while it lives (its own reservation, and its pin table
    // with the table it keeps: checkpoint_pins::charge()), and one run's own
    // work beside it. A run holds its cut (checkpoint_pins::cut_charge())
    // throughout, and beside it one footer read back at a time, or the root's
    // bundle (the root encoded within the operation bytes, and what the
    // bundle holds open) with its publication; the publication's reservation
    // stays until the run returns. The control record update a run makes,
    // and the outcome it keeps (kept_control_updates), are the control
    // record's (local_control_owner::update_charge(), kept_charge()); so is
    // an identity refill.
    [[nodiscard]] static runtime::result<workload_charge>
    charge(const workload_budget& budget, const checkpoint_limits& limits) {
        const auto pins = checkpoint_pins::charge(budget, limits.pins);
        const auto cut = checkpoint_pins::cut_charge(budget, limits.pins);
        const auto bytes = held_bytes(budget, limits);
        if (!pins) return runtime::failure(pins.error());
        if (!cut) return runtime::failure(cut.error());
        if (!bytes) return runtime::failure(bytes.error());
        const auto held = reservation_units(budget, *bytes);
        const auto footer = durable_boundary_read_charge(
          budget, limits.metadata);
        const auto bundle = reservation_units(
          budget,
          byte_count{
            limits.metadata.operation_bytes.value()
            + local_owner_open_bytes(limits.metadata).value()});
        const auto published = local_publish_charge(
          budget, limits.metadata.operation_bytes);
        if (!held) return runtime::failure(held.error());
        if (!footer) return runtime::failure(footer.error());
        if (!bundle) return runtime::failure(bundle.error());
        if (!published) return runtime::failure(published.error());
        return *held + *pins + *cut + either({*footer, *bundle + *published});
    }
    // The control record updates whose outcome a run keeps until it returns.
    static constexpr std::uint32_t kept_control_updates = 1;
    local_checkpoint(const local_checkpoint&) = delete;
    local_checkpoint& operator=(const local_checkpoint&) = delete;
    ~local_checkpoint() {
        assert_current();
        KWAQUE_INVARIANT(
          invariant_id{"KQ-CHECKPOINT-CLOSED"},
          closed_ && holds_ == 0,
          "checkpoint owner destroyed before joined close or with a hold");
    }

    [[nodiscard]] std::optional<local_wal_cursor> end() const noexcept {
        assert_current();
        return head_.checkpoint_end();
    }
    [[nodiscard]] const checkpoint_pins& pins() const& noexcept {
        assert_current();
        return pins_;
    }
    const checkpoint_pins& pins() const&& = delete;
    [[nodiscard]] bool running() const noexcept {
        assert_current();
        return running_;
    }
    // Scans and seals holding the cutoff, and whether keep_cutoff() keeps it.
    [[nodiscard]] std::uint32_t holds() const noexcept {
        assert_current();
        return holds_;
    }
    [[nodiscard]] bool kept() const noexcept {
        assert_current();
        return kept_;
    }
    // The first failure that ends this owner: a fenced control.
    [[nodiscard]] const runtime::first_failure& failure() const& noexcept {
        assert_current();
        return first_;
    }
    const runtime::first_failure& failure() const&& = delete;
    // Tells `sink` once of the failure that ends this owner, and once of a
    // pinned footer that no longer reads back, as damage of its segment. Bound
    // before the first run; it outlives joined close().
    void report_failures(local_failure_sink sink) noexcept {
        assert_current();
        failures_ = std::move(sink);
    }

    // The pin table's inputs; see checkpoint_pins.
    [[nodiscard]] runtime::result<void>
    observe(const local_durable_boundary& boundary) {
        assert_current();
        if (closing_ || closed_) return runtime::failure(error(errc::closed));
        return pins_.observe(boundary);
    }
    [[nodiscard]] runtime::result<void>
    hold(const recovery_decision_record& decision) {
        assert_current();
        if (closing_ || closed_) return runtime::failure(error(errc::closed));
        return pins_.hold(decision);
    }
    [[nodiscard]] runtime::result<std::uint64_t>
    cover(const local_object_publication& publication) {
        assert_current();
        if (closing_ || closed_) return runtime::failure(error(errc::closed));
        return pins_.cover(publication);
    }
    // Before the first run and any restore: see checkpoint_pins.
    [[nodiscard]] runtime::result<void> number_above(std::uint64_t floor) {
        assert_current();
        if (closing_ || closed_ || running_)
            return runtime::failure(error(errc::closed));
        return pins_.number_above(floor);
    }
    [[nodiscard]] const local_store_context& owner() const noexcept {
        return owner_;
    }
    // Tells `sink` once of every checkpoint that becomes durable, in the run
    // that made it so.
    void tell_checkpoints(checkpoint_sink sink) noexcept {
        assert_current();
        checkpointed_ = std::move(sink);
    }
    // Retires through `log`, in each run, the discard decisions no durable
    // checkpoint carries any more; until it is bound, they wait.
    void retire_decisions(recovery_decision_log<Backend, Owner>& log) noexcept {
        assert_current();
        decisions_ = &log;
    }
    // Shares the control device's latch: a device failure a run meets is kept
    // there, and a run after a kept failure publishes no bundle and fails with
    // it, since a device that failed an I/O is trusted for no later proof.
    void share_device_latch(device_latch_ptr latch) noexcept {
        assert_current();
        latch_ = std::move(latch);
    }

    // Whether a restart would still look for a segment appended to no more: the
    // durable checkpoint carries an entry for it, or ends before `below`. Until
    // this says no, the segment's directory stays where a restart finds it.
    [[nodiscard]] runtime::result<bool>
    names(const segment_context& segment, const local_wal_cursor& below) const {
        assert_current();
        if (pins_.names(segment)) return true;
        const auto end = head_.checkpoint_end().value_or(origin_);
        const auto order = end.compare(owner_, below, owner_);
        if (!order) return runtime::failure(error(errc::wrong_context));
        return *order == std::strong_ordering::less;
    }

    // After a restart, before the first request: recovery's publications are
    // durable, so a cut may pass the WAL recovery read. Until then every run on
    // a restarted shard is refused.
    [[nodiscard]] runtime::result<void>
    recovered(const recovered_publications& published) {
        assert_current();
        if (closing_ || closed_) return runtime::failure(error(errc::closed));
        if (!published.complete)
            return runtime::failure(error(errc::wrong_context));
        recovered_ = true;
        return {};
    }
    // The segment whose newest durable footer the latest run could not read
    // back and pin; until its own publication covers it, no cut can be taken.
    [[nodiscard]] const std::optional<segment_context>&
    unpinned() const& noexcept {
        assert_current();
        return unpinned_;
    }
    const std::optional<segment_context>& unpinned() const&& = delete;

    // After a restart, before the first request: the pin table continues from
    // the head's checkpoint. Until then every run is refused.
    [[nodiscard]] runtime::result<void> restore(loaded_checkpoint&& durable) {
        assert_current();
        if (closing_ || closed_) return runtime::failure(error(errc::closed));
        const auto current = head_.snapshot();
        if (!current) return runtime::failure(current.error());
        if (
          running_ || current->fields.checkpoint != durable.reference
          || head_.checkpoint_end() != durable.end)
            return runtime::failure(error(errc::wrong_context));
        return pins_.restore(std::move(durable));
    }

    // Holds the cutoff, waiting in arrival order while a run replaces the head;
    // `abort` or close() ends the wait with nothing held.
    [[nodiscard]] seastar::future<runtime::result<checkpoint_hold>>
    hold_cutoff(seastar::abort_source* abort = nullptr) {
        assert_current();
        using output = runtime::result<checkpoint_hold>;
        while (publishing_) {
            if (closing_ || closed_ || first_.failed())
                co_return output{runtime::failure(error(errc::closed))};
            runtime::waiter<void> replaced;
            if (
              auto told = co_await replaced.enlist(
                holding_,
                abort,
                static_cast<runtime::no_deadlines*>(nullptr),
                std::nullopt);
              !told)
                co_return output{runtime::failure(told.error())};
        }
        if (closing_ || closed_ || first_.failed())
            co_return output{runtime::failure(error(errc::closed))};
        co_return output{checkpoint_hold{holds_, head_.checkpoint_end()}};
    }
    // Keeps the cutoff where it is until this owner closes, so a seal decision
    // that reads the WAL and is not carried out in this process is carried out
    // by the next start from the cutoff its plan was classified from.
    void keep_cutoff() noexcept {
        assert_current();
        kept_ = true;
    }

    // Runs a checkpoint, or joins the one after the run in flight; its cut is
    // taken before this returns, in the caller's scheduling group.
    [[nodiscard]] seastar::future<output> request() {
        assert_current();
        return ask(false);
    }
    // request(), but the run is published though the cutoff stands still when
    // the durable checkpoint carries an entry a publication has covered.
    [[nodiscard]] seastar::future<output> let_go() {
        assert_current();
        if (!closing_ && !closed_ && !first_.failed()) letting_go_ = true;
        return ask(false);
    }
    // A run nobody waits for, published though its cutoff stands still, so its
    // tell passes the restart marks of sealed segments no start names any more.
    void release_marks() noexcept {
        assert_current();
        if (closing_ || closed_ || first_.failed()) return;
        releasing_ = true;
        demand();
    }

    // Lets this owner reclaim the append owner's WAL on its own: a run starts
    // when the oldest obligation leaves a closed WAL file, and a rotation at
    // the retained limit waits for one run before it is refused. A run's
    // budgets may share no admission with the appends, or the one thing that
    // frees their WAL could not run while they wait; the append owner checks
    // that. close() ends it.
    [[nodiscard]] runtime::result<void> bind_retention() {
        assert_current();
        if (closing_ || closed_ || first_.failed())
            return runtime::failure(error(errc::closed));
        return append_.start_reclaiming();
    }

    // Stops taking requests, lets the runs already asked for finish, and
    // joins them.
    [[nodiscard]] seastar::future<runtime::result<void>> close() {
        assert_current();
        if (closed_) co_return runtime::result<void>{};
        closing_ = true;
        // A rotation waiting for a run already asked for gets its answer when
        // that run is joined.
        append_.unbind_checkpointer();
        try {
            co_await tasks_.close();
        } catch (...) {
            first_.observe(std::current_exception());
            ended();
        }
        // Every run has ended: no hold waits, and what was kept is let go.
        tell_holding();
        kept_ = false;
        closed_ = true;
        co_return runtime::result<void>{};
    }

private:
    // The owner and the execution reserve of its runs.
    static runtime::result<byte_count>
    held_bytes(const workload_budget& budget, const checkpoint_limits& limits) {
        const auto instance = budget.allocation_charge(
          byte_count{sizeof(local_checkpoint)});
        if (!instance) return runtime::failure(instance.error());
        return byte_count{
          instance->value() + limits.metadata.execution_bytes.value()};
    }
    local_checkpoint(
      Backend& files,
      Owner& ownership,
      std::span<const local_device_spec> devices,
      local_device_spec control,
      std::uint32_t shard,
      local_store_context owner,
      std::uint32_t capacity,
      control_type& head,
      allocator_type& ids,
      append_type& append,
      workload_budget& budget,
      checkpoint_limits limits,
      codec::limits policy,
      local_wal_cursor origin,
      checkpoint_pins pins,
      workload_reservation held)
      : held_(std::move(held))
      , files_(files)
      , ownership_(ownership)
      , devices_(devices)
      , control_(std::move(control))
      , shard_(shard)
      , owner_(owner)
      , capacity_(capacity)
      , head_(head)
      , ids_(ids)
      , append_(append)
      , budget_(budget)
      , limits_(limits)
      , origin_(origin)
      , pins_(std::move(pins))
      , execution_(policy, abort_)
      , tasks_([this](std::exception_ptr failure) noexcept {
          first_.observe(std::move(failure));
          ended();
      }) {}

    static runtime::operation_error error(errc code) noexcept {
        return detail::path_error(code);
    }
    void tell_holding() noexcept {
        while (!holding_.empty())
            static_cast<void>(holding_.front().tell({}));
    }
    // The failure that ends this owner is told once, after it is kept.
    void ended() noexcept {
        if (ended_told_ || !first_.failed() || !failures_) return;
        ended_told_ = true;
        failures_(
          local_storage_failure{
            local_storage_path::control, std::nullopt, first_});
    }
    runtime::result<void>
    take_boundary(const local_durable_boundary& boundary) noexcept {
        try {
            return pins_.observe(boundary);
        } catch (...) {
            const auto answer = detail::answer_thrown(first_);
            ended();
            return runtime::failure(answer);
        }
    }

    seastar::future<output> ask(bool apart) {
        if (closing_ || closed_ || first_.failed())
            return seastar::make_ready_future<output>(
              runtime::failure(error(errc::closed)));
        if (running_) {
            if (!next_) next_.emplace();
            return next_->get_shared_future();
        }
        serving_.emplace();
        auto served = serving_->get_shared_future();
        try {
            if (auto started = start(apart); !started)
                return seastar::make_ready_future<output>(
                  runtime::failure(started.error()));
        } catch (...) {
            return seastar::current_exception_as_future<output>();
        }
        return served;
    }

    // A run the append path asked for runs `apart`, in this owner's budget's
    // group, so it is neither scheduled nor accounted as an append.
    runtime::result<void> start(bool apart) {
        // Set first: the run may finish before spawn returns.
        running_ = true;
        runtime::result<void> spawned;
        try {
            spawned = tasks_.spawn([this, apart] {
                if (!apart) return serve();
                return seastar::with_scheduling_group(
                  budget_.scheduling_group(), [this] { return serve(); });
            });
        } catch (...) {
            serving_.reset();
            running_ = false;
            throw;
        }
        if (!spawned) {
            serving_.reset();
            running_ = false;
        }
        return spawned;
    }
    // A run nobody waits for: now, or after the one in flight.
    void demand() noexcept {
        if (closing_ || closed_ || first_.failed()) return;
        try {
            if (running_) {
                if (!next_) next_.emplace();
                return;
            }
            serving_.emplace();
            // A scope that cannot take the run has put this back already.
            if (const auto started = start(true); !started) return;
        } catch (...) {
        }
    }
    // One run for a rotation held at the retained limit. Started inside this
    // owner's scope, so close() joins it; nothing here touches the owner after
    // the wait.
    seastar::future<runtime::result<void>> relieve() {
        const auto ran = co_await ask(true);
        if (!ran) co_return runtime::failure(ran.error());
        // Files left below the cutoff are left by a failure the reclaim
        // kept (reclaim_wal_prefix()): none kept is no fact of the device.
        if (ran->wal_owed != 0)
            co_return runtime::failure(
              ran->wal_failed.value_or(error(errc::invariant_violation)));
        co_return runtime::result<void>{};
    }

    seastar::future<> serve() {
        while (serving_) {
            // Replaced by the run's outcome, or not given for its exception.
            output outcome = runtime::failure(error(errc::invariant_violation));
            std::exception_ptr thrown;
            try {
                outcome = co_await run();
            } catch (...) {
                thrown = std::current_exception();
                // One of no expected family ends this owner, whether or not
                // anyone waits for this run.
                if (!detail::recognized(thrown)) {
                    first_.observe(thrown);
                    ended();
                }
            }
            publishing_ = false;
            auto served = std::move(*serving_);
            serving_.reset();
            if (next_) {
                serving_.emplace(std::move(*next_));
                next_.reset();
            } else {
                running_ = false;
            }
            if (thrown)
                served.set_exception(std::move(thrown));
            else
                served.set_value(std::move(outcome));
        }
    }

    seastar::future<output> run() {
        // Whoever asked for covered entries to be let go, or for marks to be
        // released, is served by the run that starts after it asked.
        const bool letting_go = std::exchange(letting_go_, false);
        const bool releasing = std::exchange(releasing_, false);
        if (first_.failed()) co_return runtime::failure(error(errc::closed));
        // The cut, in one synchronous step.
        const auto obligations = append_.obligations(
          [](const local_obligation&) {});
        if (!obligations) co_return runtime::failure(obligations.error());
        const auto previous = head_.snapshot();
        if (!previous) co_return runtime::failure(previous.error());
        if (
          previous->fields.checkpoint != pins_.continues()
          || (append_.wal_recovered() && !recovered_))
            co_return runtime::failure(error(errc::wrong_context));
        const auto begin = head_.checkpoint_end().value_or(origin_);
        std::optional<local_wal_cursor> held;
        if (holds_ != 0 || kept_) held = begin;
        const auto end = checkpoint_cutoff(owner_, *obligations, held, begin);
        if (!end) co_return runtime::failure(end.error());
        runtime::first_failure observed;
        append_.durable_boundaries(
          [this, &observed](const local_durable_boundary& boundary) {
              observed.observe(pins_.observe(boundary));
          });
        if (observed.failed())
            co_return runtime::failure(observed.outcome().error());
        // The cutoff stands still: removals still owed are tried again, and the
        // table is published only for let_go() or release_marks().
        if (*end == begin && !(letting_go && pins_.lingering()) && !releasing) {
            co_await settle_debts();
            co_await retire_discards();
            checkpoint_outcome idle{begin, false, 0, unretired()};
            co_await reclaim(idle);
            co_return idle;
        }
        auto cut = pins_.capture(owner_, *end);
        if (!cut) co_return runtime::failure(cut.error());
        auto pinned = co_await pin_durable_boundaries(
          files_,
          ownership_,
          devices_,
          shard_,
          *cut,
          budget_,
          limits_.metadata,
          execution_);
        if (!pinned) {
            // Footers are pinned in order; the first one left is the one
            // that could not be read back.
            if (cut->installed() < cut->refresh().size())
                unpinned_.emplace(
                  cut->refresh()[cut->installed()].history.segment);
            const auto code = pinned.error().code();
            if (
              (code == errc::corrupt_data || code == errc::malformed_data)
              && failures_ && !damage_told_) {
                damage_told_ = true;
                runtime::first_failure damage;
                damage.observe(pinned.error());
                failures_(
                  local_storage_failure{
                    local_storage_path::damage, unpinned_, damage});
            }
            co_return runtime::failure(pinned.error());
        }
        unpinned_.reset();

        auto sequence = co_await ids_.allocate_object(execution_);
        if (!sequence) co_return runtime::failure(sequence.error());
        detail::checkpoint_pages pages{
          &cut->entries(),
          owner_,
          control_.identity.metadata_alignment,
          *sequence,
          capacity_,
          limits_.metadata};
        auto root = co_await detail::encode_checkpoint_root(
          pages, begin, *end, execution_);
        if (!root) co_return runtime::failure(root.error());
        const auto reference = root->reference;
        auto bundle = co_await local_bundle::make(
          reference,
          std::move(root->expected),
          std::move(root->bytes),
          budget_,
          limits_.metadata,
          execution_);
        if (!bundle) co_return runtime::failure(bundle.error());
        // Every pinned footer was read back above: the file may be exposed,
        // unless the device failed since (share_device_latch()).
        const auto exposed = [this](codec::cooperative_work&) {
            return seastar::make_ready_future<runtime::result<void>>(
              latch_proof(latch_));
        };
        auto published = co_await publish_local_bundle(
          files_,
          ownership_,
          control_,
          shard_,
          std::move(*bundle),
          pages,
          exposed,
          budget_,
          execution_,
          latch_);
        // Refused for want of space with nothing of it visible: published once
        // more, once the control reserve was given up for it
        // (local_control_owner::space_given()).
        if (
          co_await head_.space_given(
            published.publication.space_refused, latch_)) {
            auto again = co_await detail::encode_checkpoint_root(
              pages, begin, *end, execution_);
            // The root encoded again must be the one this run names
            // (`reference`); one that is not publishes nothing.
            if (again && again->reference == reference) {
                auto remade = co_await local_bundle::make(
                  reference,
                  std::move(again->expected),
                  std::move(again->bytes),
                  budget_,
                  limits_.metadata,
                  execution_);
                if (remade) {
                    published = local_bundle_publication{};
                    published = co_await publish_local_bundle(
                      files_,
                      ownership_,
                      control_,
                      shard_,
                      std::move(*remade),
                      pages,
                      exposed,
                      budget_,
                      execution_,
                      latch_);
                }
            }
        }
        if (!published.reference) {
            // Its name may be there all the same, as after a rename whose
            // directory sync failed; nothing will ever reference it.
            owe(reference.sequence());
            // Named whenever nothing failed (publish_local_bundle()).
            if (!published.publication.failure.failed())
                co_return runtime::failure(error(errc::invariant_violation));
            co_return runtime::failure(
              published.publication.failure.outcome().error());
        }

        // The head moves only now that its bundle is durable, and only from
        // the head this cut was taken under. A hold taken meanwhile wins over
        // a cut whose cutoff moved; one whose cutoff stands still keeps it.
        const auto replaced = previous->fields.checkpoint;
        const bool moved = *end != begin;
        auto updated = co_await head_.update(
          [this, replaced, reference, moved](
            local_shard_control& fields) -> runtime::result<void> {
              if (fields.checkpoint != replaced)
                  return runtime::failure(error(errc::wrong_context));
              if (moved && (holds_ != 0 || kept_))
                  return runtime::failure(error(errc::queue_full));
              fields.checkpoint = reference;
              publishing_ = true;
              return {};
          },
          [](
            const local_control_snapshot&,
            const local_shard_control&,
            codec::cooperative_work&) {
              return seastar::make_ready_future<runtime::result<void>>(
                runtime::result<void>{});
          },
          execution_);
        publishing_ = false;
        // Whoever asked for a hold meanwhile is told: the head stands.
        tell_holding();
        if (
          updated.failure.failed()
          || updated.disposition != local_publication_disposition::durable) {
            if (head_.fenced()) {
                // The update's own failure ends this owner and is what it
                // tells, a device's error as the decision log's carries;
                // `closed` only when the update had none.
                detail::merge_failure(first_, updated.failure);
                first_.observe(error(errc::closed));
                ended();
            }
            // An update that touched nothing leaves the bundle referenced by
            // nothing, so it goes; after anything else it may be the head.
            if (
              updated.disposition == local_publication_disposition::untouched
              && !head_.fenced() && !co_await retire(reference.sequence()))
                owe(reference.sequence());
            // Durable or failed, as every publication is.
            if (!updated.failure.failed())
                co_return runtime::failure(error(errc::invariant_violation));
            co_return runtime::failure(updated.failure.outcome().error());
        }

        // Durable: the cut is the table; whoever keeps what a start names is
        // told in the same step.
        const auto entries = static_cast<std::uint32_t>(cut->entries().size());
        const checkpoint_mark told{cut->cut(), *end};
        if (auto adopted = pins_.adopt(std::move(*cut)); !adopted) {
            first_.observe(adopted.error());
            ended();
        } else {
            pins_.continue_from(reference);
            if (checkpointed_) checkpointed_(told);
        }
        if (replaced) owe(replaced->sequence());
        co_await settle_debts();
        co_await retire_discards();
        checkpoint_outcome done{*end, true, entries, unretired()};
        co_await reclaim(done);
        co_return done;
    }

    // Removes the WAL files below the durable cutoff's file, only once that
    // head is durable; a hold keeps the head where a scan reads from, so no
    // scan reads a file this removes.
    seastar::future<> reclaim(checkpoint_outcome& run) {
        const auto cutoff = head_.checkpoint_end();
        if (!cutoff) co_return;
        const auto reclaimed = co_await reclaim_wal_prefix(
          files_, control_, shard_, *cutoff, append_, latch_);
        run.wal_removed = reclaimed.removed;
        run.wal_recycled = reclaimed.recycled;
        run.wal_owed = reclaimed.owed;
        run.wal_failed = reclaimed.failed;
    }

    // A fixed table: when it is full the oldest debt is dropped, and the next
    // open removes every bundle below the head anyway.
    void owe(local_object_sequence sequence) noexcept {
        if (debts_ == debt_.size()) {
            std::move(debt_.begin() + 1, debt_.end(), debt_.begin());
            --debts_;
        }
        debt_[debts_++] = sequence.value();
    }
    [[nodiscard]] std::uint32_t unretired() const noexcept { return debts_; }
    seastar::future<> settle_debts() {
        std::uint32_t kept = 0;
        const auto owed = debts_;
        for (std::uint32_t i = 0; i != owed; ++i) {
            const auto sequence = local_object_sequence::make(debt_[i]);
            if (sequence && !co_await retire(*sequence))
                debt_[kept++] = debt_[i];
        }
        debts_ = kept;
    }
    seastar::future<> retire_discards() {
        if (!decisions_) co_return;
        std::uint64_t after = 0;
        while (const auto next = pins_.next_retirable(after)) {
            after = *next;
            const auto sequence = local_decision_sequence::make(*next);
            if (!sequence) {
                pins_.retired(*next);
                continue;
            }
            // retire() answers every failure under its unlink itself, and
            // keeps a defect for the log's close: nothing is thrown here.
            if (co_await decisions_->retire(*sequence)) pins_.retired(*next);
        }
    }
    // True when the bundle is gone.
    seastar::future<bool> retire(local_object_sequence sequence) {
        co_return bool(latched(
          latch_,
          co_await detail::unlink_sequence_file(
            files_,
            control_.root,
            shard_,
            local_sequence_file::checkpoint,
            sequence.value())));
    }

    // Declared first: released after everything it admitted.
    workload_reservation held_;
    Backend& files_;
    Owner& ownership_;
    std::span<const local_device_spec> devices_;
    local_device_spec control_;
    std::uint32_t shard_;
    local_store_context owner_;
    std::uint32_t capacity_;
    control_type& head_;
    allocator_type& ids_;
    append_type& append_;
    workload_budget& budget_;
    checkpoint_limits limits_;
    local_wal_cursor origin_;
    checkpoint_pins pins_;
    // A run never uses a caller's abort source.
    seastar::abort_source abort_;
    codec::cooperative_work execution_;
    std::optional<seastar::shared_promise<output>> serving_, next_;
    std::array<std::uint64_t, 8> debt_{};
    std::uint32_t debts_{0}, holds_{0};
    bool kept_{false};
    // Holds asked while a run replaced the head: each a node in its
    // caller's frame, told when the replacement ends and at close().
    boost::intrusive::
      list<runtime::waiter<void>, boost::intrusive::constant_time_size<false>>
        holding_;
    runtime::first_failure first_;
    local_failure_sink failures_;
    checkpoint_sink checkpointed_;
    recovery_decision_log<Backend, Owner>* decisions_{nullptr};
    device_latch_ptr latch_;
    bool ended_told_{false}, damage_told_{false};
    std::optional<segment_context> unpinned_;
    bool running_{false}, publishing_{false}, closing_{false}, closed_{false};
    // A run was asked for that publishes for covered entries alone, and one
    // that publishes whatever it finds.
    bool letting_go_{false}, releasing_{false};
    bool recovered_{false};
    // The runs; joined by close().
    runtime::task_scope tasks_;
};

} // namespace kwaque::storage
