#pragma once

#include "src/base/allocation.h"
#include "src/base/error.h"
#include "src/base/invariant.h"
#include "src/codec/cooperative.h"
#include "src/codec/limits.h"
#include "src/runtime/deadlines.h"
#include "src/runtime/error.h"
#include "src/runtime/file.h"
#include "src/runtime/first_failure.h"
#include "src/runtime/shard_affinity.h"
#include "src/runtime/time.h"
#include "src/runtime/timer.h"
#include "src/runtime/waiting.h"
#include "src/storage/checkpoint.h"
#include "src/storage/device_placement.h"
#include "src/storage/format_context.h"
#include "src/storage/fragment_table.h"
#include "src/storage/local_append.h"
#include "src/storage/local_control.h"
#include "src/storage/local_id_allocator.h"
#include "src/storage/local_paths.h"
#include "src/storage/local_store_config.h"
#include "src/storage/page_cache.h"
#include "src/storage/recovery_decision.h"
#include "src/storage/recovery_inventory.h"
#include "src/storage/recovery_merge.h"
#include "src/storage/recovery_plan.h"
#include "src/storage/recovery_publication.h"
#include "src/storage/recovery_successor.h"
#include "src/storage/retention.h"
#include "src/storage/sealed_expectation.h"
#include "src/storage/segment_lifecycle.h"
#include "src/storage/segment_writer.h"
#include "src/storage/segment_writer_state.h"
#include "src/storage/sparse_index.h"
#include "src/storage/sparse_index_owner.h"
#include "src/storage/wal_group_commit.h"
#include "src/storage/wal_reclaimer.h"
#include "src/storage/wal_writer.h"
#include "src/storage/workload_budget.h"

#include <seastar/core/abort_source.hh>
#include <seastar/core/coroutine.hh>
#include <seastar/core/future.hh>
#include <seastar/core/shared_future.hh>

#include <boost/intrusive/list.hpp>

#include <algorithm>
#include <concepts>
#include <cstdint>
#include <exception>
#include <initializer_list>
#include <limits>
#include <memory>
#include <new>
#include <optional>
#include <span>
#include <utility>
#include <variant>
#include <vector>

namespace kwaque::storage {

// The most pins a start may derive is what the most streams and the most
// load slots give.
static_assert(
  maximum_reader_pins
  == 2 * (std::uint64_t{maximum_consume_streams} + maximum_cache_load_slots)
       + 8);

// Where one shard's storage is in its life.
enum class engine_state : std::uint8_t {
    constructed,
    // Opening the control record and whatever follows it.
    starting,
    // A store that was used before, read and not yet taken over; and the
    // state a start is left in when what it read permits no change: a
    // scope the restart plan stopped, or a seal decision to carry out
    // first. Nothing was changed, and whoever owns the segments decides.
    recovering,
    // Appends, readers and removals are served.
    ready,
    stopping,
    stopped,
};

// The bytes of a shard's control reserve (see
// wal_writer_config::control_reserve_bytes): what one WAL rotation, one
// checkpoint and one seal decision publish on the device that holds the
// control record, each file counted at the most it can be. Every one of
// them is local metadata, at most local_metadata_max_bytes, a page too
// (local_metadata_page_capacity()):
// - four control records: the rotation's new head, the checkpoint's new
//   head, and an identity block each for the sequences of the checkpoint's
//   bundle and of the decision (local_id_allocator), a replaced record
//   going only at its successor's rename;
// - the decision's record;
// - the checkpoint's bundle: its root, and its pin table at its fullest
//   (`limits.pins`) cut into pages of checkpoint_page_entries();
// - and one more, for a directory any of them may have to grow by.
// Rounded up to `wal_alignment`, the WAL's, which zero-writes it. At the
// engine's defaults, 1,024 writable segments and so 2,048 pins beside 1,024
// discards in pages of 240 entries under the default metadata limits, that
// is 20 units: 1.25 MiB a shard.
[[nodiscard]] inline runtime::result<byte_count> control_reserve_bytes(
  const checkpoint_limits& limits,
  storage_alignment metadata_alignment,
  storage_alignment wal_alignment,
  const codec::limits& policy) {
    const auto page = checkpoint_page_entries(
      limits.metadata, metadata_alignment, policy);
    if (!page) return runtime::failure(page.error());
    const std::uint64_t entries = std::uint64_t{limits.pins.segments}
                                  + limits.pins.decisions;
    const auto pages = (entries + *page - 1) / *page;
    const auto files = 4U + 1U + 1U + pages + 1U;
    const auto unit = wal_alignment.bytes().value();
    const auto bytes = files * local_metadata_max_bytes.value();
    return byte_count{(bytes + unit - 1) / unit * unit};
}

struct local_engine_config final {
    // The WAL's geometry is its store's: its alignment has no default here.
    // A changed file size is taken at a start: the files of the chain keep
    // their own size until they are reclaimed, and only spares of the new
    // size are kept.
    wal_writer_config wal;
    // A group's WAL portions are written once the writer is free, with no
    // deliberate wait: what arrives while a barrier is in flight joins the
    // next cohort, so cohorts grow with load and an isolated request is not
    // held back.
    wal_group_commit_config commit{
      .maximum_wait = runtime::monotonic_duration{0}};
    local_append_config append{};
    checkpoint_limits checkpoint{};
    segment_table_config table{};
    page_cache_config cache{};
    device_placement_config placement{};
    // What a segment's writer is made with, for the check of the handle
    // credits the appends' budget must hold, and for the fresh flush and
    // recovering publication of a segment a restart found.
    segment_writer_config writer{};
    local_store_io_limits metadata{};
    recovery_decision_limits decisions{};
    recovery_merge_limits merge{};
    recovered_publication_limits publications{};
    // Index roots the shard keeps open: by default two for each sealed
    // segment it keeps open, so that no index lookup is refused for a place.
    // And the rebuilds it runs at once.
    std::optional<std::uint32_t> resident_index_roots;
    std::uint32_t index_rebuilds{default_sparse_index_rebuilds};
    // The consume streams the shard serves at once, which size the pins of
    // every root and generation it opens: twice them and the cache's load
    // slots, and eight more, so that no read meets the bound. Absent, as
    // many as the readers' budget could hold the pins of: four pins a
    // stream, each 512 bytes and one task of that budget.
    std::optional<std::uint32_t> consume_streams;
    // Identities taken from the control record at a time.
    std::uint32_t id_block{256};
    // Handle credits of the appends' budget that are not a segment's: the
    // WAL writer's, three for its head (data, synchronized and completion
    // handles) and three for the successor it keeps made ahead, and two for
    // a header publication.
    std::uint32_t reserved_append_handles{8};
    codec::limits policy{codec::limits::defaults()};
};

// What a start found of one segment of its catalog: one for each entry, in
// catalog order, so the entry names the segment.
struct engine_entry_outcome final {
    // How the inventory found it. For a segment it merged: what its plan
    // did, and why one it stopped stopped. For an expiring one: what its
    // authorization was refused with, when it does not name what the device
    // holds.
    recovery_entry_state state{recovery_entry_state::target};
    recovery_plan_action verdict{recovery_plan_action::retain};
    recovery_plan_reason reason{recovery_plan_reason::none};
    // For an unsealed one it merged: why its walk's content ends after R.
    // `end` or `unwritten` (all-zero space, as a file zero-written past its
    // writes holds there): no write began after R. `torn`, `corrupt`,
    // `malformed` or `foreign`: a write began after R and did not verify,
    // and nothing proves it certified, so R is no upper bound on what was
    // certified here, and whoever owns the segment does not take it as one.
    segment_scan_stop stop{segment_scan_stop::end};
    std::optional<authorization_verdict> refused;
    // Found sealed on its device; for a sealed one, covered before the
    // start's first cut, so a checkpoint of this process can pass its mark
    // (one on a device the start set aside is not).
    bool sealed{false}, covered{false};
    // Unsealed: taken in and told as recovered, or kept to be taken in as a
    // place frees (never to be removed for want of one). It holds PREPAREs
    // above its recovered boundary, which its seal discharges.
    bool recovered{false}, adoptable{false}, pinned{false};
    // On a device the start set aside: nothing of it was read and its
    // decisions stay. Taken in unsealed, its reads stop unavailable; a
    // sealed one is read as the table's set_aside() says.
    bool unavailable{false};
    // Its removal went on and is not finished; its pending seal decision
    // was carried out by this start.
    bool owed{false}, executed{false};
    // The device it is on: where it was found, or where its owner placed
    // one the start set aside.
    device_store_id device;
    // An unsealed one's recovered boundary R: where its footer ends in the
    // file, what it covers of the range and its times.
    runtime::file_position recovered_file_end;
    model::range_logical_end recovered_end;
    std::optional<boundary_times> times;
    // A sealing one's pending decision.
    std::optional<recovery_decision_pin> pending;
};
static_assert(sizeof(engine_entry_outcome) < 128);
// A segment found sealed on its device that its owner's catalog does not
// hold sealed at that generation: a crash between its seal's publication and
// its sealed row, or an index published later whose row was not replaced.
// What it is opened against from now on, as its device holds it, encoded,
// with the times its sealed root carries and its restart mark.
struct engine_found_sealed final {
    // Its entry in the catalog.
    std::uint32_t entry{0};
    restart_mark mark;
    boundary_times times;
    encoded_sealed_expectation expected;
};

// A segment on a data device a start set aside, and that device.
struct engine_set_aside final {
    segment_context segment;
    device_store_id device;
};

// What a start found, for whoever owns the segments. A start that set a
// data device aside once it had read the store, for a failure of what it
// wrote there, read the store again without it: what it reports is what
// that last reading found, but for the decisions it retired and those it
// carried out, which count across its readings.
struct engine_start final {
    engine_state state{engine_state::stopped};
    // The store was used before: its WAL head was closed with a successor.
    bool restarted{false};
    // Unsealed segments the restart found and the table took in, each told
    // to the roll sink as recovered: none is appended to again here. And
    // those the table kept to take in as places among what it takes in
    // free, before any new segment takes one: its bound on what a restart
    // takes in as recovering, twice its writable segments, follows the
    // shard's budget and was below what the catalog lists. None is ever to
    // be removed for want of a place. Prepared segments the table had no
    // prepared place for are counted apart: their owner activates or
    // discards them.
    std::uint32_t recovered{0}, adoptable{0}, unplaced{0};
    // Sealed segments the catalog lists beyond every place and row the
    // table has for them, beside what the start takes in: a catalog longer
    // than this shard's restart bound, as one listed under a larger bound
    // is. They hold nothing; every place they could have held is held until
    // a told checkpoint passes their mark, so their owner's catalog lists
    // no more than this start read until then.
    std::uint32_t unheld{0};
    // Removals the restart went on with: segments under their deleting
    // name that the catalog lists as expiring, and expiring ones found
    // whole and authorized. And segments under their deleting name that
    // the catalog lists as retained: held as they are, under that name,
    // until their owner says they expire.
    std::uint32_t resumed{0}, marked_retained{0};
    // Expiring segments no device holds, and that nothing durable here
    // names any more: removals that finished.
    std::uint32_t gone{0};
    // Removals that are not finished: of those gone on with, and of the
    // segments no device holds that the durable checkpoint or the WAL
    // still names. A request for each finishes it.
    std::uint32_t owed{0};
    // Expiring segments kept because their authorization does not name
    // what the device holds.
    std::uint32_t refused{0};
    // Segments with a durable seal decision that has not been carried
    // out: those on a healthy device are carried out first, and one that
    // could not be proved leaves the shard recovering, with its decision
    // for its owner. Those carried out, and the decisions the start kept,
    // held by the log it makes, so its bound counts them.
    std::uint32_t sealing{0}, executed{0}, kept{0};
    // Segments on a data device the start could not read, or set aside
    // when it failed what the start read or wrote there itself, which their
    // owner named: reported and not read. The device table holds the device
    // failed for what failed it, and the table reads it as its set_aside()
    // says.
    std::uint32_t unavailable{0};
    // Decisions the restart found that nothing reads any more, once its
    // plan let it change the store: those unlinked, and those it could not
    // unlink or keep the name of, which the next start retires.
    std::uint32_t retired{0}, unretired{0};
    // PREPAREs with no segment the catalog explains; the WAL that holds
    // them stays until they are resolved. And the files its chain has.
    std::uint64_t unresolved{0}, wal_files{0};
    // Segments the catalog lists with no origin, prepared and never
    // activated: taken in as prepared, to be activated or discarded by their
    // owner. Those of them something says were written: an entry of the
    // durable checkpoint, a PREPARE, an object of their own at their data
    // start or a publication past their first. Any of these leaves the
    // shard recovering, with nothing changed, for their owner to decide.
    std::uint32_t prepared{0}, conflicts{0};
    // The writable segments the shard takes: its configured bound, or fewer
    // when its budget holds fewer.
    std::uint32_t segments{0};
    // Files the shard keeps to make new ones of: WAL files its checkpoints
    // reclaimed and those a restart made to hold the WAL's files, counted
    // at a restart; and segments' data files its removals gave back.
    std::uint32_t wal_spares{0}, segment_spares{0};
    // WAL files the start could not make to hold the WAL's files, for want
    // of space, quota or admission (see wal_writer_config::retained_files):
    // a rotation that finds no spare makes a fresh file, and the next start
    // makes the rest. A device failure making one fails the start. Of them,
    // those whose unlink failed too, left in the spares' directory for the
    // next start to take in or remove.
    std::uint64_t wal_spares_unmade{0}, wal_spares_left{0};
    // The control reserve is held after the start (see
    // wal_writer_config::control_reserve_bytes): made by this start, or
    // found whole. Not held when the start could not make it for want of
    // space, quota or admission (counted), and then none is held until the
    // next start makes it.
    bool control_reserve{false};
    std::uint64_t control_reserve_unmade{0};
    // Slots past a segment's recovered boundary that the restart fills from
    // the WAL or finds intact, written and flushed before it publishes them;
    // those among them that replace bytes their segment proves were
    // certified. PREPAREs whose slot nothing fills, kept with the WAL that
    // holds them until resolved. And segments whose walk stopped before
    // their file's end with nothing proving certified what follows their
    // published boundary: retained, never read. A file zero-written past its
    // writes, as one is by default, stops there too, so this counts that
    // space as it counts damage; each row's stop says which.
    std::uint64_t materialized{0}, repaired{0}, candidates{0};
    std::uint32_t uncertified_tails{0};
    // Slots above a segment's pin found intact and identical to the PREPARE
    // that names them, which the restart writes again, from the bytes it
    // found identical to that PREPARE, before it flushes and publishes them:
    // a found copy is evidence, not proof
    // that a flush made it durable. Those past the recovered boundary count
    // as materialized too. None after a clean stop, whose checkpoint passed
    // those PREPAREs.
    std::uint64_t rewritten{0};
    // PREPAREs a sealed segment's seal left out, which the WAL still held:
    // its decision discarded them, and the start lets them go.
    std::uint64_t discarded{0};
    // The floor this process numbered its cuts above, and where its WAL
    // head began: above every PREPARE of an earlier process, which replaces
    // an unknown quiet mark. Why a restart's plan stopped, and the first
    // segment, in catalog order, it stopped for; none for the WAL's.
    std::uint64_t cut_floor{0};
    std::optional<local_wal_cursor> head_start;
    recovery_plan_reason stopped{recovery_plan_reason::none};
    std::optional<segment_context> stopped_segment;
    // One row for each catalog entry, and the segments found sealed that
    // their owner's catalog does not hold sealed at their generation, each
    // charged to the shard's maintenance budget while the report holds it
    // (`held`, declared first: released after them).
    std::optional<workload_reservation> held;
    fragment_table<engine_entry_outcome> entries;
    fragment_table<engine_found_sealed> found_sealed;
    // Why the shard is not ready, when it is not.
    runtime::first_failure failure;
};

class local_engine_test_access;

// One shard's storage, composed: the control record and identities, the WAL
// and its group commit, the append owner, the checkpoint owner, the cache,
// the device table and the table of segment owners. It starts a store that
// was never used or restarts one that was, and stops them in the order each
// owner's contract asks for.
//
// A control record with no WAL head says the store was never used. It is
// believed only when the owner lists no segment and no WAL file is there
// that the record never handed out; otherwise the record is older than the
// store, and the start is refused before it writes anything.
//
// A restart reads everything before it changes anything: every durable
// decision, the segments its owner's catalog lists, the durable checkpoint
// and the WAL from the checkpoint's cutoff. Only a plan with no stopped
// scope lets it go on: each recovered segment gets a fresh flush and a
// recovering publication, the WAL head is closed with a successor and never
// resumed, what the restart pinned is restored into the append owner, and
// the checkpoint owner continues the durable table. The removals a restart
// found then go on, and every unsealed segment is told as recovered.
//
// The catalog is the segments that were writable, unresolved or expiring,
// and every sealed one a restart would still look for: the durable
// checkpoint carries an entry for a segment until a checkpoint cut after its
// seal is durable, the WAL above the cutoff holds its PREPAREs, and a start
// fails on an entry its catalog does not explain. The table says which they
// are, see segment_table::restart_names(); a clean stop leaves none but
// those a pinned PREPARE holds. Sealed history beyond that is not in the
// catalog and is opened when it is read, so a start does not grow with what
// the store retains.
//
// Every provider outlives joined stop().
template<
  runtime::file_system_backend Backend,
  local_directory_owner Owner,
  runtime::monotonic_clock Clock>
class local_engine final : public runtime::shard_affine {
public:
    using control_type = local_control_owner<Backend, Owner>;
    using allocator_type = local_id_allocator<Backend, Owner>;
    using wal_type = wal_writer<Backend, Owner>;
    using append_type = local_append<Backend, Owner, Clock>;
    using checkpoint_type = local_checkpoint<Backend, Owner, Clock>;
    using table_type = segment_table<Backend, Owner, Clock>;

    struct providers final {
        Backend& files;
        Owner& ownership;
        // Every configured device, and the one that holds this shard's
        // control record, WAL and checkpoints; borrowed until joined stop().
        std::span<const local_device_spec> devices;
        const local_device_spec& control;
        std::uint32_t shard;
        // The shard's budgets, cut from its workload classes: appends and
        // the table from the foreground; the cache, generations and runs
        // beside them; the control record and checkpoints from metadata,
        // which shares no admission with the appends; recovery, rebuilds
        // and removals from maintenance.
        workload_budget& appends;
        workload_budget& readers;
        workload_budget& metadata;
        workload_budget& maintenance;
    };
    // Told on the shard, each after the owner that reports it is
    // consistent. None may throw. `checkpoints` is told, once for each,
    // every checkpoint that becomes durable, in the checkpoint owner's run
    // and with nothing allocated, the start's own included: its cut and its
    // cutoff, which pass the restart mark of every sealed segment no start
    // after it names (see restart_mark). `expectations` is told of each
    // sealed segment whose publication changed after its seal, with what it
    // is opened against from then on (see segment_expectation_report).
    struct sinks final {
        segment_roll_sink rolls;
        local_failure_sink failures;
        local_retention_sink pressure;
        checkpoint_sink checkpoints{};
        segment_expectation_sink expectations{};
        // Seals that wait for a place no checkpoint can free: see
        // segment_table::report_places.
        sealed_places_sink places{};
    };

    [[nodiscard]] static runtime::result<std::unique_ptr<local_engine>>
    make(providers given, local_engine_config config) {
        // Everything that can refuse the configuration is asked before a
        // store is opened: a start that fails later has changed it.
        for (const auto& valid :
             {config.table.validate(),
              config.placement.validate(),
              config.metadata.validate(),
              config.commit.validate(),
              config.append.validate(),
              config.checkpoint.validate(),
              config.cache.validate(),
              config.decisions.validate(),
              config.merge.validate(),
              config.publications.validate()})
            if (!valid) return runtime::failure(valid.error());
        if (
          config.table.policy != config.policy
          || config.writer.policy != config.policy
          || config.append.policy != config.policy)
            return runtime::failure(detail::path_error(errc::invalid_argument));
        // As many writable segments as configured, or fewer when the
        // appends' budget holds fewer: what each holds idle may take a
        // quarter of its bytes and half of its reservations, beside handle
        // credits for every seal slot, creation and the WAL.
        // A seal of a failed segment reads the WAL and joins its writes as
        // a restart does.
        config.table.wal_scan = config.merge.wal;
        config.table.seal_write_bytes = config.merge.write_bytes;
        const auto effective = effective_segments(given.appends, config);
        if (!effective) return runtime::failure(effective.error());
        config.table.maximum_writable = *effective;
        config.table.maximum_creations = std::min(
          config.table.maximum_creations, *effective);
        config.table.maximum_prepared = std::min(
          config.table.maximum_prepared, *effective);
        // No read waits for a pin: the bound counts, for each stream, its
        // session's pin and its fetch's share, and for each load the cache
        // runs one share, each twice for the root an index lookup reads
        // through; and the owner's pin, a seal's handover, an index
        // publication and retention.
        const auto pinned = reader_pins(given.readers, config);
        if (!pinned) return runtime::failure(pinned.error());
        config.table.readers.maximum_pins = *pinned;
        // The checkpoint pins every writable segment, and each one detached
        // until its own publication covers it.
        config.checkpoint.pins.segments = std::max(
          config.checkpoint.pins.segments,
          std::min(maximum_checkpoint_segments, 2 * *effective));
        // The decisions the shard may have at once, and a start reads back:
        // a seal decision for each segment a restart would take in
        // unsealed, twice the writable, and the discard decisions the
        // checkpoint holds until no durable checkpoint carries them.
        config.decisions.decisions = std::max(
          config.decisions.decisions,
          2 * *effective + config.checkpoint.pins.decisions);
        // The control reserve the WAL keeps beside its files, for these
        // limits.
        const auto reserve = control_reserve_bytes(
          config.checkpoint,
          given.control.identity.metadata_alignment,
          config.wal.alignment,
          config.policy);
        if (!reserve) return runtime::failure(reserve.error());
        config.wal.control_reserve_bytes = *reserve;
        // No more segments written than the append owner attaches. What one
        // restart's catalog lists of the rest the table's validation bounded,
        // and the lowering above only lowers it.
        if (config.table.maximum_writable > config.append.maximum_segments)
            return runtime::failure(detail::path_error(errc::invalid_argument));
        if (
          !given.control.controls() || !given.control.shard_owner(given.shard))
            return runtime::failure(detail::path_error(errc::invalid_argument));
        // The checkpoint owner frees the appends' WAL: it may not wait for
        // what they hold.
        if (given.metadata.shares_admission_with(given.appends))
            return runtime::failure(detail::path_error(errc::invalid_argument));
        // Every writable segment open at once, beside the WAL.
        if (
          auto held = validate_segment_handles(
            given.appends,
            config.writer,
            config.table.handle_demand(config.reserved_append_handles));
          !held)
            return runtime::failure(held.error());
        try {
            return std::unique_ptr<local_engine>{
              new local_engine(given, std::move(config))};
        } catch (const std::bad_alloc&) {
            return runtime::failure(
              detail::path_error(errc::resource_exhausted));
        }
    }
    // The pins every root and generation of a shard may have, derived at
    // its start from what `config` says of its streams and its cache, under
    // `readers`: see local_engine_config. Refused with invalid_argument when
    // it passes what a root or a generation may be given.
    [[nodiscard]] static runtime::result<std::uint32_t> reader_pins(
      const workload_budget& readers,
      const local_engine_config& config) noexcept {
        constexpr std::uint64_t stream_pins = 4;
        constexpr std::uint64_t pin_bytes = 512;
        const auto held = readers.limits();
        const auto streams = config.consume_streams.has_value()
                               ? std::uint64_t{*config.consume_streams}
                               : std::clamp<std::uint64_t>(
                                   std::min(
                                     held.bytes.value()
                                       / (stream_pins * pin_bytes),
                                     std::uint64_t{held.tasks} / stream_pins),
                                   1,
                                   maximum_consume_streams);
        const auto pins = 2 * (streams + config.cache.load_slots) + 8;
        if (pins > maximum_reader_pins)
            return runtime::failure(detail::path_error(errc::invalid_argument));
        return static_cast<std::uint32_t>(pins);
    }
    local_engine(const local_engine&) = delete;
    local_engine& operator=(const local_engine&) = delete;
    ~local_engine() {
        assert_current();
        KWAQUE_INVARIANT(
          invariant_id{"KQ-LOCAL-ENGINE-STOPPED"},
          state_ == engine_state::constructed
            || state_ == engine_state::stopped,
          "local engine destroyed before joined stop");
    }

    [[nodiscard]] engine_state state() const noexcept {
        assert_current();
        return state_;
    }
    // The owners a ready shard serves through. Nothing before it is ready.
    [[nodiscard]] append_type* append() const noexcept {
        assert_current();
        return state_ == engine_state::ready ? append_.get() : nullptr;
    }
    [[nodiscard]] table_type* table() const noexcept {
        assert_current();
        return state_ == engine_state::ready ? table_.get() : nullptr;
    }
    [[nodiscard]] checkpoint_type* checkpoint() const noexcept {
        assert_current();
        return state_ == engine_state::ready ? checkpoint_.get() : nullptr;
    }
    [[nodiscard]] device_table* placement() const noexcept {
        assert_current();
        return state_ == engine_state::ready ? placement_.get() : nullptr;
    }
    // Why the shard stopped serving, when a failure did it: the first
    // failure of the WAL or of the control record, both on the control
    // device, of a segment there that failed that device, or of the append
    // owner's own work.
    [[nodiscard]] const runtime::first_failure& failure() const& noexcept {
        assert_current();
        return failed_;
    }
    const runtime::first_failure& failure() const&& = delete;

    // Starts the shard. `catalog` is what its owner of segments lists; it
    // is borrowed until this returns. A store that cannot be read, or whose
    // owners cannot be made, fails the start and leaves the shard stopped:
    // nothing is left open. A store whose restart plan permits no change
    // leaves it recovering, with nothing changed and nothing open: what
    // was read is in the report, and the shard is started again once its
    // owner of segments has decided, as a new engine. `timer` and the
    // shard's `deadlines`, which segment lifetimes are entries on, outlive
    // joined stop(). A stop asked while this runs ends it at its next step
    // (see stop()). The cuts this process makes are numbered above
    // `cut_floor`: the highest cut an earlier process of the shard told or
    // marked, which its owner of segments keeps, and 0 for a store never
    // used.
    template<runtime::timer_service Timer, typename Deadlines>
    requires std::constructible_from<runtime::deadlines_handle, Deadlines&>
    [[nodiscard]] seastar::future<engine_start> start(
      Timer& timer,
      Deadlines& deadlines,
      std::span<const recovery_catalog_entry> catalog,
      sinks told,
      std::uint64_t cut_floor) {
        assert_current();
        engine_start report;
        if (state_ != engine_state::constructed) {
            report.state = state_;
            report.failure.observe(detail::path_error(errc::closed));
            co_return report;
        }
        state_ = engine_state::starting;
        starting_ = true;
        failures_ = std::move(told.failures);
        checkpoints_ = std::move(told.checkpoints);
        expectations_ = std::move(told.expectations);
        places_ = std::move(told.places);
        report.segments = config_.table.maximum_writable;
        try {
            report.failure.observe(
              co_await started(
                timer,
                runtime::deadlines_handle{deadlines},
                catalog,
                cut_floor,
                std::move(told.rolls),
                std::move(told.pressure),
                report));
        } catch (...) {
            report.failure.observe(std::current_exception());
        }
        if (report.failure.failed() || state_ == engine_state::recovering) {
            // Nothing is served: what was opened is closed again, and what
            // that fails with is no part of why the start failed. A shard
            // left recovering changed nothing, and stays so.
            const bool recovering = state_ == engine_state::recovering
                                    && !report.failure.failed();
            try {
                static_cast<void>(co_await closed());
            } catch (...) {
            }
            state_ = recovering ? engine_state::recovering
                                : engine_state::stopped;
        }
        starting_ = false;
        // A stop asked meanwhile goes on from what the start left.
        while (!started_.empty())
            static_cast<void>(started_.front().tell({}));
        report.state = state_;
        co_return report;
    }

    // The early notice of a stop: admission closes and what is forming
    // forms now. Nothing accepted is failed, and nothing is waited for. A
    // start that runs is ended at its next step, as stop() ends it.
    void stop_admission() noexcept {
        assert_current();
        abort_.request_abort();
        if (starting_) work_abort_.request_abort();
    }

    // Stops the shard: accepted appends drain until each group's result is
    // decided at its one durability barrier (the WAL's for a WAL-placed
    // group, its segment's for a segment-placed one), and each writable
    // segment is closed, not sealed, so the next start finds it unsealed;
    // sessions are ended; lifetimes and removals stop where they stand,
    // with their marks on the device; one checkpoint is asked for, which
    // ends at the WAL's durable end; then the checkpoint owner, the append
    // owner, the group commit, the WAL, the identities, the control record
    // and the cache close, none skipped for another's failure. There is no
    // flag that says the stop was clean: the next start reads the same
    // store. Repeated calls join the first. A stop asked while a start runs
    // ends that start: every step of the start polls its work, which this
    // aborts, so the start fails with aborted at its next step, before the
    // next segment it would read or carry a decision out for, closes what
    // it opened and leaves the store as a crash there would; the stop then
    // goes on from what the start left, once it has returned.
    [[nodiscard]] seastar::future<runtime::result<void>> stop() {
        assert_current();
        if (stopping_) co_return co_await stopping_->get_shared_future();
        if (starting_) {
            abort_.request_abort();
            work_abort_.request_abort();
            while (starting_) {
                runtime::waiter<void> told;
                runtime::no_deadlines* none = nullptr;
                static_cast<void>(
                  co_await told.enlist(started_, nullptr, none, std::nullopt));
            }
            if (stopping_) co_return co_await stopping_->get_shared_future();
        }
        if (
          state_ == engine_state::stopped || state_ == engine_state::constructed
          || state_ == engine_state::recovering) {
            state_ = engine_state::stopped;
            co_return runtime::result<void>{};
        }
        stopping_.emplace();
        state_ = engine_state::stopping;
        abort_.request_abort();
        runtime::first_failure kept;
        try {
            kept = co_await closed();
        } catch (...) {
            kept.observe(std::current_exception());
        }
        state_ = engine_state::stopped;
        auto ended = std::move(*stopping_);
        stopping_.reset();
        // An exception of no operational family leaves as itself, to this
        // caller and to every stop that joined it.
        if (kept.exception() && !detail::recognized(kept.exception())) {
            ended.set_exception(kept.exception());
            std::rethrow_exception(kept.exception());
        }
        const auto outcome = detail::settled(kept);
        ended.set_value(outcome);
        co_return outcome;
    }

private:
    local_engine(providers given, local_engine_config config)
      : files_(given.files)
      , ownership_(given.ownership)
      , devices_(given.devices)
      , control_spec_(given.control)
      , shard_(given.shard)
      , appends_(given.appends)
      , readers_(given.readers)
      , metadata_(given.metadata)
      , maintenance_(given.maintenance)
      , config_(std::move(config))
      , residency_(
          config_.resident_index_roots.value_or(
            2 * config_.table.maximum_open_sealed),
          config_.table.readers)
      , rebuilds_(config_.index_rebuilds) {}

    // Feeds every merged item to the plan and folds the obligation rows
    // that pin anything into one pin per segment, charging the pins a
    // fragment at a time as they grow.
    struct restart_view final {
        recovery_planner* planner;
        seastar::chunked_vector<local_pinned_obligation>* pins;
        std::optional<workload_reservation>* held;
        workload_budget* budget;
        const local_store_context* owner;
        recovery_inventory* inventory;
        seastar::future<runtime::result<bool>>
        operator()(const recovery_item& item) const {
            if (auto observed = planner->observe(item); !observed)
                return seastar::make_ready_future<runtime::result<bool>>(
                  runtime::failure(observed.error()));
            if (const auto* row = std::get_if<recovery_obligation>(&item))
                if (auto folded = fold(*row); !folded)
                    return seastar::make_ready_future<runtime::result<bool>>(
                      runtime::failure(folded.error()));
            // A PREPARE that claims a prepared segment says it was written.
            if (
              const auto* claim = std::get_if<recovery_unresolved_report>(
                &item))
                for (auto& entry : inventory->entries)
                    if (
                      entry.state == recovery_entry_state::prepared
                      && entry.history.segment == claim->claimed)
                        entry.conflict = true;
            return seastar::make_ready_future<runtime::result<bool>>(true);
        }
        runtime::result<void> fold(const recovery_obligation& row) const {
            if (row.pinned != 0 && pins->size() == pins->capacity()) {
                const auto fragment = chunked_fragment_elements(
                  sizeof(local_pinned_obligation));
                const auto before = chunked_allocation_charge(
                  *budget, pins->capacity(), sizeof(local_pinned_obligation));
                const auto after = chunked_allocation_charge(
                  *budget,
                  pins->capacity() + fragment,
                  sizeof(local_pinned_obligation));
                if (!before) return runtime::failure(before.error());
                if (!after) return runtime::failure(after.error());
                if (
                  auto taken = detail::hold_more(
                    *held,
                    *budget,
                    byte_count{after->value() - before->value()});
                  !taken)
                    return taken;
                // The first fragment whole, so that no pin moves.
                try {
                    if (pins->empty()) pins->reserve(fragment);
                } catch (const std::bad_alloc&) {
                    return runtime::failure(
                      detail::path_error(errc::resource_exhausted));
                }
            }
            return fold_pinned_obligation(*pins, row, *owner);
        }
    };
    // The writable segments `appends` holds of what `config` asks for: see
    // make(). Refused when it holds not one.
    static runtime::result<std::uint32_t> effective_segments(
      const workload_budget& appends, const local_engine_config& config) {
        using writer_type = segment_writer<Backend, Owner, Clock>;
        const auto writer = writer_type::idle_charge(appends, config.writer);
        if (!writer) return runtime::failure(writer.error());
        const auto slot = append_type::segment_charge(appends, config.append);
        if (!slot) return runtime::failure(slot.error());
        const auto owner = table_type::owner_charge(appends);
        if (!owner) return runtime::failure(owner.error());
        const auto table = active_sparse_index::admission(
          maximum_object_entries, appends);
        if (!table) return runtime::failure(table.error());
        const auto index = appends.reservation_charge(*table);
        if (!index) return runtime::failure(index.error());
        const auto each = writer->bytes.value() + slot->value() + owner->value()
                          + index->value();
        const auto limits = appends.limits();
        const std::uint64_t by_bytes = limits.bytes.value() / 4 / each;
        // Its writer's reservations, its index's, and the one its retry
        // summary holds once a producer stream has written to it.
        const std::uint64_t by_tasks = limits.tasks / 2
                                       / (writer->reservations + 2U);
        const auto fixed = std::uint64_t{config.reserved_append_handles}
                           + std::uint64_t{config.table.maximum_seals}
                               * segment_seal_handles
                           + std::uint64_t{config.table.maximum_creations}
                               * segment_creation_handles;
        const std::uint64_t by_handles
          = limits.handles > fixed
              ? (limits.handles - fixed) / segment_writer_handles(config.writer)
              : 0;
        const auto held = std::min(
          {std::uint64_t{config.table.maximum_writable},
           by_bytes,
           by_tasks,
           by_handles});
        if (held == 0)
            return runtime::failure(
              detail::path_error(errc::resource_exhausted));
        return static_cast<std::uint32_t>(held);
    }
    // The devices a restart reads: every configured one but those it set
    // aside.
    [[nodiscard]] std::span<const local_device_spec> healthy() const noexcept {
        return healthy_;
    }
    // Whether the start set `device` aside.
    [[nodiscard]] bool is_aside(device_store_id device) const noexcept {
        return std::any_of(
          aside_.begin(), aside_.end(), [device](const set_aside_device& at) {
              return at.device == device;
          });
    }
    // Opens the inventory over the devices the start reads. A read of a
    // segment there that fails the device it is on sets that device aside,
    // as a write the start makes there does (sets_aside()), and the
    // inventory is opened again without it. When the first opening fails
    // otherwise, every configured device is inspected as a store that must
    // exist: data devices judged lost (nothing where a store must be, a
    // pristine one included, or no root at all: not there) or unavailable
    // (a read that failed) are set aside and the inventory is opened again
    // without them, their catalog segments unavailable. Any other verdict,
    // the control device's being anything but ready, or no data device
    // left, leaves the failure: with every device ready, a listed segment
    // missing on one stays a failure, as does a store whose metadata is
    // missing under a root that is there. Each opening sets one device
    // aside or ends, so there are at most as many as devices, and one more.
    seastar::future<runtime::result<recovery_inventory>> open_inventory(
      std::span<const recovery_catalog_entry> catalog,
      table_view<recovery_decision_record> decided,
      codec::cooperative_work& work) {
        for (;;) {
            std::array<device_store_id, maximum_local_devices> asides{};
            for (std::size_t i = 0; i != aside_.size(); ++i)
                asides[i] = aside_[i].device;
            std::optional<device_store_id> on;
            auto found = co_await open_recovery_inventory(
              files_,
              ownership_,
              healthy(),
              shard_,
              catalog,
              decided,
              maintenance_,
              config_.metadata,
              work,
              maximum_recovery_jobs,
              std::span<const device_store_id>{asides.data(), aside_.size()},
              &on);
            if (found) co_return found;
            if (on && may_set_aside(*on, found.error())) {
                if (auto set = set_device_aside(*on, found.error()); !set)
                    co_return runtime::failure(set.error());
                continue;
            }
            if (!aside_.empty()) co_return found;
            auto inspected = co_await inspect_local_recovery(
              files_,
              ownership_,
              devices_,
              maintenance_,
              config_.metadata,
              work);
            if (!inspected) co_return found;
            std::array<set_aside_device, maximum_local_devices> aside{};
            std::size_t asides_found = 0;
            bool data = false;
            for (std::size_t i = 0; i != devices_.size(); ++i) {
                const auto& spec = devices_[i];
                const auto& device = inspected->devices[i];
                const auto verdict = device.verdict;
                if (verdict == recovery_store_verdict::ready) {
                    data = data || spec.stores_data();
                    continue;
                }
                if (spec.controls()) co_return found;
                // A device that cannot be read failed for what its read
                // failed with, an I/O error when that is not the device's;
                // one that is not there is gone.
                set_aside_device set{spec.owner.device()};
                if (verdict == recovery_store_verdict::unavailable) {
                    set.why = device.error && fails_device(*device.error)
                                ? *device.error
                                : runtime::make_file_error(
                                    errc::io_failure,
                                    runtime::file_failure_detail::device_io);
                } else if (verdict != recovery_store_verdict::lost) {
                    // What a store's walk misses is incomplete; only no
                    // root at all is the device not being there.
                    if (verdict != recovery_store_verdict::incomplete)
                        co_return found;
                    const auto rooted = co_await inspect_local_path(
                      files_,
                      spec.root,
                      spec.root,
                      runtime::file_kind::directory,
                      work);
                    if (rooted || rooted.error().code() != errc::not_found)
                        co_return found;
                }
                aside[asides_found++] = set;
            }
            if (asides_found == 0 || !data) co_return found;
            for (std::size_t i = 0; i != asides_found; ++i)
                if (
                  auto set = set_device_aside(aside[i].device, aside[i].why);
                  !set)
                    co_return runtime::failure(set.error());
        }
    }
    // Whether a start may set `device` aside for `why`, a failure of what it
    // read or wrote on that device itself: a segment's files the inventory
    // or the merge read there, a seal decision it carries out there, or a
    // recovered segment's fresh flush and recovering publication. The
    // failure fails the device, as the device table judges one while the
    // shard runs (fails_device()). The device holds data and not the
    // control record, whose failure fails the start; and among the devices
    // the start reads, with `leaving` set aside as well, another holds data.
    // A device that cannot take what the start writes, or give it what it
    // reads, is set aside as one that cannot be read at all is.
    [[nodiscard]] bool may_set_aside(
      device_store_id device,
      const runtime::operation_error& why,
      std::span<const device_store_id> leaving = {}) const noexcept {
        if (!fails_device(why)) return false;
        const auto devices = healthy();
        const auto on = std::find_if(
          devices.begin(), devices.end(), [device](const auto& spec) {
              return spec.owner.device() == device;
          });
        if (on == devices.end() || on->controls()) return false;
        const bool other = std::any_of(
          devices.begin(), devices.end(), [&](const auto& spec) {
              const auto id = spec.owner.device();
              return spec.stores_data() && id != device
                     && std::find(leaving.begin(), leaving.end(), id)
                          == leaving.end();
          });
        return other;
    }
    // Whether the start sets `device` aside for `why` once it has found the
    // store (may_set_aside()): its owner names the device for every segment
    // the start found there, as the start names the device for every
    // segment it could not read.
    [[nodiscard]] bool sets_aside(
      device_store_id device,
      const runtime::operation_error& why,
      const recovery_inventory& found,
      std::span<const recovery_catalog_entry> catalog,
      std::span<const device_store_id> leaving = {}) const noexcept {
        if (!may_set_aside(device, why, leaving)) return false;
        for (std::size_t i = 0; i != found.entries.size(); ++i) {
            const auto& entry = found.entries[i];
            if (
              entry.state != recovery_entry_state::gone
              && entry.device == device && catalog[i].device != device)
                return false;
        }
        return true;
    }
    // Sets `device` aside for the rest of the start and of the shard's
    // life, for what failed it there: the start reads it no more (see
    // sets_aside()), and the table and the device table are told why.
    runtime::result<void> set_device_aside(
      device_store_id device, const runtime::operation_error& why) {
        try {
            aside_.push_back({device, why});
        } catch (const std::bad_alloc&) {
            return runtime::failure(
              detail::path_error(errc::resource_exhausted));
        }
        std::erase_if(healthy_, [device](const local_device_spec& spec) {
            return spec.owner.device() == device;
        });
        return {};
    }
    // Carries out one pending seal decision at a start, on the device that
    // holds it, as the table carries one out while the shard runs
    // (execute_recovered_seal_indexed()): the WAL read whole from `cutoff`,
    // a fresh retry object, and an index the verifying walk builds, which
    // its publication names, its writes joined as the merge joins them. It
    // shares no device latch: none exists before the append owner does.
    // `sealing` is set once the retry object is taken and the seal itself
    // runs: a failure after that is of the seal's work on the device.
    seastar::future<runtime::result<recovered_seal_outcome>> execute_pending(
      const recovery_entry& entry,
      const recovery_catalog_entry& listed,
      const local_shard_control& fields,
      std::optional<local_wal_cursor> cutoff,
      codec::cooperative_work& work,
      bool& sealing) {
        using output = runtime::result<recovered_seal_outcome>;
        const auto devices = healthy();
        const auto on = std::find_if(
          devices.begin(), devices.end(), [&entry](const auto& spec) {
              return spec.owner.device() == entry.device;
          });
        if (on == devices.end() || !entry.pending_seal)
            co_return output{
              runtime::failure(detail::path_error(errc::wrong_context))};
        auto wal = config_.merge.wal;
        wal.metadata = config_.metadata;
        auto limits = config_.table.scan;
        limits.metadata = config_.metadata;
        const recovery_suffix_source source{
          devices,
          fields,
          cutoff,
          recovery_target{
            listed.descriptor,
            listed.header,
            entry.history.logical_origin,
            entry.publication.state,
            entry.generation,
            entry.publication.boundary,
            std::nullopt},
          wal,
          std::nullopt};
        auto config = config_.writer;
        const auto retry = co_await ids_->allocate_object(work);
        if (!retry) co_return output{runtime::failure(retry.error())};
        config.retry_object = *retry;
        sealing = true;
        std::unique_ptr<active_sparse_index> indexed;
        co_return co_await execute_recovered_seal_indexed<Clock>(
          files_,
          ownership_,
          control_spec_,
          *on,
          shard_,
          source,
          *entry.pending_seal,
          maintenance_,
          config,
          limits,
          config_.table.stride,
          *ids_,
          indexed,
          work,
          nullptr,
          nullptr,
          config_.merge.write_bytes,
          nullptr);
    }
    // The segments found sealed that their owner's catalog does not hold
    // sealed at the generation their device holds: each with what it is
    // opened against from now on, from what the inventory read and verified
    // of it, encoded, in a table made with exactly their number and charged
    // while the report holds it. Its mark is given once the head start is
    // known. A sealed extent that does not begin at its catalog origin is
    // wrong_context.
    runtime::result<void> note_found_sealed(
      std::span<const recovery_catalog_entry> catalog,
      const recovery_inventory& inventory,
      engine_start& report) {
        const auto found = [&](std::size_t i) {
            const auto& entry = inventory.entries[i];
            return entry.state == recovery_entry_state::target
                   && entry.publication.state == local_object_state::sealed
                   && entry.sealed && entry.sealed_times
                   && catalog[i].sealed != entry.generation;
        };
        std::uint32_t count = 0;
        for (std::size_t i = 0; i != inventory.entries.size(); ++i)
            if (found(i)) ++count;
        if (count == 0) return {};
        const auto charge = fragment_table<engine_found_sealed>::charge(
          maintenance_, count);
        if (!charge) return runtime::failure(charge.error());
        if (
          auto taken = detail::hold_more(report.held, maintenance_, *charge);
          !taken)
            return taken;
        try {
            report.found_sealed = fragment_table<engine_found_sealed>::make(
              count);
            for (std::size_t i = 0; i != inventory.entries.size(); ++i) {
                if (!found(i)) continue;
                const auto& entry = inventory.entries[i];
                auto expected = expect_sealed(
                  entry.device,
                  entry.generation,
                  entry.publication,
                  catalog[i].descriptor,
                  entry.history.logical_origin,
                  entry.history.data_start,
                  *entry.sealed);
                if (!expected)
                    return runtime::failure(
                      detail::path_error(expected.error().code()));
                auto encoded = encode_sealed_expectation(*expected);
                if (!encoded)
                    return runtime::failure(
                      detail::path_error(encoded.error().code()));
                report.found_sealed.push(
                  engine_found_sealed{
                    static_cast<std::uint32_t>(i),
                    {},
                    *entry.sealed_times,
                    *encoded});
            }
        } catch (const std::bad_alloc&) {
            return runtime::failure(
              detail::path_error(errc::resource_exhausted));
        }
        return {};
    }
    // The segments on the devices the start set aside, kept for the life of
    // the shard in a table of exactly their number, charged to maintenance.
    runtime::result<void> note_set_aside(const recovery_inventory& inventory) {
        std::uint32_t count = 0;
        for (const auto& entry : inventory.entries)
            if (entry.state == recovery_entry_state::unavailable) ++count;
        if (count == 0) return {};
        const auto charge = fragment_table<engine_set_aside>::charge(
          maintenance_, count);
        if (!charge) return runtime::failure(charge.error());
        if (
          auto taken = detail::hold_more(aside_held_, maintenance_, *charge);
          !taken)
            return taken;
        try {
            set_aside_ = fragment_table<engine_set_aside>::make(count);
        } catch (const std::bad_alloc&) {
            return runtime::failure(
              detail::path_error(errc::resource_exhausted));
        }
        for (const auto& entry : inventory.entries)
            if (entry.state == recovery_entry_state::unavailable)
                set_aside_.push({entry.history.segment, entry.device});
        return {};
    }
    // Whether a decision the start keeps is a seal of a segment on a device
    // it set aside whose plan reads the WAL: not the empty plan.
    [[nodiscard]] static bool kept_wal_reading(
      const recovery_decision_record& kept,
      const recovery_inventory& inventory) noexcept {
        const auto& value = kept.value;
        if (value.action != local_recovery_action::seal_at) return false;
        if (
          value.prepare_digest
          == empty_suffix_plan(value.segment, value.target_position))
            return false;
        return std::any_of(
          inventory.entries.begin(),
          inventory.entries.end(),
          [&value](const recovery_entry& entry) {
              return entry.state == recovery_entry_state::unavailable
                     && entry.history.segment == value.segment;
          });
    }

    // What a restart read and established before the append owner exists.
    struct restarted final {
        // Declared first: released after the pins it pays for.
        std::optional<workload_reservation> held;
        recovery_inventory inventory;
        // One for each segment the rebuilt obligation rows pin.
        seastar::chunked_vector<local_pinned_obligation> pins;
        std::optional<loaded_checkpoint> durable;
        std::optional<recovered_publications> published;
        // The decisions it found and kept, which the log it makes holds
        // again.
        seastar::chunked_vector<recovery_decision_record> decided;
    };

    template<runtime::timer_service Timer>
    seastar::future<runtime::result<void>> started(
      Timer& timer,
      runtime::deadlines_handle deadlines,
      std::span<const recovery_catalog_entry> catalog,
      std::uint64_t cut_floor,
      segment_roll_sink rolls,
      local_retention_sink pressure,
      engine_start& report) {
        codec::cooperative_work work{config_.policy, work_abort_};
        auto control = co_await control_type::open(
          files_,
          ownership_,
          control_spec_,
          shard_,
          false,
          metadata_,
          config_.metadata,
          work);
        if (!control) co_return runtime::failure(control.error());
        control_ = std::move(*control);
        const auto opened = control_->snapshot();
        if (!opened) co_return runtime::failure(opened.error());
        auto ids = allocator_type::make(*control_, metadata_, config_.id_block);
        if (!ids) co_return runtime::failure(ids.error());
        ids_ = std::move(*ids);

        std::optional<restarted> recovered;
        if (!opened->fields.wal_head) {
            // Never used, unless the store says otherwise: a segment its
            // owner lists, or a WAL file the record never handed out, is a
            // store the record is older than. It is refused with nothing
            // written over it.
            if (!catalog.empty())
                co_return runtime::failure(
                  detail::path_error(errc::wrong_context));
            auto unallocated = co_await holds_unallocated_wal(
              files_,
              ownership_,
              control_spec_,
              shard_,
              opened->fields.wal_high,
              work);
            if (!unallocated) co_return runtime::failure(unallocated.error());
            if (*unallocated)
                co_return runtime::failure(
                  detail::path_error(errc::wrong_context));
            // The first WAL head is made here.
            auto writer = wal_type::make(
              *control_,
              *ids_,
              appends_,
              config_.wal,
              wal_start_intent::known_unactivated);
            if (!writer) co_return runtime::failure(writer.error());
            writer_ = std::move(*writer);
            if (auto made = co_await writer_->bootstrap(work); !made)
                co_return made;
        } else {
            report.restarted = true;
            state_ = engine_state::recovering;
            // Every configured device is read until the start sets one
            // aside.
            try {
                healthy_.assign(devices_.begin(), devices_.end());
            } catch (const std::bad_alloc&) {
                co_return runtime::failure(
                  detail::path_error(errc::resource_exhausted));
            }
            auto fields = opened->fields;
            // The entries whose decision this start carried out, across its
            // readings of the store.
            std::vector<std::uint32_t> executed;
            for (;;) {
                bool again = false;
                auto read = co_await restart(
                  fields, catalog, work, report, executed, again);
                if (!read) co_return runtime::failure(read.error());
                if (!again) {
                    // Nothing may be changed: the shard stays recovering.
                    if (!*read) co_return runtime::result<void>{};
                    recovered.emplace(std::move(**read));
                    break;
                }
                // A data device failed what the start wrote there and was
                // set aside: the WAL owner the reading made is closed, and
                // the store is read again without the device, from the
                // control record as the reading's writes left it.
                runtime::first_failure closing;
                if (writer_) co_await joined(closing, writer_->close());
                writer_.reset();
                if (closing.failed()) co_return closing.outcome();
                const auto now = control_->snapshot();
                if (!now) co_return runtime::failure(now.error());
                fields = now->fields;
            }
            state_ = engine_state::starting;
            if (auto noted = note_set_aside(recovered->inventory); !noted)
                co_return noted;
            // The WAL's files made or removed to the number it keeps, now
            // that it took in what its directories hold. Only then is the
            // head's successor made ahead, of one of its spares.
            if (auto held = co_await writer_->hold_files(work); !held)
                co_return held;
            report.wal_spares = writer_->spares().size();
            writer_->prepare_successor();
            if (
              auto stale = co_await remove_stale_checkpoints(
                files_, ownership_, control_spec_, shard_, *control_, work);
              !stale)
                co_return runtime::failure(stale.error());
        }
        report.wal_spares_unmade = writer_->statistics().spares_unmade;
        report.wal_spares_left = writer_->statistics().spares_left;
        report.control_reserve = control_->reserve().has_value();
        report.control_reserve_unmade = writer_->statistics().reserve_unmade;
        // Where the WAL's data begins in a file: the head holds nothing yet.
        const auto wal = writer_->progress();
        if (!wal) co_return runtime::failure(detail::path_error(errc::closed));
        const auto data_start = wal->reserved.position();

        auto commit = wal_group_commit::make(
          *writer_, appends_, config_.commit);
        if (!commit) co_return runtime::failure(commit.error());
        commit_ = std::move(*commit);
        if (auto begun = commit_->template start<Clock>(timer); !begun)
            co_return begun;
        auto append = append_type::make(
          appends_,
          *commit_,
          *writer_,
          config_.append,
          [this](const local_storage_failure& failure) noexcept {
              failed_storage(failure);
          },
          [this, told = std::move(pressure)](
            const local_retention_pressure& held) noexcept {
              if (!told) return;
              // What holds the WAL is a segment on a device the start set
              // aside: that device is the cause, until it returns.
              if (held.segment)
                  for (const auto& aside : set_aside_)
                      if (aside.segment == *held.segment) {
                          auto named = held;
                          named.device = aside.device;
                          told(named);
                          return;
                      }
              told(held);
          });
        if (!append) co_return runtime::failure(append.error());
        append_ = std::move(*append);
        append_->retry_pressure(deadlines);
        if (auto bound = append_->bind_shutdown(abort_); !bound)
            co_return bound;
        // Where this start's WAL head begins: every PREPARE of an earlier
        // process lies below it.
        const auto head_start = append_->wal_end();
        report.cut_floor = cut_floor;
        if (head_start) report.head_start = *head_start;
        if (recovered) {
            // What the restart pinned holds its WAL file as a failed group
            // does, until a supplied resolution or a removal releases it.
            if (
              auto restored = append_->restore_pinned(
                table_view<local_pinned_obligation>{recovered->pins});
              !restored)
                co_return restored;
        }

        // The unreclaimed WAL begins in its oldest file while no checkpoint
        // says otherwise.
        const auto oldest = append_->retained_wal().oldest();
        if (!oldest)
            co_return runtime::failure(detail::path_error(errc::closed));
        // A file the WAL holds, at a position its own cursor was made with.
        const auto origin = local_wal_cursor::make(*oldest, data_start);
        KWAQUE_INVARIANT(
          invariant_id{"KQ-ENGINE-WAL-ORIGIN"},
          origin.has_value(),
          "the WAL's oldest file and its data start made no cursor");
        auto checkpoint = checkpoint_type::make(
          files_,
          ownership_,
          devices_,
          control_spec_,
          shard_,
          *control_,
          *ids_,
          *append_,
          metadata_,
          config_.checkpoint,
          config_.policy,
          *origin);
        if (!checkpoint) co_return runtime::failure(checkpoint.error());
        checkpoint_ = std::move(*checkpoint);
        checkpoint_->report_failures(
          [this](const local_storage_failure& failure) noexcept {
              failed_storage(failure);
          });
        // This process's cuts follow every cut an earlier start told or
        // marked, so restart marks and told checkpoints compare across
        // starts; each durable one is told from here on.
        if (auto numbered = checkpoint_->number_above(cut_floor); !numbered)
            co_return numbered;
        checkpoint_->tell_checkpoints(
          [this](const checkpoint_mark& told) noexcept { checkpointed(told); });
        if (recovered) {
            if (recovered->durable)
                if (
                  auto continued = checkpoint_->restore(
                    std::move(*recovered->durable));
                  !continued)
                    co_return continued;
            if (
              auto covered = checkpoint_->recovered(*recovered->published);
              !covered)
                co_return covered;
            // A segment the catalog lists and its device holds sealed is
            // decided by its own publication: what the durable checkpoint
            // still carries of it leaves with the next one, and is not
            // carried on.
            for (std::uint32_t i = 0; i != report.entries.size(); ++i) {
                const auto& entry = recovered->inventory.entries[i];
                if (
                  entry.state == recovery_entry_state::target
                  && entry.publication.state == local_object_state::sealed) {
                    if (
                      auto covered = checkpoint_->cover(entry.publication);
                      !covered)
                        co_return runtime::failure(covered.error());
                    report.entries[i].covered = true;
                }
            }
            // A seal decision on a device the start did not find that reads
            // the WAL is carried out by a later start from the cutoff its
            // plan was classified from: no cut of this process moves it.
            for (const auto& value : recovered->decided)
                if (kept_wal_reading(value, recovered->inventory)) {
                    checkpoint_->keep_cutoff();
                    break;
                }
        }
        if (auto bound = checkpoint_->bind_retention(); !bound) co_return bound;

        auto cache = page_cache::make(readers_, config_.cache);
        if (!cache) co_return runtime::failure(cache.error());
        cache_ = std::move(*cache);
        auto placement = device_table::make(
          devices_,
          config_.placement,
          [this](const device_report& changed) noexcept {
              if (table_) table_->device_changed(changed);
          },
          deadlines);
        if (!placement) co_return runtime::failure(placement.error());
        placement_ = std::move(*placement);
        // The decisions that seal failed segments while the shard runs.
        auto decisions = recovery_decision_log<Backend, Owner>::make(
          files_,
          ownership_,
          control_spec_,
          shard_,
          *ids_,
          metadata_,
          config_.decisions);
        if (!decisions) co_return runtime::failure(decisions.error());
        decisions_ = std::move(*decisions);
        // What ends the log is a failure of the control record's device,
        // as the checkpoint owner's is: the log is on that device, and only
        // a start reconciles what it left.
        decisions_->report_failures(
          [this](const runtime::first_failure& why) noexcept {
              failed_storage(
                local_storage_failure{
                  local_storage_path::control, std::nullopt, why});
          });
        // The checkpoint owner retires through it the discards no durable
        // checkpoint carries any more; the log closes after that owner.
        checkpoint_->retire_decisions(*decisions_);
        // The control record, its checkpoint and the decisions are on the
        // device that holds the WAL: from here they share its latch with
        // the owners there (device_latch), and give no proof from it after
        // a failure kept there. What the start published before ran with
        // none.
        {
            auto latch = append_->device_latch_of(control_spec_.owner.device());
            if (!latch) co_return runtime::failure(latch.error());
            control_->share_device_latch(*latch);
            checkpoint_->share_device_latch(*latch);
            decisions_->share_device_latch(std::move(*latch));
        }
        // A decision refused for want of space gives up the control
        // reserve, as the control record's own publications do.
        decisions_->share_reserve(*control_);
        // Every decision the start kept is held again, so the log's bound
        // counts it: a carried discard, an unsealed segment's candidates, a
        // seal on a device the start did not find. Each is a step of the
        // start's work, its segment found in the catalog's canonical order.
        if (recovered && !recovered->decided.empty()) {
            const auto ordered = detail::order_recovery_catalog(
              catalog, maintenance_);
            if (!ordered) co_return runtime::failure(ordered.error());
            for (const auto& value : recovered->decided) {
                if (auto ready = co_await detail::path_checkpoint(work); !ready)
                    co_return ready;
                const auto listed = ordered->find(catalog, value.value.segment);
                if (!listed) continue;
                auto held = co_await decisions_->adopt(
                  value.pin, catalog[*listed].descriptor, work);
                if (!held) co_return runtime::failure(held.error());
                ++report.kept;
            }
        }
        auto table = table_type::make(
          {files_,
           ownership_,
           devices_,
           shard_,
           *append_,
           checkpoint_.get(),
           *ids_,
           *cache_,
           residency_,
           rebuilds_,
           appends_,
           readers_,
           maintenance_,
           placement_.get(),
           control_.get(),
           decisions_.get()},
          config_.table);
        if (!table) co_return runtime::failure(table.error());
        table_ = std::move(*table);
        // What the start set aside is placed on by nothing, failed for what
        // failed it there, and read as the table's set_aside() says.
        for (const auto& aside : aside_) {
            table_->set_aside(aside.device, aside.why);
            placement_->failed(aside.device, aside.why);
        }
        table_->report_failures(
          [this](const local_storage_failure& failure) noexcept {
              failed_storage(failure);
          });
        if (expectations_)
            table_->report_expectations(std::move(expectations_));
        if (places_) table_->report_places(std::move(places_));
        if (rolls)
            if (
              auto telling = table_->report_rolls(deadlines, std::move(rolls));
              !telling)
                co_return telling;
        // The data files removals kept, to make new segments' files of.
        auto spares = co_await table_->adopt_spares(work);
        if (!spares) co_return runtime::failure(spares.error());
        report.segment_spares = spares->adopted;

        if (recovered) {
            // The sealed segments the catalog lists, found sealed and
            // covered before the first cut: no checkpoint of an earlier
            // process can pass them, since their marks are its owner's, so
            // each is marked above the floor and above every PREPARE of an
            // earlier process. The checkpoint below passes them when
            // nothing below the head is pinned.
            // Those beyond the table's places were sealed in rows the last
            // process listed them unsealed in: they take rows the unsealed
            // segments taken in below leave free. Those beyond these rows
            // too are owed places among the prepared and those being
            // removed, beside the prepared segments and the removals taken
            // in below (see segment_table::seed_restart_marks()).
            std::uint32_t sealed = 0, uncovered = 0;
            typename table_type::restart_listing listed;
            for (std::uint32_t i = 0; i != report.entries.size(); ++i) {
                const auto& row = report.entries[i];
                const auto& entry = recovered->inventory.entries[i];
                if (row.sealed) ++sealed;
                // A sealed row on a device the start did not find stays
                // listed until a start covers it: its place is never let go
                // in this process.
                if (row.unavailable && catalog[i].sealed) ++uncovered;
                if (takes_in(entry, catalog[i])) ++listed.unsealed;
                if (entry.state == recovery_entry_state::prepared)
                    ++listed.prepared;
                // A removal resume() goes on with, or finishes: not one it
                // holds as retained, which takes no place.
                if (
                  entry.state == recovery_entry_state::gone
                  || (entry.state == recovery_entry_state::deleting
                      && (!entry.marked || entry.expiring)))
                    ++listed.removing;
            }
            if (sealed != 0 && head_start)
                report.unheld += table_->seed_restart_marks(
                  sealed, restart_mark{cut_floor + 1, *head_start}, listed);
            if (uncovered != 0)
                report.unheld += table_->seed_restart_marks(
                  uncovered,
                  restart_mark{
                    std::numeric_limits<std::uint64_t>::max(),
                    report.head_start},
                  listed);
            // Each segment found sealed that its owner does not hold sealed
            // is marked as the sealed ones are.
            for (std::uint32_t i = 0; i != report.found_sealed.size(); ++i)
                report.found_sealed[i].mark = restart_mark{
                  cut_floor + 1, report.head_start};
            // One checkpoint now that the head has its successor: when
            // nothing is pinned its cutoff moves into the new head, the
            // files before it go, and the durable table lets go of what
            // the catalog lists sealed. One that cannot be taken costs the
            // removals below a wait and the next start a longer scan.
            try {
                static_cast<void>(co_await checkpoint_->let_go());
            } catch (...) {
            }
            co_await resume(recovered->inventory, catalog, report, work);
            // A segment the table could not take in leaves the start failed,
            // and nothing is served before start() has closed what it made.
            if (report.failure.failed()) co_return runtime::result<void>{};
        }
        state_ = engine_state::ready;
        co_return runtime::result<void>{};
    }

    // Reads a store that was used and, when its plan permits, establishes
    // what a ready shard stands on. Nothing when the plan permits no
    // change. Only the pending seal decisions on the devices it reads are
    // carried out before it has read everything: a decision is durable, and
    // its segment is read again once it is carried out. `executed` holds,
    // in catalog order, the entries whose decision this start carried out,
    // across its readings. A data device that fails a seal carried out here
    // is set aside on the spot (see sets_aside()); one that fails a
    // recovered segment's fresh flush or publication, after the store was
    // read, is set aside and `again` set, with nothing returned: the caller
    // reads the store again without it, from what is durable then, as the
    // next start would.
    seastar::future<runtime::result<std::optional<restarted>>> restart(
      const local_shard_control& fields,
      std::span<const recovery_catalog_entry> catalog,
      codec::cooperative_work& work,
      engine_start& report,
      std::vector<std::uint32_t>& executed,
      bool& again) {
        using output = runtime::result<std::optional<restarted>>;
        // What a reading reports is what it found: one after a device was
        // set aside reports afresh, and only the decisions retired and those
        // carried out count across readings.
        report.found_sealed = {};
        report.entries = {};
        report.held.reset();
        report.sealing = report.executed = report.unavailable = 0;
        report.refused = report.unretired = 0;
        report.unresolved = report.wal_files = 0;
        report.materialized = report.repaired = report.candidates = 0;
        report.rewritten = 0;
        report.discarded = 0;
        report.uncertified_tails = report.prepared = report.conflicts = 0;
        report.stopped = recovery_plan_reason::none;
        report.stopped_segment.reset();
        // What a restart collects is reserved before anything is read,
        // charged to maintenance, so that none outgrows its charge: the
        // catalog's descriptors and every decision discovery may find naming
        // a catalog segment, each in fragments, and the sequences of as many
        // naming none, in one allocation. The pins the merge's obligation
        // rows fold to are charged as they grow. A catalog longer than one
        // restart reads is refused here.
        if (catalog.size() > maximum_recovery_catalog)
            co_return output{
              runtime::failure(detail::path_error(errc::out_of_range))};
        const std::size_t bound = config_.decisions.decisions;
        const auto kept = chunked_allocation_charge(
          maintenance_, bound, sizeof(recovery_decision_record));
        const auto named = maintenance_.allocation_charge(
          byte_count{bound * sizeof(local_decision_sequence)});
        if (!kept) co_return output{runtime::failure(kept.error())};
        if (!named) co_return output{runtime::failure(named.error())};
        const auto both = kept->checked_add(*named);
        if (!both)
            co_return output{
              runtime::failure(detail::path_error(errc::out_of_range))};
        auto collected = maintenance_.try_reserve(*both);
        if (!collected) co_return output{runtime::failure(collected.error())};
        // The catalog's descriptors, in fragments.
        auto listed = chunked_allocation_charge(
          maintenance_, catalog.size(), sizeof(local_segment_descriptor));
        if (!listed) co_return output{runtime::failure(listed.error())};
        auto described = maintenance_.try_reserve(*listed);
        if (!described) co_return output{runtime::failure(described.error())};
        // One outcome row for each catalog entry, charged while the report
        // holds it.
        if (!catalog.empty()) {
            const auto rows = fragment_table<engine_entry_outcome>::charge(
              maintenance_, static_cast<std::uint32_t>(catalog.size()));
            if (!rows) co_return output{runtime::failure(rows.error())};
            if (
              auto taken = detail::hold_more(report.held, maintenance_, *rows);
              !taken)
                co_return output{runtime::failure(taken.error())};
        }
        const auto owner = control_spec_.shard_owner(shard_);
        if (!owner)
            co_return output{
              runtime::failure(detail::path_error(errc::invalid_argument))};
        seastar::chunked_vector<local_segment_descriptor> descriptors;
        // Each fragment of the decisions found stays one allocation in every
        // charge profile.
        static_assert(
          seastar::chunked_vector<recovery_decision_record>::max_frag_bytes()
          <= maximum_contiguous_allocation_bytes
               - maximum_allocation_overhead_bytes);
        seastar::chunked_vector<recovery_decision_record> decided;
        std::vector<local_decision_sequence> unmatched;
        try {
            descriptors.reserve(catalog.size());
            decided.reserve(bound);
            unmatched.reserve(bound);
            report.entries = fragment_table<engine_entry_outcome>::make(
              static_cast<std::uint32_t>(catalog.size()));
        } catch (const std::bad_alloc&) {
            co_return output{
              runtime::failure(detail::path_error(errc::resource_exhausted))};
        }
        for (const auto& listed : catalog)
            descriptors.push_back(listed.descriptor);
        const auto discovered = co_await discover_recovery_decisions(
          files_,
          ownership_,
          control_spec_,
          shard_,
          fields,
          table_view<local_segment_descriptor>{descriptors},
          maintenance_,
          config_.decisions,
          work,
          [&decided](const recovery_decision_record& value) {
              // Discovery delivers no more than the limit it was given,
              // which the table was charged for: each fragment past the
              // first is allocated as it fills.
              try {
                  decided.push_back(value);
              } catch (const std::bad_alloc&) {
                  return seastar::make_ready_future<runtime::result<bool>>(
                    runtime::failure(
                      detail::path_error(errc::resource_exhausted)));
              }
              return seastar::make_ready_future<runtime::result<bool>>(true);
          },
          [&unmatched](local_decision_sequence sequence) noexcept {
              // Beyond the room reserved, one is left for the next start.
              if (unmatched.size() != unmatched.capacity())
                  unmatched.push_back(sequence);
          });
        if (!discovered) co_return output{runtime::failure(discovered.error())};
        auto found = co_await open_inventory(
          catalog, table_view<recovery_decision_record>{decided}, work);
        if (!found) co_return output{runtime::failure(found.error())};
        // The durable checkpoint, under the budget its owner continues it
        // with: each segment resumes at the higher of its own pin and the
        // checkpoint's.
        auto durable = co_await load_checkpoint(
          files_,
          ownership_,
          control_spec_,
          shard_,
          fields,
          metadata_,
          config_.metadata,
          work);
        if (!durable) co_return output{runtime::failure(durable.error())};
        // Each pending seal decision on a device the start reads is carried
        // out now, from the durable cutoff, which the process that decided
        // it kept where its plan was classified from; then the segments are
        // found again. One whose layout could not be proved stays sealing.
        {
            std::size_t pending = 0;
            for (const auto& entry : found->entries)
                if (entry.state == recovery_entry_state::sealing) ++pending;
            if (pending != 0) {
                try {
                    executed.reserve(executed.size() + pending);
                } catch (const std::bad_alloc&) {
                    co_return output{runtime::failure(
                      detail::path_error(errc::resource_exhausted))};
                }
                const auto from = *durable ? std::optional{(*durable)->end}
                                           : std::nullopt;
                for (std::size_t i = 0; i != found->entries.size(); ++i) {
                    const auto& entry = found->entries[i];
                    if (entry.state != recovery_entry_state::sealing) continue;
                    // Each decision is a step of the start's work: a stop
                    // ends the start before the next.
                    if (
                      auto ready = co_await detail::path_checkpoint(work);
                      !ready)
                        co_return output{runtime::failure(ready.error())};
                    // One on a device set aside for an earlier one's
                    // failure waits for a later start, as one on a device
                    // the start could not read does.
                    if (is_aside(entry.device)) continue;
                    bool sealing = false;
                    auto carried = co_await execute_pending(
                      entry, catalog[i], fields, from, work, sealing);
                    if (!carried) {
                        // A data device that cannot take the seal is set
                        // aside, and its decision kept for a later start:
                        // the segments are found again below without it,
                        // unavailable, as a device's the start could not
                        // read are. A failure before the seal ran is the
                        // control record's, and fails the start.
                        if (
                          sealing
                          && sets_aside(
                            entry.device, carried.error(), *found, catalog)) {
                            if (
                              auto set = set_device_aside(
                                entry.device, carried.error());
                              !set)
                                co_return output{runtime::failure(set.error())};
                            continue;
                        }
                        co_return output{runtime::failure(carried.error())};
                    }
                    if (carried->unresolved == recovered_seal_gap::none)
                        executed.push_back(static_cast<std::uint32_t>(i));
                }
                std::sort(executed.begin(), executed.end());
                auto refound = co_await open_inventory(
                  catalog, table_view<recovery_decision_record>{decided}, work);
                if (!refound)
                    co_return output{runtime::failure(refound.error())};
                found = std::move(refound);
            }
        }
        report.executed = static_cast<std::uint32_t>(executed.size());
        restarted read{{}, std::move(*found), {}, {}, {}, {}};
        for (std::size_t i = 0; i != read.inventory.entries.size(); ++i) {
            const auto& entry = read.inventory.entries[i];
            if (entry.state == recovery_entry_state::sealing) ++report.sealing;
            if (entry.state == recovery_entry_state::unavailable)
                ++report.unavailable;
            if (entry.refused) ++report.refused;
            engine_entry_outcome row;
            row.state = entry.state;
            row.refused = entry.refused;
            row.device = entry.device;
            row.pending = entry.pending_seal;
            row.unavailable = entry.state == recovery_entry_state::unavailable;
            row.sealed = entry.state == recovery_entry_state::target
                         && entry.publication.state
                              == local_object_state::sealed;
            row.executed = std::binary_search(
              executed.begin(), executed.end(), static_cast<std::uint32_t>(i));
            report.entries.push(row);
        }
        std::optional<local_wal_cursor> cutoff;
        if (*durable) {
            const auto raised = resume_from_checkpoint(
              (*durable)->entries,
              read.inventory,
              table_view<recovery_decision_record>{decided});
            if (!raised) co_return output{runtime::failure(raised.error())};
            cutoff = (*durable)->end;
            read.durable = std::move(*durable);
        }
        auto planner = recovery_planner::make(
          read.inventory.targets, maintenance_);
        if (!planner) co_return output{runtime::failure(planner.error())};
        // What the merge's tail walks can fill, written before publication;
        // the merge writes again the runs before each recovered boundary
        // that the WAL holds as it verifies them.
        recovery_tails tails;
        const auto merged = co_await reconcile_local_recovery(
          files_,
          ownership_,
          healthy(),
          control_spec_,
          shard_,
          fields,
          cutoff,
          table_view<recovery_target>{read.inventory.targets},
          maintenance_,
          config_.merge,
          work,
          restart_view{
            &*planner,
            &read.pins,
            &read.held,
            &maintenance_,
            &*owner,
            &read.inventory},
          recovery_writes::rewrite,
          std::nullopt,
          &tails);
        if (!merged) {
            // A walk whose own read of its segment's file failed the device
            // it is on sets the device aside, and the store is read again
            // without it, as after a failed write below.
            if (tails.walk_failure) {
                const auto& placed
                  = read.inventory.targets[*tails.walk_failure];
                if (
                  placed.placement
                  && sets_aside(
                    placed.placement->device,
                    merged.error(),
                    read.inventory,
                    catalog)) {
                    if (
                      auto set = set_device_aside(
                        placed.placement->device, merged.error());
                      !set)
                        co_return output{runtime::failure(set.error())};
                    again = true;
                    co_return output{std::optional<restarted>{}};
                }
            }
            co_return output{runtime::failure(merged.error())};
        }
        if (auto finished = planner->finish(*merged); !finished)
            co_return output{runtime::failure(finished.error())};
        report.unresolved = planner->wal().unresolved;
        report.wal_files = planner->wal().chain_files;
        for (const auto& segment : planner->segments()) {
            report.materialized += segment.materialized;
            report.repaired += segment.repaired;
            report.rewritten += segment.rewritten;
            report.candidates += segment.candidates;
            report.discarded += segment.discarded;
            if (segment.uncertified_tail) ++report.uncertified_tails;
        }
        // Each merged segment's row: what its plan does, the first one
        // stopped, in catalog order, and an unsealed one's R; and whether
        // PREPAREs above R hold it. Each row is a step of the start's work:
        // its pins are looked through for each.
        {
            const auto plans = planner->segments();
            std::size_t target = 0;
            for (std::uint32_t i = 0; i != report.entries.size(); ++i) {
                if (auto ready = co_await detail::path_checkpoint(work); !ready)
                    co_return output{runtime::failure(ready.error())};
                const auto& entry = read.inventory.entries[i];
                if (entry.state != recovery_entry_state::target) continue;
                const auto& plan = plans[target];
                const auto& placed = read.inventory.targets[target];
                ++target;
                auto& row = report.entries[i];
                row.verdict = plan.action;
                row.reason = plan.reason;
                if (
                  plan.action == recovery_plan_action::stop
                  && !report.stopped_segment) {
                    report.stopped = plan.reason;
                    report.stopped_segment = plan.segment;
                }
                if (row.sealed) continue;
                row.stop = plan.stop;
                row.recovered_file_end
                  = plan.boundary
                      ? runtime::file_position{plan.boundary->position().value()
                                               + plan.boundary->bytes().value()}
                      : placed.placement->data_start;
                row.recovered_end = plan.recovered_end;
                row.times = plan.recovered_times;
                row.pinned = std::any_of(
                  read.pins.begin(),
                  read.pins.end(),
                  [&plan](const local_pinned_obligation& pin) {
                      return pin.segment == plan.segment && pin.pinned != 0;
                  });
            }
            if (
              !report.stopped_segment
              && planner->wal().action == recovery_plan_action::stop)
                report.stopped = planner->wal().reason;
        }
        for (const auto& entry : read.inventory.entries)
            if (entry.state == recovery_entry_state::prepared) {
                ++report.prepared;
                if (entry.conflict) ++report.conflicts;
            }
        // A stopped scope, a seal decision to carry out first, or a segment
        // listed as never activated that something says was written:
        // nothing is changed.
        if (!planner->ready() || report.sealing != 0 || report.conflicts != 0)
            co_return output{std::optional<restarted>{}};
        // Every segment found sealed that its owner does not hold sealed at
        // that generation is reported with what its device holds of it.
        if (
          auto noted = note_found_sealed(catalog, read.inventory, report);
          !noted)
            co_return output{runtime::failure(noted.error())};
        // The plan lets the start change the store. First what no later
        // start reads: every decision it found that what is durable decided
        // (see recovery_decision_retired()), and every one naming no
        // catalog segment. Each file is unlinked with no directory sync, so
        // the start can stop or crash between any two: one a crash brings
        // back, one that could not be unlinked, and one there was no room
        // to keep the sequence of are found again, and retired, by the next
        // start, from the same durable state. One of a catalog segment that
        // could not be unlinked is held again by the log this start makes,
        // as the log holds one whose own unlink failed: the next start's
        // discovery counts every record of a catalog segment against the
        // bound on decisions, so the log's bound must count it too.
        {
            table_view<local_checkpoint_entry> carried;
            if (read.durable)
                carried = table_view<local_checkpoint_entry>{
                  read.durable->entries};
            // Each record is a step of the start's work, kept or not, as
            // each one its discovery listed was.
            // What is kept stays in `decided`, in its order, for the log
            // this start makes to hold again. An unlink here keeps its
            // failure in no latch: none is made before the append owner.
            std::size_t kept = 0;
            for (std::size_t i = 0; i != decided.size(); ++i) {
                if (auto ready = co_await detail::path_checkpoint(work); !ready)
                    co_return output{runtime::failure(ready.error())};
                const auto& value = decided[i];
                if (!recovery_decision_retired(
                      value,
                      table_view<recovery_entry>{read.inventory.entries},
                      carried)) {
                    if (kept != i) decided[kept] = decided[i];
                    ++kept;
                    continue;
                }
                const bool gone = bool(co_await detail::unlink_sequence_file(
                  files_,
                  control_spec_.root,
                  shard_,
                  local_sequence_file::decision,
                  value.pin.sequence.value()));
                ++(gone ? report.retired : report.unretired);
                if (!gone) {
                    if (kept != i) decided[kept] = decided[i];
                    ++kept;
                }
            }
            if (kept != decided.size())
                decided.pop_back_n(decided.size() - kept);
            for (const auto sequence : unmatched) {
                if (auto ready = co_await detail::path_checkpoint(work); !ready)
                    co_return output{runtime::failure(ready.error())};
                const bool gone = bool(co_await detail::unlink_sequence_file(
                  files_,
                  control_spec_.root,
                  shard_,
                  local_sequence_file::decision,
                  sequence.value()));
                ++(gone ? report.retired : report.unretired);
            }
            report.unretired += discovered->unmatched
                                - static_cast<std::uint32_t>(unmatched.size());
        }

        auto writer = wal_type::make(
          *control_,
          *ids_,
          appends_,
          config_.wal,
          wal_start_intent::recovered_head);
        if (!writer) co_return output{runtime::failure(writer.error())};
        writer_ = std::move(*writer);
        // What a checkpoint reclaimed and a crash brought back, before any
        // owner exists that could replace the head they are below; the
        // spares the WAL keeps, and bodies no rotation took: taken in before
        // the recovered head is closed with a successor, which is made of a
        // spare.
        {
            auto below = co_await remove_wal_below(
              files_,
              ownership_,
              control_spec_,
              shard_,
              *control_,
              work,
              &writer_->spares(),
              config_.wal.capacity_bytes);
            if (!below) co_return output{runtime::failure(below.error())};
        }
        // What a recovered segment's writer is made with names an object of
        // its own, as a created segment's does.
        auto recovering = config_.writer;
        {
            const auto reserved = co_await ids_->allocate_object(work);
            if (!reserved) co_return output{runtime::failure(reserved.error())};
            recovering.retry_object = *reserved;
        }
        // Each recovered segment's fresh flush and recovering publication,
        // and the head's successor.
        auto published = co_await establish_recovered_state<Clock>(
          files_,
          ownership_,
          healthy(),
          shard_,
          *planner,
          read.inventory,
          tails,
          control_spec_,
          std::span<const recovery_visibility>{},
          maintenance_,
          recovering,
          config_.publications,
          *writer_,
          config_.policy,
          work_abort_);
        if (!published) co_return output{runtime::failure(published.error())};
        if (!published->complete) {
            // Segments whose fresh flush or recovering publication failed,
            // each left as it was published before. When each failed for a
            // data device the start may set aside, those devices are set
            // aside and the store is read again without them: their
            // segments unavailable, their PREPAREs unresolved claims that
            // hold the WAL, as a lost device's are. A read of the WAL that
            // failed writing a segment's run back from it is the WAL's, and
            // fails the start as any read of the WAL at a start does; so
            // does any other failure, with what it failed with.
            std::vector<set_aside_device> failing;
            std::array<device_store_id, maximum_local_devices> leaving{};
            std::optional<runtime::operation_error> first;
            bool aside = true;
            try {
                for (const auto& outcome : published->segments) {
                    if (outcome.published || !outcome.failure) continue;
                    if (outcome.wal_failed) {
                        first = *outcome.failure;
                        aside = false;
                        break;
                    }
                    if (!first) first = *outcome.failure;
                    const auto& entries = read.inventory.entries;
                    const auto on = std::find_if(
                      entries.begin(),
                      entries.end(),
                      [&outcome](const recovery_entry& entry) {
                          return entry.state == recovery_entry_state::target
                                 && entry.history.segment == outcome.segment;
                      });
                    if (
                      on == entries.end()
                      || !sets_aside(
                        on->device,
                        *outcome.failure,
                        read.inventory,
                        catalog,
                        std::span<const device_store_id>{
                          leaving.data(), failing.size()})) {
                        aside = false;
                        break;
                    }
                    if (
                      std::none_of(
                        failing.begin(),
                        failing.end(),
                        [&on](const set_aside_device& at) {
                            return at.device == on->device;
                        })) {
                        leaving[failing.size()] = on->device;
                        failing.push_back({on->device, *outcome.failure});
                    }
                }
            } catch (const std::bad_alloc&) {
                aside = false;
            }
            // A publication that did not complete names the segment that
            // failed it: one with none is no fact of a device.
            if (!first)
                co_return output{runtime::failure(
                  detail::path_error(errc::invariant_violation))};
            if (!aside) co_return output{runtime::failure(*first)};
            for (const auto& device : failing)
                if (
                  auto set = set_device_aside(device.device, device.why); !set)
                    co_return output{runtime::failure(set.error())};
            again = true;
            co_return output{std::optional<restarted>{}};
        }
        read.published.emplace(std::move(*published));
        // What each unsealed target is now: recovering, pinned at R.
        {
            const auto plans = planner->segments();
            for (std::size_t k = 0; k != read.inventory.targets.size(); ++k) {
                auto& target = read.inventory.targets[k];
                if (target.state == local_object_state::sealed) continue;
                target.state = local_object_state::recovering;
                target.pin = plans[k].boundary;
            }
        }
        read.decided = std::move(decided);
        co_return output{std::optional<restarted>{std::move(read)}};
    }

    // After the table exists: the removals a restart found go on, a
    // removal that finished is counted, and every unsealed segment is taken
    // in as recovered, at once or as a place frees, so that its owner of
    // segments seals it or removes it as what it is; never removed for want
    // of a place. One on a device the start did not find is taken in too,
    // held and answering unavailable. Each row is a step of `work`; a step
    // that fails is the start's failure, and the rows after it are not
    // looked at.
    seastar::future<> resume(
      const recovery_inventory& inventory,
      std::span<const recovery_catalog_entry> catalog,
      engine_start& report,
      codec::cooperative_work& work) {
        std::size_t target = 0;
        for (std::uint32_t i = 0; i != inventory.entries.size(); ++i) {
            if (auto ready = co_await detail::path_checkpoint(work); !ready) {
                if (!report.failure.failed())
                    report.failure.observe(ready.error());
                co_return;
            }
            const auto& entry = inventory.entries[i];
            const auto& segment = entry.history.segment;
            auto& row = report.entries[i];
            switch (entry.state) {
            case recovery_entry_state::gone: {
                // On no device. What the checkpoint and the WAL still hold
                // of it is released, and it is gone once neither names it.
                const auto removed = co_await table_->remove(*entry.expiring);
                ++(removed.gone ? report.gone : report.owed);
                row.owed = !removed.gone;
                break;
            }
            case recovery_entry_state::deleting: {
                // Under its deleting name, and listed as retained: held as
                // it is. Removed, the same catalog would list a retained
                // segment no device holds, which the next start reads as
                // lost.
                if (entry.marked && !entry.expiring) {
                    ++report.marked_retained;
                    break;
                }
                ++report.resumed;
                const auto removed = co_await table_->resume_removal(
                  segment, entry.device, entry.expiring);
                if (!removed.gone) ++report.owed;
                row.owed = !removed.gone;
                break;
            }
            case recovery_entry_state::target: {
                const auto& found = inventory.targets[target++];
                if (!takes_in(entry, catalog[i])) break;
                adopted(
                  row,
                  segment_recovery{
                    found,
                    entry.device,
                    row.recovered_end,
                    row.times,
                    config_.writer,
                    false},
                  report);
                break;
            }
            case recovery_entry_state::unavailable: {
                // Unsealed as its owner holds it: held here, answering
                // unavailable, among what a restart takes in.
                const auto& listed = catalog[i];
                if (!takes_in(entry, listed)) break;
                adopted(
                  row,
                  segment_recovery{
                    recovery_target{
                      listed.descriptor,
                      listed.header,
                      *listed.logical_origin,
                      local_object_state::active,
                      entry.generation,
                      std::nullopt,
                      std::nullopt},
                    entry.device,
                    *listed.logical_origin,
                    std::nullopt,
                    config_.writer,
                    true},
                  report);
                break;
            }
            case recovery_entry_state::sealing:
                break;
            case recovery_entry_state::prepared:
                // Taken in as it was left: its origin is given when it is
                // activated.
                if (!table_->adopt_prepared(
                      catalog[i].descriptor, entry.device, config_.writer))
                    ++report.unplaced;
                break;
            }
        }
    }
    // Whether resume() takes the segment `listed` names in as recovering,
    // from what the start found of it.
    [[nodiscard]] static bool takes_in(
      const recovery_entry& entry, const recovery_catalog_entry& listed) {
        switch (entry.state) {
        case recovery_entry_state::target:
            return entry.publication.state != local_object_state::sealed;
        case recovery_entry_state::unavailable:
            return !listed.sealed && listed.logical_origin && !listed.expiring;
        default:
            return false;
        }
    }
    // One unsealed segment taken in, or kept to be taken in as a place
    // frees.
    void adopted(
      engine_entry_outcome& row,
      const segment_recovery& recovery,
      engine_start& report) {
        const auto taken = table_->adopt_recovered(recovery, report.head_start);
        if (!taken) {
            if (!report.failure.failed()) report.failure.observe(taken.error());
            return;
        }
        row.recovered = *taken;
        row.adoptable = !*taken;
        ++(*taken ? report.recovered : report.adoptable);
    }

    friend class local_engine_test_access;
    // A checkpoint became durable: the table lets go of the marks it
    // passes, and whoever keeps what a start names is told. In the
    // checkpoint owner's run; nothing here allocates.
    void checkpointed(const checkpoint_mark& told) noexcept {
        if (table_) table_->checkpointed(told);
        if (checkpoints_) checkpoints_(told);
    }

    // The first failure of the WAL, of the control record or of the append
    // owner's own work ends what the shard can make durable: it is kept. A
    // segment writer's failure fails its segment and, by its cause, its
    // device. Damage found in committed data changes nothing here. Each is
    // then told to whoever composes the process, which decides what the
    // process does.
    //
    // The device that holds the control record and the WAL is one failure
    // domain with the data it holds: a segment's failure that fails that
    // device (fails_device()) fails what the shard makes durable there,
    // as the WAL's would. A flush that failed there may have lost what the
    // device held of the WAL and the control record too. On a stack that
    // keeps the flush contract a later flush that succeeds proves what
    // completed before it; but a stack that reports a failed write-back
    // only once proves nothing by it, and a device that failed an I/O is
    // trusted for no later proof. A segment writer that met such a failure
    // of its data file kept it in the device's latch (device_latch), so the
    // WAL there gives no receipt after it; the failure kept here is told to
    // whoever composes the process.
    void failed_storage(const local_storage_failure& failure) noexcept {
        switch (failure.path) {
        case local_storage_path::wal:
        case local_storage_path::control:
        case local_storage_path::internal:
            if (!failed_.failed()) failed_ = failure.failure;
            break;
        case local_storage_path::segment:
            // The segment's own failure first: its device's then fails the
            // segments beside it, and finds this one failed with what it
            // said.
            // One of no family an operation expects ends what the shard
            // can do, as the append owner's own would.
            if (table_ && failure.segment)
                if (
                  table_->fail(*failure.segment, failure.failure)
                    == segment_failure_kind::internal
                  && !failed_.failed())
                    failed_ = failure.failure;
            if (
              const auto& why = failure.failure.error();
              why && failure.device) {
                if (
                  *failure.device == control_spec_.owner.device()
                  && fails_device(*why) && !failed_.failed())
                    failed_ = failure.failure;
                if (placement_) placement_->failed(*failure.device, *why);
            }
            break;
        case local_storage_path::damage:
            break;
        }
        if (failures_) failures_(failure);
    }

    // Closes whatever is open, in the order a stop takes: no step is
    // skipped for the failure of one before it, and the first is returned,
    // as it was.
    seastar::future<runtime::first_failure> closed() {
        runtime::first_failure kept;
        work_abort_.request_abort();
        if (table_) co_await joined(kept, table_->close());
        if (checkpoint_) {
            // An ordinary checkpoint at the WAL's durable end: the next
            // start scans what follows it, which is nothing. It is written
            // though the cutoff stands still when a segment was sealed
            // since the one before it, so that the durable table names no
            // sealed segment and the next catalog need not list one. One
            // that cannot be taken costs the next start a longer scan, and
            // a catalog that still lists them; it is no failure of the
            // stop.
            if (table_ && !failed_.failed()) {
                try {
                    static_cast<void>(co_await checkpoint_->let_go());
                } catch (...) {
                }
            }
            co_await joined(kept, checkpoint_->close());
        }
        if (append_) co_await joined(kept, append_->close());
        if (table_) {
            // An owner the append owner would not let go of while it ran
            // is let go now that it has drained and closed.
            runtime::first_failure again;
            co_await joined(again, table_->close());
            if (table_->size() != 0) {
                if (again.exception()) kept.observe(again.exception());
                if (again.error()) kept.observe(*again.error());
            }
        }
        table_.reset();
        checkpoint_.reset();
        placement_.reset();
        append_.reset();
        // What the start set aside, and its charge, go with the owners that
        // read it.
        set_aside_ = {};
        aside_held_.reset();
        if (commit_) co_await joined(kept, commit_->close());
        commit_.reset();
        if (writer_) co_await joined(kept, writer_->close());
        writer_.reset();
        if (decisions_) co_await joined(kept, decisions_->close());
        decisions_.reset();
        if (ids_) co_await joined(kept, ids_->close());
        ids_.reset();
        if (control_) co_await joined(kept, control_->close());
        control_.reset();
        if (cache_) {
            try {
                co_await cache_->stop();
            } catch (...) {
                kept.observe(std::current_exception());
            }
        }
        cache_.reset();
        co_return kept;
    }
    // One step of a stop: what it fails with is kept, and the next step
    // runs all the same.
    static seastar::future<> joined(
      runtime::first_failure& kept,
      seastar::future<runtime::result<void>> closing) {
        try {
            kept.observe(co_await std::move(closing));
        } catch (...) {
            kept.observe(std::current_exception());
        }
    }

    Backend& files_;
    Owner& ownership_;
    std::span<const local_device_spec> devices_;
    const local_device_spec& control_spec_;
    std::uint32_t shard_;
    workload_budget& appends_;
    workload_budget& readers_;
    workload_budget& metadata_;
    workload_budget& maintenance_;
    local_engine_config config_;
    engine_state state_{engine_state::constructed};
    // The early notice of a stop, and what ends the start's own reads.
    seastar::abort_source abort_, work_abort_;
    runtime::first_failure failed_;
    // start() runs; and the stops asked meanwhile, each told once it has
    // returned.
    bool starting_{false};
    boost::intrusive::
      list<runtime::waiter<void>, boost::intrusive::constant_time_size<false>>
        started_;
    local_failure_sink failures_;
    checkpoint_sink checkpoints_;
    // Handed to the table once it is made.
    segment_expectation_sink expectations_;
    sealed_places_sink places_;
    sparse_index_residency residency_;
    sparse_index_rebuild_limit rebuilds_;
    std::unique_ptr<control_type> control_;
    std::unique_ptr<allocator_type> ids_;
    std::unique_ptr<wal_type> writer_;
    std::unique_ptr<wal_group_commit> commit_;
    std::unique_ptr<append_type> append_;
    std::unique_ptr<checkpoint_type> checkpoint_;
    std::unique_ptr<page_cache> cache_;
    std::unique_ptr<device_table> placement_;
    std::unique_ptr<recovery_decision_log<Backend, Owner>> decisions_;
    std::unique_ptr<table_type> table_;
    std::optional<seastar::shared_promise<runtime::result<void>>> stopping_;
    // The devices a restart reads, and the data devices it set aside, each
    // with what failed it there (one not there is not found, gone);
    // and the segments on them, for whoever is told of the WAL's retention
    // pressure.
    struct set_aside_device final {
        device_store_id device;
        runtime::operation_error why{runtime::make_file_error(
          errc::not_found, runtime::file_failure_detail::device_gone)};
    };
    std::vector<local_device_spec> healthy_;
    std::vector<set_aside_device> aside_;
    std::optional<workload_reservation> aside_held_;
    fragment_table<engine_set_aside> set_aside_;
};

} // namespace kwaque::storage
