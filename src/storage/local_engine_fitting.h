#pragma once

#include "src/base/error.h"
#include "src/base/units.h"
#include "src/bytes/fragmented_buffer.h"
#include "src/codec/limits.h"
#include "src/model/position.h"
#include "src/runtime/error.h"
#include "src/runtime/file.h"
#include "src/runtime/file_position.h"
#include "src/runtime/time.h"
#include "src/storage/checkpoint.h"
#include "src/storage/completion_resources.h"
#include "src/storage/device_placement.h"
#include "src/storage/footer_format.h"
#include "src/storage/format_context.h"
#include "src/storage/fragment_table.h"
#include "src/storage/local_append.h"
#include "src/storage/local_control.h"
#include "src/storage/local_discovery.h"
#include "src/storage/local_id_allocator.h"
#include "src/storage/local_metadata.h"
#include "src/storage/local_metadata_file.h"
#include "src/storage/local_metadata_layout.h"
#include "src/storage/local_paths.h"
#include "src/storage/local_root.h"
#include "src/storage/local_store_config.h"
#include "src/storage/local_store_inspection.h"
#include "src/storage/local_types.h"
#include "src/storage/page_cache.h"
#include "src/storage/page_ref.h"
#include "src/storage/recovery_decision.h"
#include "src/storage/recovery_inventory.h"
#include "src/storage/recovery_merge.h"
#include "src/storage/recovery_plan.h"
#include "src/storage/recovery_publication.h"
#include "src/storage/recovery_seal.h"
#include "src/storage/recovery_tail.h"
#include "src/storage/retained_wal.h"
#include "src/storage/retention.h"
#include "src/storage/sealed_expectation.h"
#include "src/storage/segment_format.h"
#include "src/storage/segment_lifecycle.h"
#include "src/storage/segment_scan.h"
#include "src/storage/segment_seal.h"
#include "src/storage/segment_writer.h"
#include "src/storage/segment_writer_state.h"
#include "src/storage/sparse_index.h"
#include "src/storage/wal_format.h"
#include "src/storage/wal_group_commit.h"
#include "src/storage/wal_reclaimer.h"
#include "src/storage/wal_writer.h"
#include "src/storage/workload_budget.h"
#include "src/storage/zero_fill.h"

#include <seastar/core/deleter.hh>

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <expected>
#include <initializer_list>
#include <optional>
#include <utility>
#include <variant>

namespace kwaque::storage {

// The most pins a start may derive is what the most streams and the most
// load slots give.
static_assert(
  maximum_reader_pins
  == 2 * (std::uint64_t{maximum_consume_streams} + maximum_cache_load_slots)
       + 8);

// The bytes of a shard's control reserve (see
// wal_writer_config::control_reserve_bytes): what one WAL rotation, one
// checkpoint and one seal decision publish on the device that holds the
// control record, each file counted at the most it can be. At the engine's
// defaults, 1.25 MiB a shard.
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

// The largest batch the default topic policy admits.
inline constexpr byte_count default_shard_batch_bytes{1'052'672};

struct local_engine_config final {
    // The WAL's geometry is its store's: its alignment has no default here.
    // A changed file size is taken at a start.
    wal_writer_config wal;
    // A group's WAL portions are written once the writer is free, with no
    // deliberate wait, so cohorts grow with load.
    wal_group_commit_config commit{
      .maximum_wait = runtime::monotonic_duration{0}};
    local_append_config append{};
    checkpoint_limits checkpoint{};
    segment_table_config table{};
    page_cache_config cache{};
    device_placement_config placement{};
    segment_writer_config writer{};
    local_store_io_limits metadata{};
    recovery_decision_limits decisions{};
    recovery_merge_limits merge{};
    recovered_publication_limits publications{};
    // Index roots the shard keeps open: by default two for each sealed
    // segment it keeps open, so that no index lookup is refused for a place.
    std::optional<std::uint32_t> resident_index_roots;
    std::uint32_t index_rebuilds{default_sparse_index_rebuilds};
    // The most consume streams the shard serves at once, which size the pins
    // of every root and generation it opens; absent, as many as may be. The
    // fitting lowers them to what the readers' budget holds the pins of
    // (served_streams()).
    std::optional<std::uint32_t> consume_streams;
    // Identities taken from the control record at a time.
    std::uint32_t id_block{256};
    // Handle credits of the appends' budget that are not a segment's: the
    // WAL writer's and a header publication's.
    std::uint32_t reserved_append_handles{8};
    codec::limits policy{codec::limits::defaults()};
    // Catalog segments a restart finds at once.
    std::uint32_t inventory_jobs{maximum_recovery_jobs};
    // The largest batch the shard admits, which its topic policy refuses past
    // before an append: what a restart's walks, scans and copies of a PREPARE
    // are sized for (largest_store_object()). A store holding objects of
    // larger batches, written before the bound was lowered, holds more of
    // the start's lease than lease_charge() counts.
    byte_count maximum_batch_bytes{default_shard_batch_bytes};
};

// The largest object a store holds when its batches are at most `batch`
// bytes under `policy`: a PREPARE (its envelope's header, its fixed part,
// the batch in its own envelope, and its padding to the WAL's alignment) or
// a segment's block (the same with its own fixed part, padded to the
// segment's alignment), and never above the codec's own ceiling.
[[nodiscard]] inline byte_count largest_store_object(
  byte_count batch,
  const codec::limits& policy,
  storage_alignment wal_alignment) noexcept {
    const auto config = policy.config();
    const auto fixed = std::max(
      wal_prepare_fixed_bytes.value(), segment_block_fixed_bytes.value());
    const auto padding = std::max(
      wal_alignment.bytes().value(), maximum_segment_alignment_bytes.value());
    const auto object = batch.value() + 2 * config.max_header_bytes.value()
                        + fixed + padding;
    const auto ceiling = std::min(
      config.max_retained_bytes.value(),
      config.max_header_bytes.value() + config.max_encoded_body_bytes.value());
    return byte_count{std::min(object, ceiling)};
}

// The budget a fitting of the engine's configuration found short, what it
// could not give, and in which unit.
enum class engine_budget : std::uint8_t {
    appends,
    readers,
    metadata,
    maintenance,
    lease,
    // The bytes a start's lease shares with the appends' and the readers'
    // owners (start_share).
    shared
};
enum class engine_need : std::uint8_t {
    // One writable segment beside the owners the shard runs.
    writable_segment,
    // One seal of a failed segment beside them.
    seal,
    // A start over a catalog larger than every place the table lists.
    start,
    // One sealed segment open and one read of it beside the page cache.
    read,
    // The shard's metadata journal beside what the engine holds of the
    // metadata.
    journal,
    // What a store's metadata holds in memory beside both.
    state
};
enum class engine_unit : std::uint8_t { bytes, tasks, handles };
// No configuration the fitting derives fits: the least of them `needed` this
// much of `budget`, which holds `held`.
struct engine_shortfall final {
    engine_budget budget{engine_budget::appends};
    engine_need need{engine_need::writable_segment};
    engine_unit unit{engine_unit::bytes};
    std::uint64_t needed{0}, held{0};
};
// Why a configuration does not fit its budgets: a shortfall, or what the
// configuration itself was refused for.
using engine_fit_refusal
  = std::variant<engine_shortfall, runtime::operation_error>;
template<typename T>
using engine_fitted = std::expected<T, engine_fit_refusal>;
// What a start is fitted to when its lease is cut from the class the appends
// and the readers are cut from: the bytes that class has for the lease and
// for what the owners hold of those two budgets, and the lease's own tasks
// and handles. Nothing appends, reads or replicates before the shard is
// ready, so a start at W writable segments may hold these bytes less what
// the owners hold at W, and the lease is cut as these bytes less what they
// hold at the fitted W (fitted_charge()).
struct start_share final {
    byte_count bytes;
    std::uint32_t tasks{0}, handles{0};
};
// The operation error a refusal is reported as where no shortfall can be
// told: resource_exhausted, naming the budget's limit and the need.
[[nodiscard]] inline runtime::operation_error
fit_refusal_error(const engine_fit_refusal& refusal) {
    if (const auto* error = std::get_if<runtime::operation_error>(&refusal))
        return *error;
    const auto& shortfall = std::get<engine_shortfall>(refusal);
    auto error = detail::bound_error(shortfall.held);
    static_cast<void>(error.add_context(
      runtime::operation_context_key::expected, shortfall.needed));
    return error;
}

// What a start found of one segment of its catalog, in catalog order. It and
// the two records after it are the start's report, which the fitting prices
// (report_charge()).
struct engine_entry_outcome final {
    // How the inventory found it. For a segment it merged: what its plan
    // did, and why one it stopped stopped.
    recovery_entry_state state{recovery_entry_state::target};
    recovery_plan_action verdict{recovery_plan_action::retain};
    recovery_plan_reason reason{recovery_plan_reason::none};
    // For an unsealed one it merged: why its walk's content ends after R.
    // `torn`, `corrupt`, `malformed` or `foreign`: a write began after R and
    // did not verify, so R is no upper bound on what was certified here.
    segment_scan_stop stop{segment_scan_stop::end};
    // Left sealing: why its pending seal could not be proved.
    recovered_seal_gap gap{recovered_seal_gap::none};
    std::optional<authorization_verdict> refused;
    // Found sealed on its device; for a sealed one, covered before the
    // start's first cut, so a checkpoint of this process can pass its mark.
    bool sealed{false}, covered{false};
    // Unsealed: taken in and told as recovered, or kept to be taken in as a
    // place frees. It holds PREPAREs above its recovered boundary.
    bool recovered{false}, adoptable{false}, pinned{false};
    // On a device the start set aside: nothing of it was read.
    bool unavailable{false};
    // Its removal went on and is not finished; its pending seal decision
    // was carried out by this start.
    bool owed{false}, executed{false};
    device_store_id device;
    // An unsealed one's recovered boundary R: where its footer ends in the
    // file, what it covers of the range and its times.
    runtime::file_position recovered_file_end;
    model::range_logical_end recovered_end;
    std::optional<boundary_times> times;
    std::optional<recovery_decision_pin> pending;
};
static_assert(sizeof(engine_entry_outcome) < 128);
// A segment found sealed on its device that its owner's catalog does not
// hold sealed at that generation: what it is opened against from now on.
struct engine_found_sealed final {
    std::uint32_t entry{0};
    restart_mark mark;
    boundary_times times;
    encoded_sealed_expectation expected;
};

// A segment on a data device a start set aside, and that device.
struct engine_aside_segment final {
    segment_context segment;
    device_store_id device;
};

// The engine's configuration fitted to its budgets, and what an engine made
// with it holds of each: arithmetic over a configuration and the budgets'
// limits, which opens nothing, waits for nothing and reserves nothing.
template<
  runtime::file_system_backend Backend,
  local_directory_owner Owner,
  runtime::monotonic_clock Clock>
struct local_engine_fitting final {
    using control_type = local_control_owner<Backend, Owner>;
    using allocator_type = local_id_allocator<Backend, Owner>;
    using wal_type = wal_writer<Backend, Owner>;
    using append_type = local_append<Backend, Owner, Clock>;
    using checkpoint_type = local_checkpoint<Backend, Owner, Clock>;
    using table_type = segment_table<Backend, Owner, Clock>;

    // The consume streams' pins take at most one part in this many of the
    // readers' bytes, and of their tasks.
    static constexpr std::uint64_t stream_share = 8;
    // The consume streams a shard serves: those asked for, or the most a shard
    // may, and no more than `readers` holds the pins of within their share. One
    // at least. More than a shard may is refused with invalid_argument.
    [[nodiscard]] static runtime::result<std::uint32_t> served_streams(
      const workload_budget& readers, const local_engine_config& config) {
        const auto asked = config.consume_streams.value_or(
          maximum_consume_streams);
        if (asked == 0 || asked > maximum_consume_streams)
            return runtime::failure(detail::path_error(errc::invalid_argument));
        const auto pin = reservation_cost(readers, local_pin_bytes);
        if (!pin) return runtime::failure(pin.error());
        constexpr auto each = std::uint64_t{table_type::stream_pins}
                              * stream_share;
        const auto held = readers.limits();
        return static_cast<std::uint32_t>(std::clamp<std::uint64_t>(
          std::min(
            held.bytes.value() / (each * pin->value()), held.tasks / each),
          1,
          asked));
    }
    // The pins a root or a generation of a shard that serves `streams` consume
    // streams may have.
    [[nodiscard]] static constexpr std::uint32_t
    reader_pins(std::uint32_t streams, std::uint32_t load_slots) noexcept {
        return 2 * (streams + load_slots) + 8;
    }
    // What the table's reads hold of `readers` at once beside what the owners
    // of an engine made with `made` hold of it (segment_table::reads_charge()).
    // Nothing reads before the shard is ready: a start's lease shares none of
    // it.
    [[nodiscard]] static runtime::result<workload_charge> reads_charge(
      const workload_budget& readers, const local_engine_config& made) {
        const auto streams = served_streams(readers, made);
        if (!streams) return runtime::failure(streams.error());
        return table_type::reads_charge(
          readers, made.table, made.cache.load_slots, *streams);
    }
    // `config` with its reads at the fewest: one sealed segment open, one load
    // slot and one stream.
    [[nodiscard]] static local_engine_config
    least_reads(local_engine_config config) noexcept {
        config.table.maximum_open_sealed = 1;
        config.cache.load_slots = 1;
        config.consume_streams = 1;
        return config;
    }
    // What the owners of an engine made with `made` hold of `appends` and
    // `readers` at once: what each reserves when its start makes it, the
    // shard's zeros that they all write from, the WAL's two open files'
    // completion reserves at their largest on any device, and what the WAL
    // holds while it makes its files (wal_writer::start_charge()). The start's
    // own work is its lease's. Of fit_running()'s result, the most any start of
    // that configuration holds of the two; of fit_start()'s, never more, since
    // the second stage only lowers W and C, and what a lease cut from the class
    // they share (start_share) leaves them.
    struct owners_charge final {
        byte_count appends, readers;
    };
    // The reservations that hold the readers' part: the table's companions and
    // the page cache.
    static constexpr std::uint64_t reading_owners = 2;
    [[nodiscard]] static runtime::result<owners_charge> fitted_charge(
      const workload_budget& appends,
      const workload_budget& readers,
      const local_engine_config& made) {
        // An engine's WAL always holds a control reserve (make()), whose zero
        // writes it reserves for whether or not its files are zero-written.
        auto wal = made.wal;
        if (wal.control_reserve_bytes.value() == 0)
            wal.control_reserve_bytes = wal.alignment.bytes();
        const auto writer = wal_type::charge(appends, wal);
        // Each WAL file's completion reserve at the most it holds on any
        // device the runtime opens a file on.
        const auto file = completion_resources::largest_charge(
          appends, made.wal.completion);
        const auto making = wal_type::start_charge(appends, made.metadata);
        const auto zeros = zero_chunk::charge(appends);
        const auto commit = wal_group_commit::charge(appends, made.commit);
        const auto append = append_type::charge(appends, made.append);
        const auto table = table_type::charge(appends, readers, made.table);
        const auto cache = page_cache::charge(readers, made.cache);
        if (!writer) return runtime::failure(writer.error());
        if (!file) return runtime::failure(file.error());
        if (!making) return runtime::failure(making.error());
        if (!zeros) return runtime::failure(zeros.error());
        if (!commit) return runtime::failure(commit.error());
        if (!append) return runtime::failure(append.error());
        if (!table) return runtime::failure(table.error());
        if (!cache) return runtime::failure(cache.error());
        return owners_charge{
          byte_count{
            writer->value() + 2 * file->value() + making->value()
            + zeros->value() + commit->value() + append->value()
            + table->writing.value()},
          byte_count{cache->value() + table->reading.value()}};
    }
    // The first stage of the fitting: `config` validated, its writable
    // segments, creations, prepared segments, streams, pins and decisions
    // lowered to what `appends` and `readers` hold, and what the shard runs cut
    // where it does not fit. The defaults stay where they fit. Otherwise, one
    // step at a time until the owners fit the appends beside the seals of
    // failed segments: the seals' working sets (each halved, never below its
    // floor), the seal slots (to one), the group commit's observers (halved,
    // to 8), the writable segments (to one). A seal slot serves only a failed
    // segment, while every append's commit waits on an observer, so the failure
    // path is cut first. A seal of a failed segment runs on the budget the
    // table writes with, the appends', beside its slot's grants. Then, until
    // what reads hold fits the readers beside their owners: the sealed segments
    // kept open and the cache's load slots, halved together to one, which only
    // pace readers; and the writable segments, whose companions are the
    // readers'. Each seal slot opens the segment it sealed for readers, so
    // reads are halved only where no fewer slots, to one, would do, and then
    // as many are kept as fit beside them.
    [[nodiscard]] static engine_fitted<local_engine_config> fit_running(
      const workload_budget& appends,
      const workload_budget& readers,
      local_engine_config config) {
        auto valid = fit(appends, readers, std::move(config));
        if (!valid) return std::unexpected(valid.error());
        auto fitted = std::move(*valid);
        // The seal slots the appends hold once they fit, and the reads, as the
        // readers first fell short of them.
        struct held_reads final {
            std::uint32_t seals, sealed, slots;
        };
        std::optional<held_reads> held;
        for (;;) {
            const auto running = fitted_charge(appends, readers, fitted);
            const auto sealing = seal_charge(appends, fitted);
            const auto reading = reads_charge(readers, fitted);
            if (!running && !exceeds(running.error()))
                return std::unexpected(running.error());
            if (!sealing && !exceeds(sealing.error()))
                return std::unexpected(sealing.error());
            if (!reading) return std::unexpected(reading.error());
            const auto limit = appends.limits().bytes.value();
            const auto need = running && sealing
                                ? running->appends.value()
                                    + std::uint64_t{fitted.table.maximum_seals}
                                        * sealing->value()
                                : limit + 1;
            const auto writable = fitted.table.maximum_writable;
            std::optional<engine_shortfall> short_of;
            if (need > limit) {
                auto& seals = fitted.table.maximum_seals;
                auto& observers = fitted.commit.maximum_observers;
                if (scale_seals(fitted)) continue;
                if (seals > 1) {
                    --seals;
                    continue;
                }
                const auto kept = std::max(
                  {minimum_observers,
                   fitted.commit.outstanding_groups,
                   observers / 2});
                if (observers > kept) {
                    observers = kept;
                    continue;
                }
                const bool alone = running && running->appends.value() <= limit;
                short_of = engine_shortfall{
                  engine_budget::appends,
                  alone ? engine_need::seal : engine_need::writable_segment,
                  engine_unit::bytes,
                  need,
                  limit};
            } else {
                // Refused by no limit of the readers': their owners' part is a
                // figure to compare.
                const bool alone = running->readers > readers.limits().bytes;
                short_of = beyond(
                  readers,
                  engine_budget::readers,
                  alone ? engine_need::writable_segment : engine_need::read,
                  *reading
                    + workload_charge{running->readers, reading_owners, 0});
                if (!short_of) return fitted;
                auto& seals = fitted.table.maximum_seals;
                if (!held)
                    held = held_reads{
                      seals,
                      fitted.table.maximum_open_sealed,
                      fitted.cache.load_slots};
                if (seals > 1) {
                    --seals;
                    continue;
                }
                if (scale_reads(fitted)) {
                    seals = held->seals;
                    continue;
                }
            }
            if (writable == 1) return std::unexpected(*short_of);
            auto lowered = lower(std::move(fitted), writable - 1);
            if (!lowered) return std::unexpected(lowered.error());
            fitted = std::move(*lowered);
            // A segment fewer leaves the readers its companions: the seal slots
            // and the reads go back to what the readers first fell short of,
            // and are cut again only as far as they must be.
            if (held) {
                fitted.table.maximum_seals = held->seals;
                fitted.table.maximum_open_sealed = held->sealed;
                fitted.cache.load_slots = held->slots;
            }
        }
    }
    // The second stage: the start's working sets, the restart catalog C and
    // the writable segments W fitted to what a start may hold, and the start's
    // report to `maintenance`. C is the largest catalog, at most
    // table.maximum_restart_catalog, whose start fits with as many tail
    // targets as it has unsealed places (min(C, 2W)) under any of the start's
    // working sets the fitting derives: the configured ones, or all of them
    // halved together a step at a time, never below their floors (a decode
    // never below what the policy's largest batch decodes to). C bounds the
    // segments the shard holds, while the sets only pace its start, so the
    // sets are those of the least step that reaches C: the configured ones
    // whenever they do. W is the largest, at most the first stage's, at which
    // some derivation gives a catalog past the table's unsealed places
    // 2W + P + D. A configuration none of whose derivations starts at one
    // writable segment is refused with the shortfall of the least of them,
    // and one whose engine holds more of `metadata` than it has
    // (metadata_charge()) with that shortfall.
    //
    // The start's lease is cut from the class the appends and readers are cut
    // from (start_share): at each W, what the start holds (lease_charge(),
    // priced with the appends' charge) and what the owners hold at that W
    // with its catalog's restart marks (fitted_charge()) fit share.bytes
    // together, and the start fits the lease's tasks and handles. Lowering W
    // only lowers what the owners hold and what the start holds over a
    // catalog, so a derivation at one W exists at every smaller W. The lease
    // is then cut as share.bytes less fitted_charge() of the result;
    // local_engine::make() fits again from the same inputs and refuses a
    // lease that does not hold the start it fitted.
    [[nodiscard]] static engine_fitted<local_engine_config> fit_start(
      const workload_budget& appends,
      const workload_budget& readers,
      const workload_budget& metadata,
      const workload_budget& maintenance,
      const start_share& share,
      local_engine_config config) {
        auto running = fit_running(appends, readers, std::move(config));
        if (!running) return running;
        const auto first = running->table.maximum_writable;
        // The largest W in [1, first] some derivation starts at: what one
        // W allows, every smaller W allows too.
        std::optional<local_engine_config> chosen;
        std::uint32_t low = 1, high = first;
        while (low <= high) {
            const auto mid = low + (high - low) / 2;
            auto lowered = lower(*running, mid);
            if (!lowered) return std::unexpected(lowered.error());
            const auto room = room_at(appends, readers, share, *lowered);
            if (!room) return std::unexpected(room.error());
            auto derived = derive_start(*room, maintenance, *lowered);
            if (!derived) return std::unexpected(derived.error());
            if (*derived) {
                chosen = std::move(**derived);
                low = mid + 1;
            } else {
                high = mid - 1;
            }
        }
        if (!chosen) {
            auto least = lower(*running, 1);
            if (!least) return std::unexpected(least.error());
            const auto room = room_at(appends, readers, share, *least);
            if (!room) return std::unexpected(room.error());
            return std::unexpected(start_shortfall(*room, maintenance, *least));
        }
        // The control record, its checkpoints and the decisions are the
        // metadata's.
        const auto owned = metadata_charge(metadata, *chosen);
        if (!owned && !exceeds(owned.error()))
            return std::unexpected(owned.error());
        if (
          auto short_of = beyond(
            metadata,
            engine_budget::metadata,
            engine_need::start,
            owned ? std::optional{*owned} : std::nullopt))
            return std::unexpected(*short_of);
        return std::move(*chosen);
    }
    // The most an engine made with `fitted` holds of `metadata` at once, in
    // each of its units, at a start and while it runs:
    // - the control record's opening (control_type::opening_charge());
    // - a restart's load of its durable checkpoint, beside the control record
    //   and the identity allocator (load_checkpoint_charge());
    // - once every owner is made: the control record; the identity allocator,
    //   whose refills hold what a control record update holds; the decision
    //   log with one decision of its own; the checkpoint owner with the table
    //   it keeps and one run of its own; and the control record's updates,
    //   one in flight beside the outcomes kept by the WAL writer and a
    //   checkpoint's run (the allocator's refill keeps none). Those three
    //   update the record one at a time each, so the others wait beside the
    //   one in flight (maximum_control_waiters); a waiter reserves no more
    //   than an outcome kept, and the WAL writer and a run keep one outcome
    //   fewer while their own update waits or runs, which leaves room for
    //   every waiter.
    [[nodiscard]] static runtime::result<workload_charge> metadata_charge(
      const workload_budget& metadata, const local_engine_config& fitted) {
        const auto opening = control_type::opening_charge(
          metadata, fitted.metadata);
        const auto control = control_type::charge(metadata);
        const auto update = control_type::update_charge(
          metadata, fitted.metadata);
        const auto kept = control_type::kept_charge(metadata, fitted.metadata);
        const auto ids = allocator_type::charge(metadata);
        const auto loading = load_checkpoint_charge(
          metadata, fitted.metadata, fitted.checkpoint.pins);
        const auto checkpoint = checkpoint_type::charge(
          metadata, fitted.checkpoint);
        const auto log = decision_log_charge(metadata, fitted.decisions);
        for (const auto* part :
             {&opening,
              &control,
              &update,
              &kept,
              &ids,
              &loading,
              &checkpoint,
              &log})
            if (!*part) return runtime::failure(part->error());
        constexpr std::uint64_t outcomes
          = wal_type::kept_control_updates
            + checkpoint_type::kept_control_updates;
        const auto made = *control + *ids;
        return either(
          {*opening,
           made + *loading,
           made + *log + *checkpoint + *update + outcomes * *kept});
    }
    // The most a restart holds of `lease` at once over a catalog of `entries`
    // entries, `tails` of them not sealed (only they are walked or have a
    // tail), for a configuration fit_running() fitted, and over objects of
    // batches no larger than its maximum_batch_bytes, in each of the lease's
    // units: its bytes, a task for each reservation, and the handles of the
    // files those reservations hold open. A fresh start holds nothing of it.
    // Each step's reservations, summed where they are held at once, the
    // largest step taken:
    // - throughout restart(): the decision tables, the WAL's names and the
    //   catalog's descriptors, and from the inventory on, the inventory;
    // - discovering the decisions (one file read at a time, beside the
    //   walk's directory);
    // - opening the inventory (inventory_jobs finds at once), or inspecting
    //   the store when the opening fails;
    // - a pending decision carried out (recovered_seal_charge()), or the
    //   inventory opened again beside the first;
    // - the planner, the merge (recovery_merge_charge()) and the pins it
    //   folds, at most as many as the append owner restores;
    // - the planner, the tails, the pins and the publications
    //   (recovered_publications_charge());
    // - once restart() returns, the inventory, the pins, the publications'
    //   table and the decision tables;
    // and one reservation's state and task for a growth being adopted into
    // its holder.
    [[nodiscard]] static runtime::result<workload_charge> lease_charge(
      const workload_budget& lease,
      const local_engine_config& fitted,
      std::uint32_t entries,
      std::uint32_t tails) {
        if (tails > entries || entries > maximum_recovery_catalog)
            return runtime::failure(detail::path_error(errc::invalid_argument));
        const auto objects = largest_store_object(
          fitted.maximum_batch_bytes, fitted.policy, fitted.wal.alignment);
        constexpr std::uint64_t files = maximum_retained_wal_files;
        const auto part = [&lease](
                            runtime::result<byte_count> bytes,
                            std::uint32_t handles = 0) {
            return bytes ? reservation_units(lease, *bytes, handles)
                         : runtime::result<workload_charge>{
                             runtime::failure(bytes.error())};
        };
        const auto tables = part(
          decision_tables_bytes(lease, fitted.decisions.decisions));
        const auto described = part(chunked_allocation_charge(
          lease, entries, sizeof(local_segment_descriptor)));
        // A look at a WAL file newer than the head holds less than the merge's
        // scan does.
        const auto names = part(wal_names_found::charge(lease));
        // The decisions' directory, open while the walk lasts.
        const auto discovery = part(
          local_walk_bytes(fitted.decisions.metadata), 1);
        const auto record = local_metadata_read_charge(
          lease, fitted.decisions.metadata);
        // The walk that asks whether a prepared segment was written is under
        // the merge's limits.
        const auto find = detail::recovery_find_charge(
          lease, fitted.metadata, fitted.merge.segment, objects);
        if (!find) return runtime::failure(find.error());
        const auto opening = recovery_inventory_charge(
          lease, entries, fitted.inventory_jobs, *find);
        const auto inspection = local_inspection_charge(lease, fitted.metadata);
        const auto inventory = part(recovery_inventory_bytes(lease, entries));
        const auto seal = recovered_seal_charge<Clock, Backend, Owner>(
          lease,
          fitted.writer,
          fitted.table.scan,
          fitted.merge.wal,
          fitted.merge.write_bytes,
          objects,
          files,
          false);
        const auto plan = recovery_planner::charge(lease, entries);
        const auto merge = recovery_merge_charge(
          lease,
          fitted.merge,
          objects,
          {entries, tails, files, fitted.merge.obligations},
          recovery_writes::rewrite);
        const auto pins = pins_charge(lease, fitted);
        const auto kept = recovery_tails::charge(lease, tails, files, tails);
        recovery_tails limits;
        bound_tails(limits, fitted.merge);
        const auto job
          = recovered_publication_job_charge<Clock, Backend, Owner>(
            lease, fitted.writer);
        if (!job) return runtime::failure(job.error());
        const auto publications = recovered_publications_charge(
          lease,
          limits,
          objects,
          fitted.publications,
          tails,
          tails,
          files,
          *job);
        const auto published = part(
          recovered_publication_bytes(lease, tails, tails));
        const auto state = part(byte_count{});
        for (const auto* each :
             {&tables,
              &described,
              &names,
              &discovery,
              &record,
              &opening,
              &inspection,
              &inventory,
              &seal,
              &plan,
              &merge,
              &pins,
              &kept,
              &publications,
              &published,
              &state})
            if (!*each) return runtime::failure(each->error());
        const auto base = *tables + *described + *names;
        const auto found = base + *inventory;
        return either(
                 {base + *discovery + *record,
                  base + either({*opening, *inspection}),
                  found + either({*seal, *opening}),
                  found + *plan + *merge + *pins,
                  found + *plan + *kept + *pins + *publications,
                  *tables + *inventory + *pins + *published})
               + *state;
    }
    // What each writable segment takes of `appends`, and how many its bytes,
    // tasks and handles hold.
    struct writable_bound final {
        std::uint64_t each{0}, tasks_each{0}, handles_each{0}, fixed{0};
        std::uint64_t by_bytes{0}, by_tasks{0}, by_handles{0};
        // The segments the budget holds of at most `ceiling`.
        [[nodiscard]] std::uint32_t held(std::uint32_t ceiling) const noexcept {
            return static_cast<std::uint32_t>(std::min(
              {std::uint64_t{ceiling}, by_bytes, by_tasks, by_handles}));
        }
    };
    static runtime::result<writable_bound> writable_bounds(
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
        writable_bound output;
        output.each = writer->bytes.value() + slot->value() + owner->value()
                      + index->value();
        const auto limits = appends.limits();
        output.by_bytes = limits.bytes.value() / writable_share / output.each;
        // Its writer's reservations, its index's, and the one its retry
        // summary holds once a producer stream has written to it.
        output.tasks_each = 2 * (writer->reservations + 2U);
        output.by_tasks = limits.tasks / output.tasks_each;
        output.fixed = std::uint64_t{config.reserved_append_handles}
                       + std::uint64_t{config.table.maximum_seals}
                           * segment_seal_handles
                       + std::uint64_t{config.table.maximum_creations}
                           * segment_creation_handles;
        output.handles_each = segment_writer_handles(config.writer);
        output.by_handles = limits.handles > output.fixed
                              ? (limits.handles - output.fixed)
                                  / output.handles_each
                              : 0;
        return output;
    }
    // The least capacity a page cache is made with.
    static constexpr byte_count least_cache_capacity{minimum_cache_capacity};
    // The fewest tasks and handles an appends budget needs beside the bytes
    // of `appends`: those of every writable segment its bytes hold, so that
    // neither cuts what they hold; and the fewest handles of one segment.
    struct appends_units final {
        std::uint64_t tasks{0}, handles{0}, one_segment{0};
    };
    [[nodiscard]] static runtime::result<appends_units> units_of(
      const workload_budget& appends, const local_engine_config& config) {
        const auto bounds = writable_bounds(appends, config);
        if (!bounds) return runtime::failure(bounds.error());
        const std::uint64_t held = bounds->held(config.table.maximum_writable);
        return appends_units{
          held * bounds->tasks_each,
          bounds->fixed + held * bounds->handles_each,
          bounds->fixed + bounds->handles_each};
    }
    // The least bytes of an appends budget at which fit_running() keeps the
    // writable segments, seal slots and observers `config` asks for, its tasks
    // and handles never the bound: what its writable segments ask of it, or
    // what the owners hold beside every seal at its sets' floors when that is
    // more. Nothing when it is above the bytes of `appends`.
    [[nodiscard]] static engine_fitted<std::optional<byte_count>> appends_need(
      const workload_budget& appends,
      const workload_budget& readers,
      local_engine_config config) {
        const auto asked = config.table.maximum_writable;
        auto kept = fit(appends, readers, std::move(config));
        if (!kept) {
            if (std::holds_alternative<engine_shortfall>(kept.error()))
                return std::optional<byte_count>{};
            return std::unexpected(kept.error());
        }
        if (kept->table.maximum_writable != asked)
            return std::optional<byte_count>{};
        while (scale_seals(*kept)) {
        }
        const auto bounds = writable_bounds(appends, *kept);
        const auto running = fitted_charge(appends, readers, *kept);
        const auto sealing = seal_charge(appends, *kept);
        if (!bounds) return std::unexpected(bounds.error());
        for (const auto* refused :
             {running ? nullptr : &running.error(),
              sealing ? nullptr : &sealing.error()})
            if (refused != nullptr) {
                if (exceeds(*refused)) return std::optional<byte_count>{};
                return std::unexpected(*refused);
            }
        const byte_count need{std::max(
          writable_share * asked * bounds->each,
          running->appends.value()
            + std::uint64_t{kept->table.maximum_seals} * sealing->value())};
        if (need > appends.limits().bytes) return std::optional<byte_count>{};
        return std::optional{need};
    }
    // A charge past a budget's limit is refused out_of_range: the budget
    // cannot hold it.
    static bool exceeds(const runtime::operation_error& error) noexcept {
        return error.code() == errc::out_of_range;
    }
    // The writable segments' own charges are at most one part in this many of
    // the appends' bytes: the rest is their groups' and the other owners'.
    static constexpr std::uint64_t writable_share = 4;
    // The fewest group commit observers the fitting leaves.
    static constexpr std::uint32_t minimum_observers = 8;
    // `config` with the metadata limits, the charge and the codec policy it
    // names once in every member that reads, decodes or charges under them.
    static local_engine_config shared_limits(local_engine_config config) {
        for (auto* metadata :
             {&config.table.metadata,
              &config.table.scan.metadata,
              &config.table.wal_scan.metadata,
              &config.merge.wal.metadata,
              &config.merge.segment.metadata,
              &config.decisions.metadata,
              &config.checkpoint.metadata,
              &config.writer.metadata})
            *metadata = config.metadata;
        config.wal.children.charge = config.metadata.charge;
        config.table.runs.charge = config.metadata.charge;
        for (auto* policy :
             {&config.table.policy,
              &config.writer.policy,
              &config.append.policy})
            *policy = config.policy;
        return config;
    }
    // `config` validated, its limits and policy shared (shared_limits()), its
    // seals' working sets begun at the start's, and its writable segments and
    // what follows them lowered to what `appends` and `readers` hold.
    static engine_fitted<local_engine_config> fit(
      const workload_budget& appends,
      const workload_budget& readers,
      local_engine_config given) {
        auto config = shared_limits(std::move(given));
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
            if (!valid) return std::unexpected(valid.error());
        if (
          config.inventory_jobs == 0
          || config.inventory_jobs > maximum_recovery_jobs
          || config.maximum_batch_bytes.value() == 0)
            return std::unexpected(detail::path_error(errc::invalid_argument));
        // Every read-back path reads windows no larger than one allocation its
        // budget may be charged for, as the codec requires of an object's
        // backing; and its working set is sized at the largest object the store
        // holds, or its windows' slack when that is more
        // (read_back_working_bytes()), and never less than reading it takes.
        const auto window = largest_chargeable(appends, minimum_window);
        if (!window) return std::unexpected(window.error());
        const auto capped = [&config, &window](auto& limits) {
            limits.reader.window_bytes = std::min(
              limits.reader.window_bytes, *window);
            limits.working_bytes = std::max(
              std::min(
                limits.working_bytes, read_back_working_bytes(config, limits)),
              read_back_floor(config, limits));
        };
        capped(config.merge.wal);
        capped(config.merge.segment);
        capped(config.table.scan);
        // A seal of a failed segment reads the WAL and joins its writes as a
        // restart does; each is then fitted to the budget it runs on.
        config.table.wal_scan = config.merge.wal;
        config.table.seal_write_bytes = config.merge.write_bytes;
        // As many writable segments as configured, or fewer when the
        // appends' budget holds fewer.
        const auto bounds = writable_bounds(appends, config);
        if (!bounds) return std::unexpected(bounds.error());
        const auto limits = appends.limits();
        if (bounds->by_bytes == 0)
            return std::unexpected(
              engine_shortfall{
                engine_budget::appends,
                engine_need::writable_segment,
                engine_unit::bytes,
                writable_share * bounds->each,
                limits.bytes.value()});
        if (bounds->by_tasks == 0)
            return std::unexpected(
              engine_shortfall{
                engine_budget::appends,
                engine_need::writable_segment,
                engine_unit::tasks,
                bounds->tasks_each,
                limits.tasks});
        if (bounds->by_handles == 0)
            return std::unexpected(
              engine_shortfall{
                engine_budget::appends,
                engine_need::writable_segment,
                engine_unit::handles,
                bounds->fixed + bounds->handles_each,
                limits.handles});
        const auto effective = bounds->held(config.table.maximum_writable);
        // No more segments written than the append owner attaches.
        if (effective > config.append.maximum_segments)
            return std::unexpected(detail::path_error(errc::invalid_argument));
        // No read waits for a pin.
        const auto streams = served_streams(readers, config);
        if (!streams) return std::unexpected(streams.error());
        config.consume_streams = *streams;
        config.table.readers.maximum_pins = reader_pins(
          *streams, config.cache.load_slots);
        auto lowered = lower(std::move(config), effective);
        if (!lowered) return std::unexpected(lowered.error());
        return std::move(*lowered);
    }
    // `config` with `writable` writable segments, and what follows them:
    // creations and prepared segments no more than they; the checkpoint
    // pins every writable segment, and each one detached until its own
    // publication covers it; the decisions the shard may have at once, and
    // a start reads back, twice the writable and the discards the
    // checkpoint holds; and no slot the append owner reserves for a segment
    // that is never written.
    static runtime::result<local_engine_config>
    lower(local_engine_config config, std::uint32_t writable) {
        if (writable == 0)
            return runtime::failure(detail::path_error(errc::invalid_argument));
        config.table.maximum_writable = writable;
        config.table.maximum_creations = std::min(
          config.table.maximum_creations, writable);
        config.table.maximum_prepared = std::min(
          config.table.maximum_prepared, writable);
        config.checkpoint.pins.segments = std::max(
          config.checkpoint.pins.segments,
          std::min(maximum_checkpoint_segments, 2 * writable));
        config.decisions.decisions = std::max(
          config.decisions.decisions,
          2 * writable + config.checkpoint.pins.decisions);
        config.append.maximum_segments = writable;
        return config;
    }
    // What one seal of a failed segment holds of `appends` beside its slot's
    // grants, for an engine made with `made` (recovered_seal_charge()).
    static runtime::result<byte_count> seal_charge(
      const workload_budget& appends, const local_engine_config& made) {
        const auto held = recovered_seal_charge<Clock, Backend, Owner>(
          appends,
          made.writer,
          made.table.scan,
          made.table.wal_scan,
          made.table.seal_write_bytes,
          largest_store_object(
            made.maximum_batch_bytes, made.policy, made.wal.alignment),
          maximum_retained_wal_files,
          true);
        if (!held) return runtime::failure(held.error());
        return held->bytes;
    }
    // `value` halved `step` times, never below `floor`; one already below its
    // floor is left as it is.
    static byte_count
    halved(byte_count value, std::uint32_t step, byte_count floor) noexcept {
        if (value <= floor) return value;
        const auto lowered = step >= 63 ? 0 : value.value() >> step;
        return byte_count{std::max(lowered, floor.value())};
    }
    static std::uint32_t halved(
      std::uint32_t value, std::uint32_t step, std::uint32_t floor) noexcept {
        if (value <= floor) return value;
        const auto lowered = step >= 32 ? 0U : value >> step;
        return std::max(lowered, floor);
    }
    // A read-back path's working set: every start, and every seal of a failed
    // or recovered segment, checks each PREPARE and block it reads back by
    // its checksums and fixed facts, decompressing nothing and walking no
    // record (check_read_back_batch()), and places a PREPARE's batch in a
    // block of its own; so its working set holds the largest object the store
    // holds, not the codec's decompression bound for the policy's expansion.
    // A scanner reserves an object's bytes and this beyond them, out of which
    // the object's retained backing and every alias descriptor its check takes
    // are charged: an object shared out of its reader's windows retains whole
    // windows, one past those its bytes fill and one more when it crosses a
    // window's end, each at what the allocator serves for it, and the
    // descriptors are at most the codec's metadata ceiling for one object.
    template<typename Limits>
    static byte_count read_back_working_bytes(
      const local_engine_config& config, const Limits& limits) noexcept {
        const auto object = largest_store_object(
          config.maximum_batch_bytes, config.policy, config.wal.alignment);
        return byte_count{
          std::max(object.value(), read_back_windows_cost(config, limits))
          + limits.decode_metadata_bytes.value()};
    }
    // The least of it: what the windows cost, and the descriptors of them that
    // the object, its child, the batch in that and a look at its head take.
    // Without it the largest object is not read back at all.
    template<typename Limits>
    static byte_count read_back_floor(
      const local_engine_config& config, const Limits& limits) noexcept {
        const auto object = largest_store_object(
          config.maximum_batch_bytes, config.policy, config.wal.alignment);
        const auto windows = object.value() / limits.reader.window_bytes.value()
                             + 2;
        const auto charge = [&config](std::uint64_t bytes) {
            return config.metadata.charge(byte_count{bytes}).value();
        };
        const auto described
          = charge(
              windows * bytes::fragmented_buffer::fragment_descriptor_size())
            + windows * charge(sizeof(seastar::free_deleter_impl));
        return byte_count{
          read_back_windows_cost(config, limits) + 4 * described};
    }
    template<typename Limits>
    static std::uint64_t read_back_windows_cost(
      const local_engine_config& config, const Limits& limits) noexcept {
        const auto object = largest_store_object(
          config.maximum_batch_bytes, config.policy, config.wal.alignment);
        const auto window = limits.reader.window_bytes.value();
        const auto served
          = config.metadata.charge(limits.reader.window_bytes).value();
        // What the windows the object fills cost beyond its own bytes.
        const auto beyond = (object.value() * (served - window) + window - 1)
                            / window;
        return beyond + 2 * served;
    }
    // The least a decode's metadata may be: the codec's ceiling.
    static byte_count metadata_floor(const codec::limits& policy) noexcept {
        return policy.config().max_metadata_bytes;
    }
    // The least a reader's window may be.
    static constexpr byte_count minimum_window{64_KiB};
    // The fewest records a restart's pool may keep.
    static constexpr std::uint32_t minimum_records = 4096;
    // A scan's working set and window halved `step` times, never below
    // their floors under `config`'s policy: the working set's is what its
    // halved window leaves (read_back_working_bytes()).
    template<typename Limits>
    static Limits halved_scan(
      Limits limits, std::uint32_t step, const local_engine_config& config) {
        limits.reader.window_bytes = halved(
          limits.reader.window_bytes, step, minimum_window);
        limits.decode_metadata_bytes = halved(
          limits.decode_metadata_bytes, step, metadata_floor(config.policy));
        limits.working_bytes = halved(
          limits.working_bytes, step, read_back_working_bytes(config, limits));
        return limits;
    }
    // The seals' working sets one step lower: whether any was lowered.
    static bool scale_seals(local_engine_config& config) {
        auto& table = config.table;
        const auto wal = halved_scan(table.wal_scan, 1, config);
        const auto scan = halved_scan(table.scan, 1, config);
        const auto write = halved(
          table.seal_write_bytes, 1, maximum_segment_alignment_bytes);
        const bool lowered = wal != table.wal_scan || scan != table.scan
                             || write != table.seal_write_bytes;
        table.wal_scan = wal;
        table.scan = scan;
        table.seal_write_bytes = write;
        return lowered;
    }
    // The sealed segments kept open and the cache's load slots one step lower:
    // whether either was lowered.
    static bool scale_reads(local_engine_config& config) {
        auto& sealed = config.table.maximum_open_sealed;
        auto& slots = config.cache.load_slots;
        if (sealed == 1 && slots == 1) return false;
        sealed = halved(sealed, 1, 1U);
        slots = halved(slots, 1, 1U);
        return true;
    }
    // The start's working sets of `config` halved `step` times, never below
    // their floors.
    static local_engine_config
    start_sets(local_engine_config config, std::uint32_t step) {
        auto& merge = config.merge;
        merge.wal = halved_scan(merge.wal, step, config);
        merge.segment = halved_scan(merge.segment, step, config);
        merge.write_bytes = halved(
          merge.write_bytes, step, maximum_segment_alignment_bytes);
        merge.tail_window = halved(
          merge.tail_window, step, minimum_recovery_tail_window);
        merge.records = halved(merge.records, step, minimum_records);
        merge.cursors = halved(merge.cursors, step, 1U);
        config.publications.jobs = halved(config.publications.jobs, step, 1U);
        config.inventory_jobs = halved(config.inventory_jobs, step, 1U);
        config.decisions.decisions = halved(
          config.decisions.decisions,
          step,
          2 * config.table.maximum_writable + config.checkpoint.pins.decisions);
        return config;
    }
    // Whether two configurations of one engine start with the same working
    // sets (start_sets()).
    static bool same_start_sets(
      const local_engine_config& a, const local_engine_config& b) noexcept {
        return a.merge == b.merge && a.publications == b.publications
               && a.inventory_jobs == b.inventory_jobs
               && a.decisions == b.decisions;
    }
    // The start's working sets one step lower than at `step` - 1; nothing
    // when every one was already at its floor.
    static std::optional<local_engine_config>
    scale_start(const local_engine_config& config, std::uint32_t step) {
        auto scaled = start_sets(config, step);
        if (same_start_sets(scaled, start_sets(config, step - 1)))
            return std::nullopt;
        return scaled;
    }
    // `config` over a restart catalog of `catalog` entries: the table lists
    // no more, and the merge rebuilds at most one obligation row for each in
    // each WAL file the shard keeps (at least one: the WAL owner refuses to
    // keep none when it is made).
    static local_engine_config
    with_catalog(local_engine_config config, std::uint32_t catalog) noexcept {
        config.table.maximum_restart_catalog = catalog;
        config.merge.obligations = static_cast<std::uint32_t>(
          std::min<std::uint64_t>(
            config.merge.obligations,
            std::uint64_t{catalog}
              * std::max<std::uint64_t>(config.wal.retained_files, 1)));
        return config;
    }
    // What a start's report holds of `maintenance` after the start over a
    // catalog of `entries` entries: a row for each and a found sealed row
    // for each, and the table of those on devices it set aside.
    static runtime::result<byte_count>
    report_charge(const workload_budget& maintenance, std::uint32_t entries) {
        if (entries == 0) return byte_count{};
        const auto rows = fragment_table<engine_entry_outcome>::charge(
          maintenance, entries);
        const auto found = fragment_table<engine_found_sealed>::charge(
          maintenance, entries);
        const auto aside = fragment_table<engine_aside_segment>::charge(
          maintenance, entries);
        if (!rows) return runtime::failure(rows.error());
        if (!found) return runtime::failure(found.error());
        if (!aside) return runtime::failure(aside.error());
        const auto report = reservation_cost(
          maintenance, byte_count{rows->value() + found->value()});
        const auto held = reservation_cost(maintenance, *aside);
        if (!report) return runtime::failure(report.error());
        if (!held) return runtime::failure(held.error());
        return byte_count{report->value() + held->value()};
    }
    // What a start over a catalog is fitted to at one W: the bytes its lease
    // shares with the owners (start_share), what the owners hold `beside` it
    // there without the catalog's restart marks, and the lease's tasks and
    // handles. The lease shares the appends' charge, which prices it.
    struct start_room final {
        const workload_budget* appends{nullptr};
        std::uint64_t bytes{0}, beside{0};
        std::uint32_t tasks{0}, handles{0};
    };
    // The room `share` has at `lowered`'s W: what the owners hold there
    // (fitted_charge()), computed once, less the restart marks of the
    // catalog it was made with, which each catalog tried prices for itself.
    static runtime::result<start_room> room_at(
      const workload_budget& appends,
      const workload_budget& readers,
      const start_share& share,
      const local_engine_config& lowered) {
        const auto owners = fitted_charge(appends, readers, lowered);
        if (!owners) return runtime::failure(owners.error());
        const auto marks = table_type::marks_charge(appends, lowered.table);
        if (!marks) return runtime::failure(marks.error());
        return start_room{
          &appends,
          share.bytes.value(),
          owners->appends.value() + owners->readers.value() - marks->value(),
          share.tasks,
          share.handles};
    }
    // What a start over `entries` entries of `config` holds in `room`: its
    // lease charge, and the catalog's restart marks beside the owners.
    static runtime::result<workload_charge> room_charge(
      const start_room& room,
      const local_engine_config& config,
      std::uint32_t entries) {
        const auto made = with_catalog(config, entries);
        const auto tails = std::min<std::uint64_t>(
          entries, 2 * std::uint64_t{config.table.maximum_writable});
        auto held = lease_charge(
          *room.appends, made, entries, static_cast<std::uint32_t>(tails));
        if (!held) return held;
        const auto marks = table_type::marks_charge(*room.appends, made.table);
        if (!marks) return runtime::failure(marks.error());
        held->bytes = byte_count{held->bytes.value() + marks->value()};
        return held;
    }
    // Whether `held` fits each of `room`'s limits beside what the owners
    // hold.
    static bool
    within(const workload_charge& held, const start_room& room) noexcept {
        return held.bytes.value() + room.beside <= room.bytes
               && held.tasks <= room.tasks && held.handles <= room.handles;
    }
    // Whether a start over `entries` entries of `config` fits `room` and its
    // report `maintenance`.
    static runtime::result<bool> starts(
      const start_room& room,
      const workload_budget& maintenance,
      const local_engine_config& config,
      std::uint32_t entries) {
        const auto held = room_charge(room, config, entries);
        if (!held && !exceeds(held.error()))
            return runtime::failure(held.error());
        const auto report = report_charge(maintenance, entries);
        if (!report && !exceeds(report.error()))
            return runtime::failure(report.error());
        return held && within(*held, room) && report
               && report->value() <= maintenance.limits().bytes.value();
    }
    // The largest catalog, at most `most`, whose start `config` fits; zero
    // when none does.
    static runtime::result<std::uint32_t> largest_catalog(
      const start_room& room,
      const workload_budget& maintenance,
      const local_engine_config& config,
      std::uint32_t most) {
        std::uint32_t found = 0, low = 1, high = most;
        while (low <= high) {
            const auto mid = low + (high - low) / 2;
            const auto fits = starts(room, maintenance, config, mid);
            if (!fits) return runtime::failure(fits.error());
            if (*fits) {
                found = mid;
                low = mid + 1;
            } else {
                high = mid - 1;
            }
        }
        return found;
    }
    // `config`, as lower() left it, with the start's working sets and C
    // fitted (see fit_start()); nothing when no catalog past its unsealed
    // places starts. The catalog a step's sets give never falls as the step
    // grows: every set start_sets() halves is non-increasing in the step and
    // held at its floor, and what a start holds of its room and its report
    // of maintenance (lease_charge(), report_charge()) never grows as a set
    // falls. So the largest catalog any step gives is the one at the floors,
    // or `most` once a step reaches it, and the least step that reaches it is
    // found by halving the steps.
    static runtime::result<std::optional<local_engine_config>> derive_start(
      const start_room& room,
      const workload_budget& maintenance,
      const local_engine_config& config) {
        const auto most = std::min<std::uint32_t>(
          config.table.maximum_restart_catalog,
          static_cast<std::uint32_t>(maximum_recovery_catalog));
        const auto listed = config.table.listed_unsealed();
        if (listed >= most) return std::optional<local_engine_config>{};
        const auto catalog_at = [&](std::uint32_t step) {
            return largest_catalog(
              room, maintenance, start_sets(config, step), most);
        };
        const auto configured = catalog_at(0);
        if (!configured) return runtime::failure(configured.error());
        // The last step that lowers a set: past it every set is at its floor.
        std::uint32_t last = 0;
        if (*configured < most)
            while (scale_start(config, last + 1))
                ++last;
        auto reached = configured;
        if (last != 0) reached = catalog_at(last);
        if (!reached) return runtime::failure(reached.error());
        if (*reached <= listed) return std::optional<local_engine_config>{};
        // The least step whose sets reach that catalog: step `high` does.
        std::uint32_t low = 1, high = last;
        if (*configured >= *reached) low = high = 0;
        while (low < high) {
            const auto mid = low + (high - low) / 2;
            const auto found = catalog_at(mid);
            if (!found) return runtime::failure(found.error());
            if (*found >= *reached)
                high = mid;
            else
                low = mid + 1;
        }
        return std::optional{with_catalog(start_sets(config, high), *reached)};
    }
    // Why no derivation of `least` (one writable segment) starts in `room`:
    // its report past `maintenance`, or its start, at every working set's
    // floor over a catalog one past its unsealed places, past the share's
    // bytes or the lease's tasks or handles.
    static engine_shortfall start_shortfall(
      const start_room& room,
      const workload_budget& maintenance,
      local_engine_config least) {
        for (std::uint32_t step = 1;; ++step) {
            auto scaled = scale_start(least, step);
            if (!scaled) break;
            least = std::move(*scaled);
        }
        const auto entries = static_cast<std::uint32_t>(
          least.table.listed_unsealed() + 1);
        const auto report = report_charge(maintenance, entries);
        const auto kept = maintenance.limits().bytes.value();
        if (!report || report->value() > kept)
            return engine_shortfall{
              engine_budget::maintenance,
              engine_need::start,
              engine_unit::bytes,
              report ? report->value() : kept + 1,
              kept};
        const auto held = room_charge(room, least, entries);
        if (held && held->bytes.value() + room.beside <= room.bytes) {
            if (held->tasks > room.tasks)
                return engine_shortfall{
                  engine_budget::lease,
                  engine_need::start,
                  engine_unit::tasks,
                  held->tasks,
                  room.tasks};
            if (held->handles > room.handles)
                return engine_shortfall{
                  engine_budget::lease,
                  engine_need::start,
                  engine_unit::handles,
                  held->handles,
                  room.handles};
        }
        return engine_shortfall{
          engine_budget::shared,
          engine_need::start,
          engine_unit::bytes,
          held ? held->bytes.value() + room.beside : room.bytes + 1,
          room.bytes};
    }
    // The first unit of `budget` that `held` does not fit, bytes first, as the
    // shortfall of `name` for `need`; all of it when `held` is absent (a single
    // reservation past the budget).
    static std::optional<engine_shortfall> beyond(
      const workload_budget& budget,
      engine_budget name,
      engine_need need,
      std::optional<workload_charge> held) noexcept {
        const auto limits = budget.limits();
        if (!held || held->bytes > limits.bytes)
            return engine_shortfall{
              name,
              need,
              engine_unit::bytes,
              held ? held->bytes.value() : limits.bytes.value() + 1,
              limits.bytes.value()};
        if (held->tasks > limits.tasks)
            return engine_shortfall{
              name, need, engine_unit::tasks, held->tasks, limits.tasks};
        if (held->handles > limits.handles)
            return engine_shortfall{
              name, need, engine_unit::handles, held->handles, limits.handles};
        return std::nullopt;
    }
    // The lease a start of an engine made with `fitted` is cut, beside the
    // owners it runs on `appends` and `readers`: in bytes, what `shared`
    // leaves beside what they hold at its W (fitted_charge()); in tasks and
    // handles, what a start over its catalog C holds, with min(C, 2W) tail
    // targets (lease_charge(), priced with `lease`'s charge).
    struct start_lease final {
        owners_charge owners;
        byte_count bytes;
        workload_charge start;
    };
    [[nodiscard]] static runtime::result<start_lease> lease_for(
      const workload_budget& appends,
      const workload_budget& readers,
      const workload_budget& lease,
      const local_engine_config& fitted,
      byte_count shared) {
        const auto owners = fitted_charge(appends, readers, fitted);
        if (!owners) return runtime::failure(owners.error());
        const auto catalog = fitted.table.maximum_restart_catalog;
        const auto start = lease_charge(
          lease,
          fitted,
          catalog,
          std::min(catalog, 2 * fitted.table.maximum_writable));
        if (!start) return runtime::failure(start.error());
        const auto held = owners->appends.checked_add(owners->readers);
        const auto left = held ? shared.checked_sub(*held) : std::nullopt;
        if (!left)
            return runtime::failure(detail::path_error(errc::out_of_range));
        return start_lease{*owners, *left, *start};
    }
    // Why `lease` does not hold the start of an engine made with `fitted`:
    // the start over its catalog C, with min(C, 2W) tail targets, priced
    // with the lease's own charge.
    static std::optional<engine_fit_refusal> lease_short(
      const workload_budget& lease, const local_engine_config& fitted) {
        const auto catalog = fitted.table.maximum_restart_catalog;
        const auto held = lease_charge(
          lease,
          fitted,
          catalog,
          std::min(catalog, 2 * fitted.table.maximum_writable));
        if (!held && !exceeds(held.error()))
            return engine_fit_refusal{held.error()};
        if (
          auto short_of = beyond(
            lease,
            engine_budget::lease,
            engine_need::start,
            held ? std::optional{*held} : std::nullopt))
            return engine_fit_refusal{*short_of};
        return std::nullopt;
    }
    // What a restart reserves for the decisions it may read back: their
    // table and the sequences of those it finds outside its catalog.
    static runtime::result<byte_count>
    decision_tables_bytes(const workload_budget& budget, std::size_t bound) {
        const auto kept = chunked_allocation_charge(
          budget, bound, sizeof(recovery_decision_record));
        if (!kept) return runtime::failure(kept.error());
        const auto named = budget.allocation_charge(
          byte_count{bound * sizeof(local_decision_sequence)});
        if (!named) return runtime::failure(named.error());
        const auto both = kept->checked_add(*named);
        if (!both)
            return runtime::failure(detail::path_error(errc::out_of_range));
        return *both;
    }
    // What the pins a restart folds hold of `budget` at most: one for each
    // segment the rebuilt obligation rows pin, no more than the rows the
    // merge rebuilds or the append owner restores, in whole fragments.
    static runtime::result<workload_charge> pins_charge(
      const workload_budget& budget, const local_engine_config& config) {
        const auto pins = std::min<std::uint64_t>(
          config.merge.obligations,
          append_type::restorable_pins(config.append));
        if (pins == 0) return workload_charge{};
        const auto fragment = chunked_fragment_elements(
          sizeof(local_pinned_obligation));
        const auto grown = chunked_allocation_charge(
          budget,
          (pins + fragment - 1) / fragment * fragment,
          sizeof(local_pinned_obligation));
        if (!grown) return runtime::failure(grown.error());
        return reservation_units(budget, *grown);
    }
    // The most the decision log an engine made with `limits` holds of
    // `metadata` (recovery_decision_log::charge()).
    static runtime::result<workload_charge> decision_log_charge(
      const workload_budget& metadata, const recovery_decision_limits& limits) {
        return recovery_decision_log<Backend, Owner>::charge(metadata, limits);
    }
};

} // namespace kwaque::storage
