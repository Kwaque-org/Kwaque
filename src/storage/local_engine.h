#pragma once

#include "src/base/allocation.h"
#include "src/base/error.h"
#include "src/base/invariant.h"
#include "src/base/units.h"
#include "src/codec/cooperative.h"
#include "src/codec/limits.h"
#include "src/model/identity.h"
#include "src/runtime/deadlines.h"
#include "src/runtime/error.h"
#include "src/runtime/file.h"
#include "src/runtime/file_error.h"
#include "src/runtime/file_position.h"
#include "src/runtime/first_failure.h"
#include "src/runtime/shard_affinity.h"
#include "src/runtime/time.h"
#include "src/runtime/timer.h"
#include "src/runtime/waiting.h"
#include "src/storage/checkpoint.h"
#include "src/storage/device_placement.h"
#include "src/storage/footer_format.h"
#include "src/storage/format_context.h"
#include "src/storage/fragment_table.h"
#include "src/storage/local_append.h"
#include "src/storage/local_control.h"
#include "src/storage/local_engine_fitting.h"
#include "src/storage/local_id_allocator.h"
#include "src/storage/local_metadata.h"
#include "src/storage/local_paths.h"
#include "src/storage/local_store_config.h"
#include "src/storage/local_types.h"
#include "src/storage/page_cache.h"
#include "src/storage/recovery_decision.h"
#include "src/storage/recovery_inventory.h"
#include "src/storage/recovery_merge.h"
#include "src/storage/recovery_plan.h"
#include "src/storage/recovery_publication.h"
#include "src/storage/recovery_seal.h"
#include "src/storage/recovery_successor.h"
#include "src/storage/recovery_tail.h"
#include "src/storage/sealed_expectation.h"
#include "src/storage/segment_lifecycle.h"
#include "src/storage/segment_seal.h"
#include "src/storage/segment_writer.h"
#include "src/storage/shard_objects.h"
#include "src/storage/sparse_index.h"
#include "src/storage/sparse_index_owner.h"
#include "src/storage/table_view.h"
#include "src/storage/wal_group_commit.h"
#include "src/storage/wal_reclaimer.h"
#include "src/storage/wal_writer.h"
#include "src/storage/workload_budget.h"
#include "src/storage/zero_fill.h"

#include <seastar/core/abort_source.hh>
#include <seastar/core/chunked_vector.hh>
#include <seastar/core/coroutine.hh>
#include <seastar/core/future.hh>
#include <seastar/core/shared_future.hh>
#include <seastar/core/with_scheduling_group.hh>

#include <boost/intrusive/list.hpp>
#include <boost/intrusive/options.hpp>

#include <algorithm>
#include <array>
#include <concepts>
#include <cstddef>
#include <cstdint>
#include <exception>
#include <expected>
#include <limits>
#include <memory>
#include <new>
#include <optional>
#include <span>
#include <utility>
#include <variant>
#include <vector>

namespace kwaque::storage {

enum class engine_state : std::uint8_t {
    constructed,
    starting,
    // A store that was used before, read and not yet taken over; and the
    // state a start is left in when what it read permits no change.
    recovering,
    // Appends, readers and removals are served.
    ready,
    stopping,
    stopped,
};

// A place in the store: one segment, WAL file or checkpoint, or a checkpoint's
// entry for a segment, and where in the segment's or the WAL's file when that
// is known.
struct engine_place final {
    std::optional<segment_context> segment;
    std::optional<model::wal_incarnation_id> wal;
    std::optional<local_object_sequence> checkpoint;
    std::optional<runtime::file_position> at;
    bool operator==(const engine_place&) const noexcept = default;
};

// A configured data device that failed before any engine was made, so that it
// is none of the devices an engine is given: whoever opened the store went on
// without it. Nothing of it is read or written, and what the catalog lists on
// it is unavailable, never lost.
struct engine_unread_device final {
    // Its giver's name for it, which the start's report gives back.
    std::uint32_t index;
    runtime::file_path root;
    // None when it failed before its identity was read. It is then the device
    // a catalog row names that is none of the store's others: a row is the one
    // place that still says which it was, and only where it alone failed so
    // and one such device is named does the start's report pair it with its
    // root.
    std::optional<device_store_id> device;
    runtime::operation_error why;
};

// A data device a start went on without: what failed it, and its rows the start
// left unavailable.
struct engine_device_aside final {
    device_store_id device;
    runtime::operation_error why{runtime::make_file_error(
      errc::io_failure, runtime::file_failure_detail::device_io)};
    std::uint32_t rows{0};
    // engine_unread_device::index of one the store was opened without, when
    // the start knows which root it was (engine_unread_device::device).
    std::optional<std::uint32_t> unread{};
};

// What a start found, for whoever owns the segments.
struct engine_start final {
    engine_state state{engine_state::stopped};
    // The store was used before: its WAL head was closed with a successor.
    bool restarted{false};
    // Unsealed segments the restart found and the table took in, each told
    // to the roll sink as recovered; those the table kept to take in as
    // places free; and prepared segments the table had no place for.
    std::uint32_t recovered{0}, adoptable{0}, unplaced{0};
    // Sealed segments the catalog lists beyond every place and row the
    // table has for them. They hold nothing; every place they could have
    // held is held until a told checkpoint passes their mark.
    std::uint32_t unheld{0};
    // Removals the restart went on with; and segments under their deleting
    // name the catalog lists as retained, held as they are.
    std::uint32_t resumed{0}, marked_retained{0};
    // Expiring segments no device holds, and that nothing durable here
    // names any more: removals that finished.
    std::uint32_t gone{0};
    // Removals that are not finished: a request for each finishes it.
    std::uint32_t owed{0};
    // Expiring segments kept because their authorization does not name
    // what the device holds.
    std::uint32_t refused{0};
    // Segments with a durable seal decision that has not been carried out:
    // one that could not be proved leaves the shard recovering. Those carried
    // out, and the decisions the start kept.
    std::uint32_t sealing{0}, executed{0}, kept{0};
    // Segments on a data device the start could not read, or set aside
    // when it failed there: reported and not read.
    std::uint32_t unavailable{0};
    // Decisions nothing reads any more: those unlinked, and those it could
    // not unlink, which the next start retires.
    std::uint32_t retired{0}, unretired{0};
    // PREPAREs with no segment the catalog explains; the WAL that holds
    // them stays until they are resolved. And the files its chain has.
    std::uint64_t unresolved{0}, wal_files{0};
    // Segments the catalog lists prepared and never activated, taken in as
    // prepared; and those of them something says were written, any of which
    // leaves the shard recovering, with nothing changed.
    std::uint32_t prepared{0}, conflicts{0};
    // The writable segments the shard takes: its configured bound, or fewer
    // when its budget holds fewer.
    std::uint32_t segments{0};
    // Files the shard keeps to make new ones of: WAL files, and segments'
    // data files its removals gave back.
    std::uint32_t wal_spares{0}, segment_spares{0};
    // WAL files the start could not make for want of space, quota or
    // admission: the next start makes the rest. Of them, those whose unlink
    // failed too, left in the spares' directory.
    std::uint64_t wal_spares_unmade{0}, wal_spares_left{0};
    // The control reserve is held after the start; not held when the start
    // could not make it for want of space, quota or admission (counted).
    bool control_reserve{false};
    std::uint64_t control_reserve_unmade{0};
    // Slots past a segment's recovered boundary that the restart fills from
    // the WAL or finds intact, written and flushed before it publishes them.
    // PREPAREs whose slot nothing fills, kept with the WAL that holds them.
    // Segments whose walk stopped with nothing proving certified what
    // follows their published boundary: retained, never read.
    std::uint64_t materialized{0}, repaired{0}, candidates{0};
    std::uint32_t uncertified_tails{0};
    // Slots above a segment's pin found intact and identical to the PREPARE
    // that names them, written again before the flush: a found copy is
    // evidence, not proof that a flush made it durable.
    std::uint64_t rewritten{0};
    // PREPAREs a sealed segment's seal left out, which the WAL still held:
    // its decision discarded them, and the start lets them go.
    std::uint64_t discarded{0};
    // The floor this process numbered its cuts above, and where its WAL
    // head began.
    std::uint64_t cut_floor{0};
    std::optional<local_wal_cursor> head_start;
    // Why a restart's plan stopped, and why the first pending seal that could
    // not be proved was not.
    recovery_plan_reason stopped{recovery_plan_reason::none};
    recovered_seal_gap unproved_gap{recovered_seal_gap::none};
    // Where what decided the start lies. For one left recovering: what stopped
    // the first stopped segment, or the WAL; else the first prepared segment
    // something says was written; else where the proof of the first pending
    // seal ended. For one that failed on what one of them holds: that segment,
    // WAL file or checkpoint. A decision record it failed on is in the failure,
    // by its sequence.
    engine_place place;
    // The data devices the start set aside: each, what failed it there, and
    // its rows left unavailable. The prepared and removal places the sealed
    // among those rows hold until a later start covers them.
    std::array<engine_device_aside, maximum_local_devices> asides{};
    std::uint32_t aside_count{0};
    std::uint32_t owed_prepared{0}, owed_removals{0};
    // One row for each catalog entry and each segment found sealed, charged
    // while the report holds it (`held`, declared first: released after them).
    std::optional<workload_reservation> held;
    fragment_table<engine_entry_outcome> entries;
    fragment_table<engine_found_sealed> found_sealed;
    // Why the shard is not ready, when it is not.
    runtime::first_failure failure;
};

class local_engine_test_access;

// One shard's storage, composed: the control record and identities, the WAL
// and its group commit, the append owner, the checkpoint owner, the cache,
// the device table and the table of segment owners.
//
// A control record with no WAL head is believed only when the owner lists
// no segment and no WAL file is there that the record never handed out;
// otherwise the start is refused before it writes anything.
//
// A restart reads everything before it changes anything, and only a plan
// with no stopped scope lets it go on. The WAL head is closed with a
// successor and never resumed.
//
// The catalog is the segments that were writable, unresolved or expiring,
// and every sealed one a restart would still look for (see
// segment_table::restart_names()).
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
    using fitting = local_engine_fitting<Backend, Owner, Clock>;

    struct providers final {
        Backend& files;
        Owner& ownership;
        // Every configured device the store was opened on, and the one that
        // holds this shard's control record, WAL and checkpoints; borrowed
        // until joined stop(). And those it was opened without, borrowed until
        // start() returns.
        std::span<const local_device_spec> devices;
        const local_device_spec& control;
        std::span<const engine_unread_device> unread;
        std::uint32_t shard;
        // The shard's budgets, cut from its workload classes: the control
        // record and checkpoints from metadata, which shares no admission with
        // the appends.
        workload_budget& appends;
        workload_budget& readers;
        workload_budget& metadata;
        workload_budget& maintenance;
        // What a start reserves and releases before start() returns: its
        // reading of the store, its plan, merge and walks, its publications
        // and its decision tables. Nothing appends, reads or replicates
        // before the shard is ready, so it is a lease of the class the
        // appends and readers are cut from, beside what they hold. What
        // outlives the start is maintenance's.
        workload_budget& recovery;
        // The bytes `recovery` shares with what the owners hold of `appends`
        // and `readers` (start_share::bytes), all three cut from one class:
        // the start is fitted to them less what the owners hold
        // (local_engine_fitting::fit_start()), and `recovery` must hold the
        // start it was fitted for.
        byte_count shared;
        // The control device's, where an owner beside the engine has files
        // there: none of them gives a proof after another met its failure.
        device_latch_ptr control_latch{};
    };
    // Told on the shard, each after the owner that reports it is
    // consistent. None may throw. `checkpoints` is told every checkpoint that
    // becomes durable, in the checkpoint owner's run and with nothing
    // allocated (see restart_mark).
    struct sinks final {
        segment_roll_sink rolls;
        local_failure_sink failures;
        local_retention_sink pressure;
        checkpoint_sink checkpoints{};
        segment_expectation_sink expectations{};
        // Seals that wait for a place no checkpoint can free: see
        // segment_table::report_places.
        sealed_places_sink places{};
        // Each change of a device's state the device table tells, after the
        // table of segment owners took it: a data device set aside (failed,
        // with its cause, never cleared), and full, low or stale raised and
        // each one's clearing. A stall is not told: it is the stall judge's.
        device_sink devices{};
    };

    [[nodiscard]] static runtime::result<std::unique_ptr<local_engine>>
    make(providers given, local_engine_config config) {
        static_assert(sizeof(local_engine) <= engine_object_bytes);
        // Everything that can refuse the configuration is asked before a
        // store is opened: a start that fails later has changed it.
        if (
          !given.recovery.shares_admission_with(given.appends)
          || !given.readers.shares_admission_with(given.appends))
            return runtime::failure(detail::path_error(errc::invalid_argument));
        const auto lease = given.recovery.limits();
        auto fitted = fitting::fit_start(
          given.appends,
          given.readers,
          given.metadata,
          given.maintenance,
          start_share{given.shared, lease.tasks, lease.handles},
          std::move(config));
        if (!fitted) return runtime::failure(fit_refusal_error(fitted.error()));
        // A lease cut any other way than the share less what the owners hold
        // at the fitted W may not hold the start it was fitted for.
        if (const auto short_of = fitting::lease_short(given.recovery, *fitted))
            return runtime::failure(fit_refusal_error(*short_of));
        config = std::move(*fitted);
        const auto reserve = control_reserve_bytes(
          config.checkpoint,
          given.control.identity.metadata_alignment,
          config.wal.alignment,
          config.policy);
        if (!reserve) return runtime::failure(reserve.error());
        config.wal.control_reserve_bytes = *reserve;
        if (
          !given.control.controls() || !given.control.shard_owner(given.shard)
          || given.devices.size() + given.unread.size() > maximum_local_devices)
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
    // failure of the WAL, the control record or the append owner's own work.
    [[nodiscard]] const runtime::first_failure& failure() const& noexcept {
        assert_current();
        return failed_;
    }
    const runtime::first_failure& failure() const&& = delete;

    // Starts the shard. `catalog` is borrowed until this returns. A store
    // that cannot be read fails the start and leaves the shard stopped, with
    // nothing open. A store whose restart plan permits no change leaves it
    // recovering, with nothing changed: the shard is started again, as a new
    // engine, once its owner of segments has decided. `timer` and
    // `deadlines` outlive joined stop(). The cuts this process makes are
    // numbered above `cut_floor`, and 0 for a store never used.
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
        devices_told_ = std::move(told.devices);
        report.segments = config_.table.maximum_writable;
        start_remaining_ = static_cast<std::uint32_t>(catalog.size());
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
        note_asides(report);
        start_remaining_ = 0;
        if (report.failure.failed() || state_ == engine_state::recovering) {
            // Nothing is served: what was opened is closed again, and what
            // that fails with is no part of why the start failed.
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

    // A data device another shard failed (`why` fails its device): this
    // shard keeps `why` in its latch for the device, so no later proof there
    // is given, and fails the device in its device table, which fails its
    // writable segments there. Nothing is told back through the failures sink.
    // Taken while the shard is ready, and while it stops for as long as it has
    // owners with files there: what a stop still drains needs the proof. Closed
    // before, when its owner applies it once start() returns, and after.
    // Refused invalid_argument for the control device, whose failure ends what
    // the shard can do, and wrong_context for a device that is not the store's.
    // Allocates nothing.
    [[nodiscard]] runtime::result<void> device_failed(
      device_store_id device, const runtime::operation_error& why) noexcept {
        assert_current();
        const bool serving = state_ == engine_state::ready
                             || state_ == engine_state::stopping;
        if (!serving || !append_ || !placement_)
            return runtime::failure(detail::path_error(errc::closed));
        if (device == control_spec_.owner.device() || !fails_device(why))
            return runtime::failure(detail::path_error(errc::invalid_argument));
        // The segments' table made one for each of the store's data devices.
        const auto latch = append_->held_device_latch(device);
        if (!latch)
            return runtime::failure(detail::path_error(errc::wrong_context));
        latch->observe(why);
        placement_->failed(device, why);
        return {};
    }

    // The catalog entries the start under way has yet to finish: the
    // catalog's size as it begins, then the segments its merge has yet to
    // walk, never rising; 0 once it ends and while no start runs. A store
    // read again without a device the start set aside is not counted again.
    [[nodiscard]] std::uint32_t start_remaining() const noexcept {
        assert_current();
        return start_remaining_;
    }

    // What the WAL's held files and the control reserve are short of now
    // (wal_writer::shortfall()): 0 while no WAL is open.
    [[nodiscard]] byte_count wal_shortfall() const noexcept {
        assert_current();
        return writer_ ? writer_->shortfall() : byte_count{};
    }
    // The WAL's renames refused for space with nothing changed, each
    // retried (wal_writer_statistics::renames_refused).
    [[nodiscard]] std::uint64_t wal_renames_refused() const noexcept {
        assert_current();
        return writer_ ? writer_->statistics().renames_refused : 0;
    }

    // The early notice of a stop: admission closes and what is forming
    // forms now. Nothing accepted is failed, and nothing is waited for.
    void stop_admission() noexcept {
        assert_current();
        abort_.request_abort();
        if (starting_) work_abort_.request_abort();
        // A creation waiting for the shares is no accepted append.
        if (placement_) placement_->release_waiters();
    }

    // What the shard owes on each filesystem `filesystems` names, in that
    // order: its segments' promises on its device table's pool there, and on
    // its control device's filesystem what the WAL's held files and the
    // control reserve are short of (wal_writer::shortfall()). Asked before the
    // filesystems are read: until the shares arrive (space_sampled()) the
    // shard places within its window. Nothing while it is not ready.
    [[nodiscard]] std::array<byte_count, maximum_local_devices>
    space_owed(std::span<const std::uint64_t> filesystems) noexcept {
        assert_current();
        std::array<byte_count, maximum_local_devices> owed{};
        if (state_ != engine_state::ready || !placement_ || !table_ || !writer_)
            return owed;
        placement_->await_shares();
        const auto segments = table_->owed();
        const auto pools = std::min(filesystems.size(), owed.size());
        for (std::size_t pool = 0; pool != pools; ++pool) {
            auto& sum = owed[pool];
            for (std::size_t held = 0; held != placement_->pools(); ++held)
                if (placement_->filesystem(held) == filesystems[pool])
                    sum = sum.checked_add(segments[held]).value_or(sum);
            if (filesystems[pool] == control_spec_.directory.device) {
                shortfall_asked_ = writer_->shortfall();
                sum = sum.checked_add(shortfall_asked_).value_or(sum);
            }
        }
        return owed;
    }
    // One sample's shares, each matched to its pool by filesystem: the device
    // table takes its pools'. On the control device's filesystem a sample with
    // room for everything owed above the floor makes again what the WAL's held
    // files and the control reserve are short of, and the append owner forms
    // what waited for room. Ignored while the shard is not ready.
    void space_sampled(std::span<const device_pool_share> shares) noexcept {
        assert_current();
        if (state_ != engine_state::ready || !placement_) return;
        placement_->sampled(shares, Clock::now());
        for (const auto& share : shares) {
            if (share.filesystem != control_spec_.directory.device) continue;
            if (!share.sampled || share.share.value() == 0) break;
            if (append_) append_->room_returned();
            if (remaking_ && remaking_->available()) remaking_.reset();
            // No more than the sample was told is owed: what went missing
            // since is owed in the next one.
            if (writer_ && !remaking_ && shortfall_asked_.value() != 0) {
                try {
                    remaking_.emplace(remake_held(shortfall_asked_));
                } catch (...) {
                    // No frame for it: the next sample with room tries again.
                }
            }
            break;
        }
    }

    // Stops the shard: accepted appends drain until each group's result is
    // decided at its one durability barrier, and each writable segment is
    // closed, not sealed, so the next start finds it unsealed; one
    // checkpoint is asked for, which ends at the WAL's durable end; then
    // every owner closes, none skipped for another's failure. Repeated calls
    // join the first. A stop asked while a start runs ends that start at its
    // next step, which leaves the store as a crash there would.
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
    // What a sample with room makes again, as the WAL makes its successor
    // ahead: in its budget's scheduling group. Only a failure of its device,
    // or an exception of no operational family, is the WAL's; any other
    // refusal (admission, descriptors, an abort) leaves the shortfall owed,
    // and the next sample with room tries again.
    seastar::future<> remake_held(byte_count most) {
        runtime::first_failure why;
        try {
            auto remade = co_await seastar::with_scheduling_group(
              writer_->budget().scheduling_group(),
              [this, most] { return remake_owned(most); });
            if (!remade && fails_device(remade.error()))
                why.observe(remade.error());
        } catch (...) {
            const auto thrown = std::current_exception();
            if (const auto code = detail::recognized(thrown)) {
                if (fails_device(*code)) why.observe(*code);
            } else {
                why.observe(thrown);
            }
        }
        if (why.failed())
            failed_storage(
              local_storage_failure{
                local_storage_path::wal, std::nullopt, why});
    }

    seastar::future<runtime::result<void>> remake_owned(byte_count most) {
        codec::cooperative_work work{config_.policy, abort_};
        co_return co_await writer_->remake_held(work, most);
    }

    local_engine(providers given, local_engine_config config)
      : files_(given.files)
      , ownership_(given.ownership)
      , devices_(given.devices)
      , control_latch_(std::move(given.control_latch))
      , control_spec_(given.control)
      , unread_(given.unread)
      , shard_(given.shard)
      , appends_(given.appends)
      , readers_(given.readers)
      , metadata_(given.metadata)
      , maintenance_(given.maintenance)
      , recovery_(given.recovery)
      , config_(std::move(config))
      , residency_(
          config_.resident_index_roots.value_or(
            2 * config_.table.maximum_open_sealed),
          config_.table.readers)
      , rebuilds_(config_.index_rebuilds) {}

    // Feeds every merged item to the plan and folds the obligation rows
    // into one pin per segment, charged a fragment at a time.
    struct restart_view final {
        recovery_planner* planner;
        seastar::chunked_vector<local_pinned_obligation>* pins;
        std::optional<workload_reservation>* held;
        workload_budget* budget;
        const local_store_context* owner;
        recovery_inventory* inventory;
        // The most pins the append owner restores (restore_pinned()): a
        // restart that would fold more is refused before it changes
        // anything.
        std::size_t most;
        // The catalog entries the start has yet to finish: a segment's report
        // ends its walk.
        std::uint32_t* remaining;
        seastar::future<runtime::result<bool>>
        operator()(const recovery_item& item) const {
            if (auto observed = planner->observe(item); !observed)
                return seastar::make_ready_future<runtime::result<bool>>(
                  runtime::failure(observed.error()));
            if (
              std::holds_alternative<recovery_segment_report>(item)
              && *remaining != 0)
                --*remaining;
            if (const auto* row = std::get_if<recovery_obligation>(&item))
                if (auto folded = fold(*row); !folded)
                    return seastar::make_ready_future<runtime::result<bool>>(
                      runtime::failure(folded.error()));
            // A PREPARE that claims a prepared segment says it was written.
            if (
              const auto* claim = std::get_if<recovery_unresolved_report>(
                &item))
                if (const auto at = inventory->find(claim->claimed))
                    if (
                      auto& entry = inventory->entries[*at];
                      entry.state == recovery_entry_state::prepared)
                        entry.conflict = true;
            return seastar::make_ready_future<runtime::result<bool>>(true);
        }
        runtime::result<void> fold(const recovery_obligation& row) const {
            // Only a row of a segment no pin names yet adds one, which is asked
            // only where there is no room for another.
            const bool full = pins->size() == most;
            const bool adds = (full || pins->size() == pins->capacity())
                              && row.pinned != 0
                              && std::none_of(
                                pins->begin(),
                                pins->end(),
                                [&row](const local_pinned_obligation& pin) {
                                    return pin.segment == row.segment;
                                });
            if (adds && full)
                return runtime::failure(detail::bound_error(most));
            if (adds) {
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
    // The WAL's configuration, with the shard's zeros.
    [[nodiscard]] wal_writer_config wal_configuration() const {
        auto config = config_.wal;
        config.zeros = zeros_;
        return config;
    }
    [[nodiscard]] std::span<const local_device_spec> healthy() const noexcept {
        return healthy_;
    }
    // The devices the start set aside, each with its unavailable rows.
    void note_asides(engine_start& report) const noexcept {
        report.aside_count = 0;
        for (const auto& aside : aside_) {
            if (report.aside_count == report.asides.size()) break;
            auto& noted = report.asides[report.aside_count++];
            noted = aside;
            for (const auto& row : report.entries)
                if (row.unavailable && row.device == aside.device) ++noted.rows;
        }
    }
    // Whether the store was opened on `device`: one it was opened without is
    // none of the devices the engine was given, whether or not the start
    // knows its root.
    [[nodiscard]] bool opened_on(device_store_id device) const noexcept {
        return std::ranges::any_of(
          devices_, [device](const local_device_spec& spec) {
              return spec.owner.device() == device;
          });
    }
    [[nodiscard]] bool is_aside(device_store_id device) const noexcept {
        return std::any_of(
          aside_.begin(),
          aside_.end(),
          [device](const engine_device_aside& at) {
              return at.device == device;
          });
    }
    // Sets aside, before anything is read, each device the store was opened
    // without. The segments the catalog lists there are taken in on a spec of
    // it, which nothing reads or writes through: the device is set aside as
    // not there (started()), so the table opens no session or sealed read of
    // a segment there and places nothing there, the start's and the table's
    // searches pass it by, and the checkpoint reads only the footers its
    // attached writers report. A removal of a segment taken in there reaches
    // the device only through the directory owner's validate(), which refuses
    // the spec: its directory identity is none the owner locked. So the root
    // of one the start could not pair with its own is only a name.
    runtime::result<void>
    take_unread(std::span<const recovery_catalog_entry> catalog) {
        try {
            store_devices_.assign(devices_.begin(), devices_.end());
            const auto known = [this](device_store_id device) {
                return std::ranges::any_of(
                  store_devices_, [device](const local_device_spec& spec) {
                      return spec.owner.device() == device;
                  });
            };
            const auto take =
              [this](
                const engine_unread_device& unread,
                device_store_id device,
                const runtime::operation_error& why,
                std::optional<std::uint32_t> index) -> runtime::result<void> {
                const auto owner = local_store_context::make(
                  control_spec_.owner.cluster(),
                  control_spec_.owner.broker(),
                  device,
                  local_store_shard);
                if (!owner)
                    return runtime::failure(
                      detail::path_error(errc::invalid_argument));
                auto spec = control_spec_;
                spec.root = unread.root;
                spec.owner = *owner;
                spec.identity.role = local_device_role::data;
                spec.directory = {};
                spec.mount_marker.reset();
                spec.broker_entries.clear();
                store_devices_.push_back(std::move(spec));
                aside_.push_back({device, why, 0, index});
                return {};
            };
            for (const auto& unread : unread_) {
                if (!unread.device) continue;
                if (known(*unread.device))
                    return runtime::failure(
                      detail::path_error(errc::invalid_argument));
                if (
                  auto taken = take(
                    unread, *unread.device, unread.why, unread.index);
                  !taken)
                    return taken;
            }
            // A device that failed before its identity was read is a device
            // a catalog row names that none of the store's others is, one for
            // each such failure. Only one such failure beside one such device
            // says which root and which failure were that device's; otherwise
            // each is set aside naming no root, with the failure all of them
            // had, or none known.
            std::uint32_t nameless = 0;
            std::optional<runtime::operation_error> why;
            bool shared = true;
            for (const auto& unread : unread_) {
                if (unread.device) continue;
                ++nameless;
                if (!why)
                    why = unread.why;
                else if (*why != unread.why)
                    shared = false;
            }
            std::array<device_store_id, maximum_local_devices> named{};
            std::size_t count = 0;
            for (const auto& row : catalog) {
                if (count == named.size()) break;
                if (
                  !row.device || known(*row.device)
                  || std::find(
                       named.begin(), named.begin() + count, *row.device)
                       != named.begin() + count)
                    continue;
                named[count++] = *row.device;
            }
            const bool paired = nameless == 1 && count == 1;
            std::size_t next = 0;
            for (const auto& unread : unread_) {
                if (unread.device) continue;
                if (next == count) break;
                const auto device = named[next++];
                auto taken = paired
                               ? take(unread, device, unread.why, unread.index)
                               : take(
                                   unread,
                                   device,
                                   shared ? *why : engine_device_aside{}.why,
                                   std::nullopt);
                if (!taken) return taken;
            }
        } catch (const std::bad_alloc&) {
            return runtime::failure(
              detail::path_error(errc::resource_exhausted));
        }
        return {};
    }
    // Opens the inventory over the devices the start reads. A read of a
    // segment there that fails the device it is on sets that device aside,
    // and the inventory is opened again without it; so are data devices
    // judged lost or unavailable when the first opening fails otherwise. Any
    // other verdict leaves the failure, `place` then the segment it failed on.
    seastar::future<runtime::result<recovery_inventory>> open_inventory(
      std::span<const recovery_catalog_entry> catalog,
      table_view<recovery_decision_record> decided,
      codec::cooperative_work& work,
      engine_place& place) {
        for (;;) {
            place = {};
            std::array<device_store_id, maximum_local_devices> asides{};
            for (std::size_t i = 0; i != aside_.size(); ++i)
                asides[i] = aside_[i].device;
            std::optional<recovery_find_failure> on;
            auto found = co_await open_recovery_inventory(
              files_,
              ownership_,
              healthy(),
              shard_,
              catalog,
              decided,
              recovery_,
              config_.metadata,
              config_.merge.segment,
              work,
              config_.inventory_jobs,
              std::span<const device_store_id>{asides.data(), aside_.size()},
              &on);
            if (found) co_return found;
            if (on && on->device && may_set_aside(*on->device, found.error())) {
                if (
                  auto set = set_device_aside(*on->device, found.error()); !set)
                    co_return runtime::failure(set.error());
                continue;
            }
            if (on) place.segment = catalog[on->entry].descriptor.segment;
            // One failed here already, beside those the store was opened
            // without.
            if (
              std::ranges::any_of(
                aside_, [this](const engine_device_aside& at) {
                    return opened_on(at.device);
                }))
                co_return found;
            auto inspected = co_await inspect_local_recovery(
              files_,
              ownership_,
              devices_,
              shard_,
              recovery_,
              config_.metadata,
              work);
            if (!inspected) co_return found;
            std::array<engine_device_aside, maximum_local_devices> aside{};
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
                // failed with; one that is not there is gone.
                engine_device_aside set{
                  spec.owner.device(),
                  device_failure_error(
                    verdict == recovery_store_verdict::unavailable
                      ? device_failure::io_error
                      : device_failure::gone)};
                if (verdict == recovery_store_verdict::unavailable) {
                    if (device.error && fails_device(*device.error))
                        set.why = *device.error;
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
    // read or wrote on that device itself: the failure fails the device
    // (fails_device()), the device holds data and not the control record,
    // and another device the start reads holds data.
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
    // store (may_set_aside()).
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
    // Sets `device` aside for the rest of the start and of the shard's life:
    // the owners that serve are told why once they are made (started()).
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
    // Carries out one pending seal decision at a start, as the table carries
    // one out while the shard runs (execute_recovered_seal_indexed()). It
    // shares no device latch: none exists before the append owner does.
    // `sealing` is set once the seal itself runs: a failure after that is of
    // the seal's work on the device, or of what the WAL holds, `wal` then
    // where.
    seastar::future<runtime::result<recovered_seal_outcome>> execute_pending(
      const recovery_entry& entry,
      const recovery_catalog_entry& listed,
      const local_shard_control& fields,
      std::optional<local_wal_cursor> cutoff,
      codec::cooperative_work& work,
      bool& sealing,
      std::optional<recovery_wal_place>& wal) {
        using output = runtime::result<recovered_seal_outcome>;
        const auto devices = healthy();
        const auto on = std::find_if(
          devices.begin(), devices.end(), [&entry](const auto& spec) {
              return spec.owner.device() == entry.device;
          });
        if (on == devices.end() || !entry.pending_seal)
            co_return output{
              runtime::failure(detail::path_error(errc::wrong_context))};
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
          config_.merge.wal,
          std::nullopt,
          &wal};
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
          recovery_,
          config,
          config_.table.scan,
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
    // sealed at the generation their device holds, charged while the report
    // holds it. A sealed extent that does not begin at its catalog origin is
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
                report.place.segment = entry.history.segment;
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
            report.place = {};
        } catch (const std::bad_alloc&) {
            return runtime::failure(
              detail::path_error(errc::resource_exhausted));
        }
        return {};
    }
    // The segments on the devices the start set aside, kept for the life of
    // the shard in a table of exactly their number, charged to maintenance.
    runtime::result<void>
    note_aside_segments(const recovery_inventory& inventory) {
        std::uint32_t count = 0;
        for (const auto& entry : inventory.entries)
            if (entry.state == recovery_entry_state::unavailable) ++count;
        if (count == 0) return {};
        const auto charge = fragment_table<engine_aside_segment>::charge(
          maintenance_, count);
        if (!charge) return runtime::failure(charge.error());
        if (
          auto taken = detail::hold_more(aside_held_, maintenance_, *charge);
          !taken)
            return taken;
        try {
            aside_segments_ = fragment_table<engine_aside_segment>::make(count);
        } catch (const std::bad_alloc&) {
            return runtime::failure(
              detail::path_error(errc::resource_exhausted));
        }
        for (const auto& entry : inventory.entries)
            if (entry.state == recovery_entry_state::unavailable)
                aside_segments_.push({entry.history.segment, entry.device});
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
        const auto at = inventory.find(value.segment);
        return at
               && inventory.entries[*at].state
                    == recovery_entry_state::unavailable;
    }

    // What a restart read and established before the append owner exists.
    struct restarted final {
        // Declared first: released after the pins it pays for.
        std::optional<workload_reservation> held;
        // Released after the decisions it pays for.
        std::optional<workload_reservation> tables;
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
        if (auto taken = take_unread(catalog); !taken) co_return taken;
        local_control_pin reading;
        auto control = co_await control_type::open(
          files_,
          ownership_,
          control_spec_,
          shard_,
          false,
          metadata_,
          config_.metadata,
          work,
          &reading);
        if (!control) {
            report.place.wal = reading.wal_head;
            report.place.checkpoint = reading.checkpoint;
            co_return runtime::failure(control.error());
        }
        control_ = std::move(*control);
        const auto opened = control_->snapshot();
        if (!opened) co_return runtime::failure(opened.error());
        auto ids = allocator_type::make(*control_, metadata_, config_.id_block);
        if (!ids) co_return runtime::failure(ids.error());
        ids_ = std::move(*ids);
        // Before the WAL and the segments' table, which every file they make
        // is zero-written from.
        auto zeros = zero_chunk::make(appends_);
        if (!zeros) co_return runtime::failure(zeros.error());
        zeros_ = std::move(*zeros);

        std::optional<restarted> recovered;
        if (!opened->fields.wal_head) {
            if (!catalog.empty())
                co_return runtime::failure(
                  detail::path_error(errc::wrong_context));
            auto cleared = co_await remove_unnamed_heads(
              files_,
              ownership_,
              control_spec_,
              shard_,
              opened->fields.wal_high,
              metadata_,
              config_.metadata,
              work,
              report.place.wal);
            if (!cleared) co_return cleared;
            auto writer = wal_type::make(
              *control_,
              *ids_,
              appends_,
              wal_configuration(),
              wal_start_intent::known_unactivated);
            if (!writer) co_return runtime::failure(writer.error());
            writer_ = std::move(*writer);
            if (auto made = co_await writer_->bootstrap(work); !made)
                co_return made;
        } else {
            report.restarted = true;
            state_ = engine_state::recovering;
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
                // set aside: the store is read again without it.
                runtime::first_failure closing;
                if (writer_) co_await joined(closing, writer_->close());
                writer_.reset();
                if (closing.failed()) co_return closing.outcome();
                const auto now = control_->snapshot();
                if (!now) co_return runtime::failure(now.error());
                fields = now->fields;
            }
            state_ = engine_state::starting;
            if (auto noted = note_aside_segments(recovered->inventory); !noted)
                co_return noted;
            // The WAL's files made or removed to the number it keeps. Only
            // then is the head's successor made ahead, of one of its spares.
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
                  for (const auto& aside : aside_segments_)
                      if (aside.segment == *held.segment) {
                          auto named = held;
                          named.device = aside.device;
                          told(named);
                          return;
                      }
              told(held);
          },
          control_latch_);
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
          store_devices_,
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
        // marked, so restart marks and told checkpoints compare across starts.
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
            // decided by its own publication.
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
              if (devices_told_ && changed.state != device_state::stalled)
                  devices_told_(changed);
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
        // What ends the log is a failure of the control record's device: the
        // log is on that device.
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
        // the owners there (device_latch).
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
        // counts it.
        if (recovered && !recovered->decided.empty()) {
            for (const auto& value : recovered->decided) {
                if (auto ready = co_await detail::path_checkpoint(work); !ready)
                    co_return ready;
                const auto listed = recovered->inventory.find(
                  value.value.segment);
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
           store_devices_,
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
           decisions_.get(),
           zeros_},
          config_.table);
        if (!table) co_return runtime::failure(table.error());
        table_ = std::move(*table);
        // What the start set aside is placed on by nothing, failed for what
        // failed it, and read as the table's set_aside() says. The placement
        // has no device the store was opened without.
        for (const auto& aside : aside_) {
            // This process holds no lock on one it was opened without, so
            // even its sealed segments are not read: it is not there, whether
            // or not its root is known.
            table_->set_aside(
              aside.device,
              opened_on(aside.device)
                ? aside.why
                : device_failure_error(device_failure::gone));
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
        auto spares = co_await table_->adopt_spares(work);
        if (!spares) co_return runtime::failure(spares.error());
        report.segment_spares = spares->adopted;

        if (recovered) {
            // The sealed segments the catalog lists, found sealed and
            // covered before the first cut, are each marked above the floor
            // and above every PREPARE of an earlier process (see
            // segment_table::seed_restart_marks()).
            std::uint32_t sealed = 0, uncovered = 0;
            typename table_type::restart_listing listed;
            for (std::uint32_t i = 0; i != report.entries.size(); ++i) {
                const auto& row = report.entries[i];
                const auto& entry = recovered->inventory.entries[i];
                if (row.sealed) ++sealed;
                // A sealed row on a device the start did not find stays
                // listed until a start covers it.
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
            if (uncovered != 0) {
                const restart_mark never{
                  std::numeric_limits<std::uint64_t>::max(), report.head_start};
                report.unheld += table_->seed_restart_marks(
                  uncovered, never, listed);
                const auto owed = table_->owed_under(never);
                report.owed_prepared = owed.prepared;
                report.owed_removals = owed.removals;
            }
            for (std::uint32_t i = 0; i != report.found_sealed.size(); ++i)
                report.found_sealed[i].mark = restart_mark{
                  cut_floor + 1, report.head_start};
            // One checkpoint now that the head has its successor: when
            // nothing is pinned its cutoff moves into the new head.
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
    // what a ready shard stands on; nothing when the plan permits no change.
    // A data device that fails a recovered segment's fresh flush or
    // publication is set aside and `again` set, with nothing returned: the
    // caller reads the store again without it, as the next start would.
    seastar::future<runtime::result<std::optional<restarted>>> restart(
      const local_shard_control& fields,
      std::span<const recovery_catalog_entry> catalog,
      codec::cooperative_work& work,
      engine_start& report,
      std::vector<std::uint32_t>& executed,
      bool& again) {
        using output = runtime::result<std::optional<restarted>>;
        // This reading's pending seals that could not be proved, each by its
        // entry's index, with why; and where the first one's proof ended.
        std::vector<std::pair<std::uint32_t, recovered_seal_gap>> unproved;
        std::optional<runtime::file_position> unproved_at;
        // What a reading reports is what it found: only the decisions retired
        // and those carried out count across readings.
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
        report.unproved_gap = recovered_seal_gap::none;
        report.place = {};
        // What a restart collects is reserved before anything is read,
        // charged to the start's lease, so that none outgrows its charge; the
        // report's rows outlive the start and are maintenance's. A catalog
        // longer than one restart reads is refused here.
        if (catalog.size() > maximum_recovery_catalog)
            co_return output{
              runtime::failure(detail::path_error(errc::out_of_range))};
        const std::size_t bound = config_.decisions.decisions;
        const auto both = fitting::decision_tables_bytes(recovery_, bound);
        if (!both) co_return output{runtime::failure(both.error())};
        auto collected = recovery_.try_reserve(*both);
        if (!collected) co_return output{runtime::failure(collected.error())};
        auto listed = chunked_allocation_charge(
          recovery_, catalog.size(), sizeof(local_segment_descriptor));
        if (!listed) co_return output{runtime::failure(listed.error())};
        auto described = recovery_.try_reserve(*listed);
        if (!described) co_return output{runtime::failure(described.error())};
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
        // First, with nothing changed yet: a record older than its store is
        // refused, and what the WAL's directories hold is kept to retire once
        // the plan is ready.
        const auto wal_names = co_await find_wal_names(
          files_,
          ownership_,
          control_spec_,
          shard_,
          fields,
          recovery_,
          config_.merge.wal,
          work,
          report.place.wal);
        if (!wal_names) co_return output{runtime::failure(wal_names.error())};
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
          recovery_,
          config_.decisions,
          work,
          [&decided](const recovery_decision_record& value) {
              // Discovery delivers no more than the limit the table was
              // charged for.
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
        // In sequence order, as resume_from_checkpoint() looks them up.
        std::sort(
          decided.begin(),
          decided.end(),
          [](
            const recovery_decision_record& a,
            const recovery_decision_record& b) {
              return a.pin.sequence < b.pin.sequence;
          });
        auto found = co_await open_inventory(
          catalog,
          table_view<recovery_decision_record>{decided},
          work,
          report.place);
        if (!found) co_return output{runtime::failure(found.error())};
        // The durable checkpoint: each segment resumes at the higher of its
        // own pin and the checkpoint's.
        auto durable = co_await load_checkpoint(
          files_,
          ownership_,
          control_spec_,
          shard_,
          fields,
          metadata_,
          config_.metadata,
          work);
        if (!durable) {
            report.place.checkpoint = fields.checkpoint->sequence();
            co_return output{runtime::failure(durable.error())};
        }
        // Each pending seal decision on a device the start reads is carried
        // out now, from the durable cutoff; then the segments are found again.
        // One whose layout could not be proved stays sealing.
        {
            std::size_t pending = 0;
            for (const auto& entry : found->entries)
                if (entry.state == recovery_entry_state::sealing) ++pending;
            if (pending != 0) {
                try {
                    executed.reserve(executed.size() + pending);
                    unproved.reserve(pending);
                } catch (const std::bad_alloc&) {
                    co_return output{runtime::failure(
                      detail::path_error(errc::resource_exhausted))};
                }
                const auto from = *durable ? std::optional{(*durable)->end}
                                           : std::nullopt;
                for (std::size_t i = 0; i != found->entries.size(); ++i) {
                    const auto& entry = found->entries[i];
                    if (entry.state != recovery_entry_state::sealing) continue;
                    // A stop ends the start before the next decision.
                    if (
                      auto ready = co_await detail::path_checkpoint(work);
                      !ready)
                        co_return output{runtime::failure(ready.error())};
                    // One on a device set aside for an earlier one's failure
                    // waits for a later start.
                    if (is_aside(entry.device)) continue;
                    bool sealing = false;
                    std::optional<recovery_wal_place> wal;
                    auto carried = co_await execute_pending(
                      entry, catalog[i], fields, from, work, sealing, wal);
                    if (!carried) {
                        // A data device that cannot take the seal is set
                        // aside, its decision kept for a later start. A
                        // failure before the seal ran is the control
                        // record's, and one reading the WAL that device's:
                        // each fails the start.
                        if (
                          sealing && !wal
                          && sets_aside(
                            entry.device, carried.error(), *found, catalog)) {
                            if (
                              auto set = set_device_aside(
                                entry.device, carried.error());
                              !set)
                                co_return output{runtime::failure(set.error())};
                            continue;
                        }
                        if (wal)
                            report.place = {
                              std::nullopt, wal->wal, std::nullopt, wal->at};
                        else if (sealing)
                            report.place.segment = entry.history.segment;
                        co_return output{runtime::failure(carried.error())};
                    }
                    if (carried->unresolved == recovered_seal_gap::none) {
                        executed.push_back(static_cast<std::uint32_t>(i));
                        continue;
                    }
                    if (unproved.empty()) unproved_at = carried->at;
                    unproved.push_back(
                      {static_cast<std::uint32_t>(i), carried->unresolved});
                }
                std::sort(executed.begin(), executed.end());
                auto refound = co_await open_inventory(
                  catalog,
                  table_view<recovery_decision_record>{decided},
                  work,
                  report.place);
                if (!refound)
                    co_return output{runtime::failure(refound.error())};
                found = std::move(refound);
            }
        }
        report.executed = static_cast<std::uint32_t>(executed.size());
        restarted read{{}, {}, std::move(*found), {}, {}, {}, {}};
        // The decisions found outlive this reading in `read`: so does what
        // pays for them.
        read.tables.emplace(std::move(*collected));
        auto first_unproved = unproved.end();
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
            // Pushed in entry order, so sorted by index.
            if (entry.state == recovery_entry_state::sealing) {
                const auto at = std::lower_bound(
                  unproved.begin(),
                  unproved.end(),
                  static_cast<std::uint32_t>(i),
                  [](const auto& held, std::uint32_t index) {
                      return held.first < index;
                  });
                if (at != unproved.end() && at->first == i) {
                    row.gap = at->second;
                    if (first_unproved == unproved.end()) first_unproved = at;
                }
            }
            report.entries.push(row);
            if (auto ready = co_await detail::path_checkpoint(work); !ready)
                co_return output{runtime::failure(ready.error())};
        }
        std::optional<local_wal_cursor> cutoff;
        if (*durable) {
            const auto raised = resume_from_checkpoint(
              (*durable)->entries,
              read.inventory,
              table_view<recovery_decision_record>{decided},
              report.place.segment);
            if (!raised) {
                report.place.checkpoint = fields.checkpoint->sequence();
                co_return output{runtime::failure(raised.error())};
            }
            cutoff = (*durable)->end;
            read.durable = std::move(*durable);
        }
        if (auto ready = co_await detail::path_checkpoint(work); !ready)
            co_return output{runtime::failure(ready.error())};
        auto planner = recovery_planner::make(
          read.inventory.targets, recovery_);
        if (!planner) co_return output{runtime::failure(planner.error())};
        // What is left is the segments the merge walks: every other entry
        // was finished by the inventory.
        start_remaining_ = std::min(
          start_remaining_,
          static_cast<std::uint32_t>(read.inventory.targets.size()));
        // What the merge's tail walks can fill, written before publication.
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
          recovery_,
          config_.merge,
          work,
          restart_view{
            &*planner,
            &read.pins,
            &read.held,
            &recovery_,
            &*owner,
            &read.inventory,
            append_type::restorable_pins(config_.append),
            &start_remaining_},
          recovery_writes::rewrite,
          std::nullopt,
          &tails);
        if (!merged) {
            // A walk whose read failed the device it is on sets the device
            // aside, and the store is read again without it.
            report.place.wal = tails.wal_failure;
            if (tails.walk_failure) {
                const auto& placed
                  = read.inventory.targets[*tails.walk_failure];
                report.place.segment = placed.descriptor.segment;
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
        // stopped, in catalog order, and an unsealed one's R.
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
                  && report.stopped == recovery_plan_reason::none) {
                    report.stopped = plan.reason;
                    report.place = {
                      plan.segment, std::nullopt, std::nullopt, plan.at};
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
            const auto& wal = planner->wal();
            if (
              report.stopped == recovery_plan_reason::none
              && wal.action == recovery_plan_action::stop) {
                report.stopped = wal.reason;
                report.place = {
                  std::nullopt, wal.damaged_file, std::nullopt, wal.damage};
            }
        }
        for (const auto& entry : read.inventory.entries)
            if (entry.state == recovery_entry_state::prepared) {
                ++report.prepared;
                if (!entry.conflict) continue;
                if (
                  report.conflicts++ == 0
                  && report.stopped == recovery_plan_reason::none)
                    report.place.segment = entry.history.segment;
            }
        if (first_unproved != unproved.end()) {
            report.unproved_gap = first_unproved->second;
            if (
              report.stopped == recovery_plan_reason::none
              && report.conflicts == 0)
                report.place = {
                  read.inventory.entries[first_unproved->first].history.segment,
                  std::nullopt,
                  std::nullopt,
                  first_unproved == unproved.begin() ? unproved_at
                                                     : std::nullopt};
        }
        // A stopped scope, a seal decision to carry out first, or a conflict:
        // nothing is changed.
        if (!planner->ready() || report.sealing != 0 || report.conflicts != 0)
            co_return output{std::optional<restarted>{}};
        if (
          auto noted = note_found_sealed(catalog, read.inventory, report);
          !noted)
            co_return output{runtime::failure(noted.error())};
        // The plan lets the start change the store. First what no later
        // start reads is unlinked, with no directory sync, so the start can
        // stop or crash between any two: what a crash brings back is retired
        // by the next start. One of a catalog segment that could not be
        // unlinked is held again by the log this start makes.
        {
            table_view<local_checkpoint_entry> carried;
            if (read.durable)
                carried = table_view<local_checkpoint_entry>{
                  read.durable->entries};
            // What is kept stays in `decided`, in its order, for the log this
            // start makes to hold again.
            std::size_t kept = 0;
            for (std::size_t i = 0; i != decided.size(); ++i) {
                if (auto ready = co_await detail::path_checkpoint(work); !ready)
                    co_return output{runtime::failure(ready.error())};
                const auto& value = decided[i];
                const auto listed = read.inventory.find(value.value.segment);
                if (!recovery_decision_retired(
                      value,
                      listed ? &read.inventory.entries[*listed] : nullptr,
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
          wal_configuration(),
          wal_start_intent::recovered_head);
        if (!writer) co_return output{runtime::failure(writer.error())};
        writer_ = std::move(*writer);
        // What a checkpoint reclaimed and a crash brought back, what a
        // rotation a crash cut short had named, and the WAL's spares: taken in
        // before the recovered head is closed with a successor, which is made
        // of a spare. A chain longer than the writer can name is refused
        // below, before anything of it is removed.
        if (planner->wal().chain.files() == planner->wal().chain_files) {
            auto retired = co_await retire_wal_names(
              files_,
              ownership_,
              control_spec_,
              shard_,
              *control_,
              planner->wal().chain,
              *wal_names,
              work,
              writer_->spares(),
              config_.wal.capacity_bytes);
            if (!retired) co_return output{runtime::failure(retired.error())};
        }
        // What a recovered segment's writer is made with names an object of
        // its own, as a created segment's does.
        auto recovering = config_.writer;
        {
            const auto reserved = co_await ids_->allocate_object(work);
            if (!reserved) co_return output{runtime::failure(reserved.error())};
            recovering.retry_object = *reserved;
        }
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
          recovery_,
          recovering,
          config_.publications,
          *writer_,
          config_.policy,
          work_abort_);
        if (!published) co_return output{runtime::failure(published.error())};
        if (!published->complete) {
            // Segments whose fresh flush or recovering publication failed.
            // When each failed for a data device the start may set aside,
            // those devices are set aside and the store is read again
            // without them; any other failure fails the start.
            std::vector<engine_device_aside> failing;
            std::array<device_store_id, maximum_local_devices> leaving{};
            std::optional<runtime::operation_error> first;
            // The segment `first` is of, unless it is the WAL's.
            std::optional<segment_context> refused;
            bool aside = true;
            try {
                for (const auto& outcome : published->segments) {
                    if (outcome.published || !outcome.failure) continue;
                    if (outcome.wal_failed) {
                        first = *outcome.failure;
                        refused.reset();
                        aside = false;
                        break;
                    }
                    if (!first) {
                        first = *outcome.failure;
                        refused = outcome.segment;
                    }
                    const auto listed = read.inventory.find(outcome.segment);
                    const recovery_entry* on
                      = listed
                            && read.inventory.entries[*listed].state
                                 == recovery_entry_state::target
                          ? &read.inventory.entries[*listed]
                          : nullptr;
                    if (
                      !on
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
                        [&on](const engine_device_aside& at) {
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
            if (!aside) {
                report.place.segment = refused;
                co_return output{runtime::failure(*first)};
            }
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

    // After the table exists: the removals a restart found go on, and every
    // unsealed segment is taken in as recovered, at once or as a place
    // frees; never removed for want of a place. A step that fails is the
    // start's failure.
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
                // it is, or the next start would read it as lost.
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
    // Whether resume() takes the segment `listed` names in as recovering.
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
    // device. Each is told to whoever composes the process: a segment's before
    // its device's verdict, which the devices sink hears, so whoever acts on
    // the device first knows the segment that met it.
    //
    // The device that holds the control record and the WAL is one failure
    // domain with the data it holds: a segment's failure that fails that
    // device (fails_device()) fails what the shard makes durable there,
    // as the WAL's would: a device that failed an I/O is trusted for no
    // later proof.
    void failed_storage(const local_storage_failure& failure) noexcept {
        switch (failure.path) {
        case local_storage_path::wal:
        case local_storage_path::control:
        case local_storage_path::journal:
        case local_storage_path::internal:
            if (!failed_.failed()) failed_ = failure.failure;
            break;
        case local_storage_path::segment: {
            // The segment's own failure first: its device's then fails the
            // segments beside it. One of no family an operation expects ends
            // what the shard can do.
            if (table_ && failure.segment)
                if (
                  table_->fail(*failure.segment, failure.failure)
                    == segment_failure_kind::internal
                  && !failed_.failed())
                    failed_ = failure.failure;
            const auto& why = failure.failure.error();
            if (
              why && failure.device
              && *failure.device == control_spec_.owner.device()
              && fails_device(*why) && !failed_.failed())
                failed_ = failure.failure;
            if (failures_) failures_(failure);
            if (why && failure.device && placement_)
                placement_->failed(*failure.device, *why);
            return;
        }
        case local_storage_path::damage:
            break;
        }
        if (failures_) failures_(failure);
    }

    // Closes whatever is open, in the order a stop takes: no step is
    // skipped for the failure of one before it, and the first is returned.
    seastar::future<runtime::first_failure> closed() {
        runtime::first_failure kept;
        work_abort_.request_abort();
        if (placement_) placement_->release_waiters();
        if (remaking_) {
            auto remade = std::move(*remaking_);
            remaking_.reset();
            co_await std::move(remade);
        }
        if (table_) co_await joined(kept, table_->close());
        if (checkpoint_) {
            // An ordinary checkpoint at the WAL's durable end, written even
            // when the cutoff stands still, so that the durable table names no
            // sealed segment. One that cannot be taken is no failure of the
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
        aside_segments_ = {};
        aside_held_.reset();
        if (commit_) co_await joined(kept, commit_->close());
        commit_.reset();
        if (writer_) co_await joined(kept, writer_->close());
        writer_.reset();
        // The table, above, and the WAL were lent them.
        zeros_ = {};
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
    device_latch_ptr control_latch_;
    const local_device_spec& control_spec_;
    std::span<const engine_unread_device> unread_;
    // The store's devices: those above, and each unread one whose identity is
    // known (take_unread()).
    std::vector<local_device_spec> store_devices_;
    std::uint32_t shard_;
    workload_budget& appends_;
    workload_budget& readers_;
    workload_budget& metadata_;
    workload_budget& maintenance_;
    workload_budget& recovery_;
    local_engine_config config_;
    engine_state state_{engine_state::constructed};
    // See start_remaining().
    std::uint32_t start_remaining_{0};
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
    device_sink devices_told_;
    sparse_index_residency residency_;
    sparse_index_rebuild_limit rebuilds_;
    std::unique_ptr<control_type> control_;
    std::unique_ptr<allocator_type> ids_;
    zero_chunk_ptr zeros_;
    std::unique_ptr<wal_type> writer_;
    std::unique_ptr<wal_group_commit> commit_;
    std::unique_ptr<append_type> append_;
    std::unique_ptr<checkpoint_type> checkpoint_;
    std::unique_ptr<page_cache> cache_;
    std::unique_ptr<device_table> placement_;
    std::unique_ptr<recovery_decision_log<Backend, Owner>> decisions_;
    std::unique_ptr<table_type> table_;
    // A remake a sample with room started (space_sampled()), joined at stop,
    // and the shortfall the last sample was told.
    std::optional<seastar::future<>> remaking_;
    byte_count shortfall_asked_{};
    std::optional<seastar::shared_promise<runtime::result<void>>> stopping_;
    // The data devices a restart set aside, each with what failed it there,
    // and the segments on them.
    std::vector<local_device_spec> healthy_;
    std::vector<engine_device_aside> aside_;
    std::optional<workload_reservation> aside_held_;
    fragment_table<engine_aside_segment> aside_segments_;
};

} // namespace kwaque::storage
