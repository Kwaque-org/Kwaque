#pragma once

#include "src/base/error.h"
#include "src/base/invariant.h"
#include "src/base/logging.h"
#include "src/base/units.h"
#include "src/broker/journal_pressure.h"
#include "src/broker/metadata_start.h"
#include "src/broker/pressure_episodes.h"
#include "src/broker/start_verdict.h"
#include "src/bytes/fragmented_buffer.h"
#include "src/codec/cooperative.h"
#include "src/codec/limits.h"
#include "src/metadata/commands.h"
#include "src/metadata/group_machine.h"
#include "src/metadata/metrics.h"
#include "src/metadata/objects.h"
#include "src/model/identity.h"
#include "src/model/identity_mint.h"
#include "src/raft/group_log.h"
#include "src/raft/group_snapshots.h"
#include "src/raft/journal.h"
#include "src/raft/journal_creation.h"
#include "src/raft/journal_directory.h"
#include "src/raft/journal_files.h"
#include "src/raft/journal_reclaim.h"
#include "src/raft/journal_recovery.h"
#include "src/raft/journal_types.h"
#include "src/raft/single_voter.h"
#include "src/raft/snapshot_source.h"
#include "src/runtime/deadlines.h"
#include "src/runtime/error.h"
#include "src/runtime/file.h"
#include "src/runtime/file_error.h"
#include "src/runtime/first_failure.h"
#include "src/runtime/gcra.h"
#include "src/runtime/shard_affinity.h"
#include "src/runtime/time.h"
#include "src/storage/device_latch.h"
#include "src/storage/local_paths.h"
#include "src/storage/local_types.h"
#include "src/storage/workload_budget.h"
#include "src/storage/zero_fill.h"

#include <seastar/core/abort_source.hh>
#include <seastar/core/coroutine.hh>
#include <seastar/core/future.hh>
#include <seastar/core/scheduling.hh>
#include <seastar/util/noncopyable_function.hh>

#include <algorithm>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <exception>
#include <memory>
#include <new>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <utility>

namespace kwaque::broker {

// Warnings of slow writes of the journal, one in this long.
inline constexpr std::chrono::seconds slow_write_quiet{10};

// One shard's metadata: its journal, the state of its groups that the journal's
// commands make, and what writes their snapshots and gives the journal's room
// back.
//
// A start reads the journal first and changes nothing, so that every shard is
// judged before any goes on: read(), and once every shard's is done, serve().
// An initialization makes, between them, the journal of each shard that has
// none: create().
template<runtime::file_system_backend Files>
class shard_metadata final : public runtime::shard_affine {
public:
    using driver = raft::single_voter<metadata::group_machine>;

    struct providers final {
        Files* files;
        // The control device's root, and the journal's directory below it.
        runtime::file_path root, directory;
        // The control device's store and this shard.
        storage::local_store_context owner;
        std::uint32_t shards;
        raft::journal_config config;
        storage::workload_budget* budget;
        // Shared with the engine's owners on the device.
        storage::device_latch_ptr latch;
        // Of the commit path; the rest runs in the budget's.
        seastar::scheduling_group commits;
        runtime::deadlines_handle deadlines;
        metadata::group_machine::clock wall_clock;
        // Fills in what no other identity has.
        seastar::noncopyable_function<void(
          std::span<std::uint8_t, model::command_id::width>) noexcept>
          entropy;
        // Whether a start ever ran on the shard's store: its control record
        // then names the WAL's head.
        seastar::noncopyable_function<seastar::future<runtime::result<bool>>(
          codec::cooperative_work&)>
          started_before;
        // Told the first failure that the journal cannot go on after.
        seastar::noncopyable_function<void(
          const runtime::first_failure&) noexcept>
          failed;
        // Where the ceiling is held against readiness; outlives this.
        const readiness_hook* readiness;
        readiness_devices control;
    };

    explicit shard_metadata(providers with)
      : with_(std::move(with))
      , of_{with_.owner.cluster(), with_.owner.broker(), with_.owner.shard(), with_.shards, with_.config.ring_size}
      , machine_(with_.wall_clock)
      , pressure_(
          with_.readiness,
          with_.deadlines,
          of_.shard,
          with_.control,
          [this] { return holds_back(); }) {}
    shard_metadata(const shard_metadata&) = delete;
    shard_metadata& operator=(const shard_metadata&) = delete;
    shard_metadata(shard_metadata&&) = delete;
    shard_metadata& operator=(shard_metadata&&) = delete;
    // Closed.
    ~shard_metadata() {
        KWAQUE_INVARIANT(
          invariant_id{"KQ-SHARD-METADATA-CLOSED"},
          !found_ && !log_,
          "a shard's metadata was destroyed before its close ended");
    }

    // Reads the journal and gives its commands to the machine. Changes nothing.
    // Damage is refused only as a second read finds it too. A shard where no
    // file begins as a journal's does, on whose store no start ever ran, is an
    // initialization that did not end, whatever its files hold: unmade() then
    // says so beside the refusal.
    [[nodiscard]] seastar::future<std::optional<metadata_refusal>> read() {
        assert_current();
        for (bool again = false;; again = true) {
            auto refused = co_await read_once_or_refuse();
            if (
              !refused || again
              || refused->verdict.action != start_action::damage)
                co_return refused;
            log::broker().warn(
              "metadata journal is read once more: {}", refused->text);
        }
    }
    [[nodiscard]] bool unmade() const noexcept { return unmade_; }
    // What the files hold that such a one left, and that making the journal
    // gives back first.
    [[nodiscard]] byte_count left_by_unmade() const noexcept { return left_; }

    // Makes the journal of a shard that has none, with the groups that are its
    // own. Cut short, it is as if it had not begun.
    [[nodiscard]] seastar::future<std::optional<metadata_refusal>> create() {
        assert_current();
        const auto began = now();
        codec::cooperative_work work{codec::limits::defaults(), stop_};
        const auto made = co_await storage::detail::settled(
          [&] { return make_journal(work); });
        if (!made) co_return refusal(made.error());
        log::broker().info(
          "metadata_journal_made shard={} groups={} files={} bytes={} "
          "duration_ms={}",
          of_.shard,
          groups_of(of_).size(),
          with_.config.files,
          std::uint64_t{with_.config.files} * with_.config.file_bytes.value(),
          since(began));
        unmade_ = false;
        co_return std::nullopt;
    }

    // Repairs what a crash left of the journal that read() found sound, and
    // goes on from it: commands are taken from here on.
    [[nodiscard]] seastar::future<std::optional<metadata_refusal>> serve() {
        assert_current();
        codec::cooperative_work work{codec::limits::defaults(), stop_};
        const auto served = co_await storage::detail::settled(
          [&] { return go_on(work); });
        if (!served) co_return refusal(served.error());
        co_return std::nullopt;
    }

    // Ends what read(), create() or serve() does at its next step. A journal
    // that serves goes on: what stops after this may still need it.
    void request_abort() noexcept {
        assert_current();
        stop_.request_abort();
    }

    // Whoever proposes stopped before. The snapshot that is being written is
    // given up and its files unlinked; every command accepted is written,
    // applied and answered, and then a footer says how far the journal is
    // durable. Answers its first failure.
    [[nodiscard]] seastar::future<runtime::result<void>> close() {
        assert_current();
        if (!stop_.abort_requested()) stop_.request_abort();
        pressure_.stop();
        if (snapshots_) co_await snapshots_->close();
        if (reclaimer_) co_await reclaimer_->stop();
        reclaimer_.reset();
        runtime::result<void> ended;
        if (driver_)
            ended = co_await driver_->close();
        else if (log_)
            ended = co_await log_->close();
        snapshots_.reset();
        driver_.reset();
        log_.reset();
        co_await forget();
        co_return ended;
    }

    // What the next snapshot may take of the control device.
    [[nodiscard]] byte_count owed() const noexcept {
        return driver_ ? driver_->largest_state() : byte_count{};
    }
    // What its metrics say now; nothing before it serves.
    [[nodiscard]] metadata::journal_metric_values metrics() const noexcept {
        if (!log_ || !snapshots_) return {.damaged_spans = damaged_spans_};
        const auto& of = log_->statistics();
        return {
          .writes = of.writes,
          .records = of.records,
          .bytes = of.written_bytes,
          .write_microseconds = of.write_nanoseconds / 1000,
          .files = log_->files_in_use(),
          .damaged_spans = damaged_spans_,
          .snapshots = snapshots_->statistics().marked,
          .snapshot_bytes = snapshots_->statistics().bytes};
    }
    // The commands that wait to be taken.
    [[nodiscard]] std::uint64_t waiting() const noexcept {
        return log_ ? log_->waiting() : 0;
    }
    // While it serves.
    [[nodiscard]] raft::journal* log() noexcept { return log_.get(); }
    [[nodiscard]] driver* groups() noexcept {
        return driver_ ? &*driver_ : nullptr;
    }
    [[nodiscard]] const metadata::group_machine& machine() const noexcept {
        return machine_;
    }
    [[nodiscard]] raft::group_snapshots<Files>* snapshots() noexcept {
        return snapshots_ ? &*snapshots_ : nullptr;
    }

private:
    // As model::mint_object_id() draws from it.
    struct entropy_source final {
        shard_metadata& of;
        void
        fill(std::span<std::uint8_t, model::command_id::width> into) noexcept {
            of.with_.entropy(into);
        }
    };
    template<typename Id>
    [[nodiscard]] Id mint() noexcept {
        entropy_source from{*this};
        return model::mint_object_id<Id>(from);
    }

    [[nodiscard]] runtime::monotonic_time now() const noexcept {
        return with_.deadlines.now();
    }
    [[nodiscard]] std::uint64_t
    since(runtime::monotonic_time began) const noexcept {
        return (now().nanoseconds() - began.nanoseconds()) / 1'000'000;
    }

    // Throws where the stop ended it: that is no refusal.
    [[nodiscard]] metadata_refusal refusal(
      const runtime::operation_error& why,
      std::string_view more = {},
      start_call at = start_call::journal) const {
        stop_.check();
        auto refused = refused_metadata(
          of_,
          start_error_action(why, at),
          with_.directory,
          place_text(why)
            + (more.empty() ? error_text(why) : std::string{more}));
        refused.error = why;
        return refused;
    }

    [[nodiscard]] raft::journal_reading reading() const {
        return {with_.owner, with_.config, true};
    }
    void open_directory() {
        directory_.emplace(
          *with_.files, with_.root, with_.directory, with_.latch, reading());
    }
    // Closes what a read left open.
    seastar::future<> forget() noexcept {
        if (found_) co_await found_->close();
        found_.reset();
        directory_.reset();
    }

    seastar::future<std::optional<metadata_refusal>> read_once() {
        co_await forget();
        unmade_ = false;
        machine_ = metadata::group_machine{with_.wall_clock};
        codec::cooperative_work work{codec::limits::defaults(), stop_};
        const auto began = now();
        open_directory();
        auto opened = co_await directory_->open(*with_.budget, work);
        if (!opened) {
            if (opened.error().code() == errc::not_found)
                co_return co_await without_a_journal(work);
            if (const auto& name = directory_->unknown())
                co_return refusal(
                  opened.error(),
                  std::string{name->value()}
                    + " is no name that this build gives a file there");
            if (const auto least = directory_->least_files())
                co_return refusal(
                  opened.error(),
                  "the journal needs metadata.journal_retained_files to be "
                    + std::to_string(least)
                    + " or more, as many as are in use and two besides");
            co_return refusal(opened.error(), short_of_memory(opened.error()));
        }
        auto replay = driver::replaying(machine_, directory_->reader());
        auto read = co_await raft::read_journal(
          std::move(*opened), reading(), *with_.budget, &replay, work);
        if (!read)
            co_return refusal(read.error(), short_of_memory(read.error()));
        found_ = std::move(*read);
        const auto& report = found_->report();
        if (!report.begun) co_return co_await without_a_journal(work);
        if (
          auto refused = judge_metadata(
            *found_, machine_, of_, with_.directory))
            co_return refused;
        damaged_spans_ = report.damages;
        tell_read(report, since(began));
        co_return std::nullopt;
    }
    // A start can only be refused for memory where it is given less than it
    // had.
    [[nodiscard]] static std::string_view
    short_of_memory(const runtime::operation_error& why) noexcept {
        return start_error_action(why, start_call::journal).reason
                   == start_reason::budget
                 ? "the shard's metadata holds more than the memory it is "
                   "given now; start with the metadata settings and the memory "
                   "that it last ran with"
                 : std::string_view{};
    }
    // Memory refused to the read is a refusal too.
    seastar::future<std::optional<metadata_refusal>> read_once_or_refuse() {
        try {
            co_return co_await read_once();
        } catch (const std::bad_alloc&) {
        }
        co_return refusal(
          storage::detail::path_error(errc::resource_exhausted));
    }
    seastar::future<std::optional<metadata_refusal>>
    without_a_journal(codec::cooperative_work& work) {
        const auto before = co_await with_.started_before(work);
        if (!before)
            co_return refusal(
              before.error(),
              "the shard's control record, which says whether a start ever "
              "ran, "
              "did not read: "
                + error_text(before.error()),
              start_call::contents);
        const bool garbled = found_
                             && found_->report().verdict
                                  != raft::journal_verdict::unmade;
        if (*before && garbled)
            co_return judge_metadata(*found_, machine_, of_, with_.directory);
        if (*before)
            co_return refusal(
              storage::detail::path_error(errc::not_found),
              "the shard's store was started on and its metadata journal is "
              "not there");
        left_ = {};
        if (found_) {
            const auto held = co_await directory_->holds(work);
            if (!held) co_return refusal(held.error());
            left_ = *held;
        }
        unmade_ = true;
        co_return refused_metadata(
          of_,
          {start_action::not_configured,
           start_reason::unfinished_initialization},
          with_.directory,
          "the store's initialization did not end; run it again with "
          "--initialize-store");
    }
    void
    tell_read(const raft::journal_report& report, std::uint64_t took_ms) const {
        const auto& head = report.files.back();
        log::broker().info(
          "metadata_journal_read shard={} files={} bytes={} records={} "
          "groups={} snapshots={} damaged_spans={} start_number={} head={} "
          "head_end={} duration_ms={}",
          of_.shard,
          report.files.size(),
          report.bytes,
          report.records,
          report.groups.size(),
          report.snapshots,
          report.damages,
          report.start_number,
          raft::journal_file_name(head.number).value(),
          head.content_end.value(),
          took_ms);
        if (report.damages != 0)
            log::broker().warn(
              "metadata journal damage that no group needs shard={} spans={} "
              "first: {}",
              of_.shard,
              report.damages,
              to_text(report.damage.front()));
        // The start writes over it: only an inspection before it can tell more.
        if (report.tail != raft::journal_tail::unwritten)
            log::broker().warn(
              "metadata journal tail {} shard={} file={} position={} end={}: "
              "nothing after it proves it durable, and it is written over{}",
              report.tail == raft::journal_tail::torn ? "cut short" : "damaged",
              of_.shard,
              raft::journal_file_name(head.number).value(),
              head.content_end.value(),
              report.tail_end.value(),
              report.tail == raft::journal_tail::torn
                ? ""
                : "; a command of the last second may have been in it");
    }

    [[nodiscard]] raft::journal::providers journal_providers() {
        return {
          .budget = with_.budget,
          .owner = with_.owner,
          .latch = with_.latch,
          .commits = with_.commits,
          .deadlines = with_.deadlines,
          .zeros = zeros_,
          .mint =
            [this]() noexcept { return mint<raft::journal_incarnation_id>(); },
          .failed =
            [this](const runtime::first_failure& why) noexcept { fail(why); },
          .held_back =
            [this](bool held) noexcept { pressure_.held_back(held); },
          .slow_write =
            [this](runtime::monotonic_duration took) noexcept {
                tell_slow_write(took);
            }};
    }
    void fail(const runtime::first_failure& why) noexcept { with_.failed(why); }

    // The zeros that files are made of, and the most of them that one write
    // takes in a piece.
    runtime::result<byte_count> zeros() {
        if (!zeros_) {
            auto made = storage::zero_chunk::make(*with_.budget);
            if (!made) return runtime::failure(made.error());
            zeros_ = std::move(*made);
        }
        return storage::largest_chargeable(
          *with_.budget, with_.config.alignment.bytes());
    }

    seastar::future<runtime::result<void>>
    make_journal(codec::cooperative_work& work) {
        co_await forget();
        // A store may have lost the directory itself, which its own
        // initialization then found whole.
        if (
          auto there = co_await with_.files->create_directories(
            with_.directory);
          !there)
            co_return there;
        if (
          auto named = co_await with_.files->sync_directory(
            storage::local_parent_path(with_.directory));
          !named)
            co_return named;
        const auto piece = zeros();
        if (!piece) co_return runtime::failure(piece.error());
        open_directory();
        auto opened = co_await directory_->open(*with_.budget, work);
        if (!opened) co_return runtime::failure(opened.error());
        if (auto closed = co_await raft::close_files(*opened); !closed)
            co_return closed;
        const auto groups = groups_of(of_);
        // What ends the making is its answer, not the end of the process.
        auto with = journal_providers();
        with.failed = {};
        co_return co_await raft::create_journal(
          *directory_,
          std::move(with),
          {.ids = groups,
           .mint =
             [this]() noexcept { return mint<raft::replica_incarnation_id>(); },
           .first_command =
             [this](raft::group_id id) { return bootstrap(id); }},
          *piece,
          work);
    }
    [[nodiscard]] runtime::result<bytes::fragmented_buffer>
    bootstrap(raft::group_id id) {
        metadata::command first{
          .id = mint<model::command_id>(),
          .proposed_at = std::max(with_.wall_clock(), runtime::wall_time{1}),
          .body = {}};
        if (id.kind == raft::group_kind::vnode) {
            metadata::vnode_bootstrap vnode{
              id.number, {of_.cluster, of_.ring_size, std::nullopt}};
            if (id.number == 0)
                vnode.identity.default_tenant = mint<model::tenant_id>();
            first.body = vnode;
        } else {
            first.body = metadata::catalog_bootstrap{
              id.number, {of_.cluster, of_.broker, of_.shards}};
        }
        auto encoded = metadata::encode_command(first);
        if (!encoded)
            return runtime::failure(
              runtime::operation_error{
                encoded.error().code(), runtime::operation_kind::journal});
        return std::move(*encoded);
    }

    seastar::future<runtime::result<void>>
    go_on(codec::cooperative_work& work) {
        const auto began = now();
        const auto piece = zeros();
        if (!piece) co_return runtime::failure(piece.error());
        auto& state = found_->state();
        if (
          auto repaired = co_await directory_->repair(*found_, *zeros_, work);
          !repaired)
            co_return repaired;
        // Only now are the markers durable that say which files are named.
        const auto swept = co_await directory_->sweep(state, work);
        if (!swept) co_return runtime::failure(swept.error());
        const auto held = state.files.size();
        const auto missing = co_await directory_->fit(
          state, *zeros_, *piece, work);
        if (!missing) co_return runtime::failure(missing.error());
        tell_files(held, state.files.size(), *missing, *swept);
        // With fewer, a command could wait for a file that nothing gives back.
        if (state.files.size() < raft::journal_files_min)
            co_return runtime::failure(*directory_->refusal());
        found_->release();
        directory_->release();
        auto made = raft::journal::make(
          journal_providers(), with_.config, state);
        if (!made) co_return runtime::failure(made.error());
        log_ = std::move(*made);
        co_await forget();
        if (auto started = co_await log_->start(); !started) co_return started;
        driver_.emplace(machine_, *log_, of_.broker, with_.commits);
        if (auto taken = driver_->start(); !taken) co_return taken;
        snapshots_.emplace(
          *with_.files,
          with_.root,
          with_.directory,
          *log_,
          typename raft::group_snapshots<Files>::providers{
            .budget = with_.budget,
            .owner = with_.owner,
            .latch = with_.latch,
            .take =
              [this](
                raft::group_log_ptr group,
                raft::log_index above,
                seastar::abort_source& stop) {
                  return driver_->take(std::move(group), above, stop);
              },
            .failed =
              [this](const runtime::first_failure& why) noexcept {
                  fail(why);
              }});
        reclaimer_.emplace(
          *log_,
          raft::journal_reclaimer::providers{
            .budget = with_.budget,
            .snapshot =
              [this](raft::group_log_ptr group) {
                  return snapshot(std::move(group));
              },
            .failed =
              [this](const runtime::first_failure& why) noexcept { fail(why); },
            .unread =
              [this](
                const raft::group_log& group,
                const runtime::operation_error& why) noexcept {
                  tell_unread(group, why);
              }});
        // Room is given back once the machine has all that the journal held.
        reclaimer_->start();
        log::broker().info(
          "metadata_journal_start shard={} start_number={} groups={} "
          "files={} files_in_use={} duration_ms={}",
          of_.shard,
          log_->start_number(),
          log_->groups().size(),
          log_->files_in_use() + log_->files_free(),
          log_->files_in_use(),
          since(began));
        co_return runtime::result<void>{};
    }
    void tell_files(
      std::size_t before,
      std::size_t after,
      std::uint32_t missing,
      std::uint32_t unswept) const {
        if (after > before)
            log::broker().warn(
              "metadata journal files made shard={} files={}: {} of the {} "
              "that "
              "metadata.journal_retained_files asks for were there",
              of_.shard,
              after - before,
              before,
              with_.config.files);
        if (missing != 0)
            log::broker().warn(
              "metadata journal files not made shard={} files={} error={}: a "
              "later start makes them",
              of_.shard,
              missing,
              cause_text(*directory_->refusal()));
        if (unswept != 0)
            log::broker().warn(
              "metadata snapshot files not removed shard={} files={}: a later "
              "start removes them",
              of_.shard,
              unswept);
    }

    seastar::future<raft::snapshot_end> snapshot(raft::group_log_ptr group) {
        const auto began = now();
        const auto bytes = snapshots_->statistics().bytes;
        const auto ended = co_await snapshots_->write(group);
        if (ended == raft::snapshot_end::marked)
            log::broker().info(
              "metadata_snapshot shard={} group=\"{}\" last_index={} bytes={} "
              "duration_ms={}",
              of_.shard,
              to_text(group->id()),
              group->snapshot()->snapshot.last_index.value(),
              snapshots_->statistics().bytes - bytes,
              since(began));
        // It is asked for again until there is room: once for all of those.
        const bool refused = ended == raft::snapshot_end::refused;
        if (refused && !std::exchange(refusal_told_, true)) {
            const auto& why = *snapshots_->refusal();
            log::broker().warn(
              "metadata snapshot refused shard={} group=\"{}\" cause=\"{}\"",
              of_.shard,
              to_text(why.group),
              cause_text(why.why));
        }
        if (ended == raft::snapshot_end::marked) refusal_told_ = false;
        if (
          const auto left = snapshots_->statistics().left; left != left_files_)
            log::broker().warn(
              "metadata snapshot files not removed shard={} files={}: a later "
              "start removes them",
              of_.shard,
              left - std::exchange(left_files_, left));
        co_return ended;
    }
    void tell_slow_write(runtime::monotonic_duration took) noexcept {
        if (!slow_writes_
               .try_take(now(), runtime::duration_of(slow_write_quiet), 1)
               .granted) {
            ++slow_writes_untold_;
            return;
        }
        log::broker().warn(
          "metadata journal write slow shard={} duration_ms={} "
          "suppressed={}",
          of_.shard,
          took.nanoseconds() / 1'000'000,
          std::exchange(slow_writes_untold_, 0));
    }
    void tell_unread(
      const raft::group_log& group,
      const runtime::operation_error& why) noexcept {
        try {
            log::broker().warn(
              "metadata journal record not read back shard={} group=\"{}\" "
              "error=\"{}\": the group is snapshotted instead; check the "
              "device",
              of_.shard,
              to_text(group.id()),
              cause_text(why));
        } catch (const std::bad_alloc&) {
            // The line had no room.
        }
    }
    // What the ceiling's line says beside the shard.
    [[nodiscard]] std::string holds_back() const {
        if (!log_) return {};
        const auto short_of = log_->short_of();
        std::string text
          = " files=" + std::to_string(log_->files_in_use()) + '/'
            + std::to_string(with_.config.files) + " short_of=\""
            + (short_of.oldest_file ? "files" : "")
            + (short_of.oldest_file && short_of.histories ? " " : "")
            + (short_of.histories ? "memory" : "") + '"';
        bool found = false;
        log_->each_group([&](const raft::group_log_ptr& group) {
            if (found || !log_->holds_oldest(*group)) return;
            found = true;
            text += " oldest_file_held_by=\"" + to_text(group->id()) + '"';
        });
        if (snapshots_ && snapshots_->refusal()) {
            const auto& last = *snapshots_->refusal();
            text += " snapshot_refused=\"" + to_text(last.group) + ": "
                    + cause_text(last.why) + '"';
        }
        return text;
    }

    providers with_;
    metadata_shard of_;
    seastar::abort_source stop_;
    metadata::group_machine machine_;
    journal_pressure pressure_;
    std::optional<raft::journal_directory<Files>> directory_;
    std::unique_ptr<raft::recovered_journal> found_;
    bool unmade_{false};
    byte_count left_;
    storage::zero_chunk_ptr zeros_;
    std::unique_ptr<raft::journal> log_;
    std::optional<driver> driver_;
    std::optional<raft::group_snapshots<Files>> snapshots_;
    std::optional<raft::journal_reclaimer> reclaimer_;
    std::uint64_t damaged_spans_{0};
    runtime::gcra slow_writes_;
    std::uint64_t slow_writes_untold_{0};
    bool refusal_told_{false};
    // Files of superseded snapshots that stay, as they were last told.
    std::uint64_t left_files_{0};
};

} // namespace kwaque::broker
