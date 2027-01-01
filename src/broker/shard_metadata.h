#pragma once

#include "src/base/error.h"
#include "src/base/invariant.h"
#include "src/base/logging.h"
#include "src/base/units.h"
#include "src/broker/journal_pressure.h"
#include "src/broker/metadata_event.h"
#include "src/broker/metadata_start.h"
#include "src/broker/pressure_episodes.h"
#include "src/broker/start_verdict.h"
#include "src/bytes/fragmented_buffer.h"
#include "src/codec/cooperative.h"
#include "src/codec/limits.h"
#include "src/metadata/apply.h"
#include "src/metadata/capacity.h"
#include "src/metadata/commands.h"
#include "src/metadata/group_machine.h"
#include "src/metadata/metrics.h"
#include "src/metadata/objects.h"
#include "src/metadata/producer_expiry.h"
#include "src/metadata/proposer.h"
#include "src/metadata/service.h"
#include "src/metadata/state_account.h"
#include "src/model/identity.h"
#include "src/model/identity_mint.h"
#include "src/model/served_time.h"
#include "src/model/topic_policy.h"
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
#include "src/runtime/deadline_wheel.h"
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
#include <variant>
#include <vector>

namespace kwaque::broker {

// Warnings of slow writes of the journal, one in this long.
inline constexpr std::chrono::seconds slow_write_quiet{10};
// And of commands that were refused for want of memory.
inline constexpr std::chrono::seconds exhausted_quiet{10};

// A shard's time is as old after a start as the last command that its journal
// holds. One that nobody asked for commands makes one of its own after this
// long, so that about this much is lost with the process at the most, but where
// the journal has no room for it. A broker that keeps ending sooner than this
// would never let anything grow old.
inline constexpr std::chrono::minutes tick_after{5};
// And as it stops, where more than this would be lost.
inline constexpr std::chrono::seconds tick_at_stop_after{1};

// One shard's metadata: its journal, the state of its groups that the journal's
// commands make, and what writes their snapshots and gives the journal's room
// back.
//
// A start reads the journal first and changes nothing, so that every shard is
// judged before any goes on: read(), and once every shard's is done, serve().
// An initialization makes, between them, the journal of each shard that has
// none: create().
template<runtime::file_system_backend Files, typename Shards>
class shard_metadata final : public runtime::shard_affine {
public:
    using driver = metadata::proposer::driver;
    using service = metadata::service<Shards>;

    struct providers final {
        Files* files;
        // The control device's root, and the journal's directory below it.
        runtime::file_path root, directory;
        // The control device's store and this shard.
        storage::local_store_context owner;
        std::uint32_t shards;
        // That the shards' storage takes.
        byte_count maximum_batch;
        raft::journal_config config;
        storage::workload_budget* budget;
        // The state's: taken whole, for as long as this lives.
        storage::workload_budget* state;
        // Whether the shard has little memory left, all of it counted: the read
        // of a journal ends then, before the allocator ends the process.
        bool (*low_on_memory)() noexcept;
        // Shared with the engine's owners on the device.
        storage::device_latch_ptr latch;
        // Of the commit path; the rest runs in the budget's.
        seastar::scheduling_group commits;
        runtime::deadlines_handle deadlines;
        // For people: no rule of the metadata reads it.
        runtime::wall_time (*wall_clock)() noexcept;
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
        // Told of each command that decided something, once it was applied, and
        // of the producers that a pass removed.
        decision_hook decided;
        // Told of each that changed a topic, the same way.
        command_hook commanded;
        // How long a producer is kept that is not used, and which are, asked
        // of every shard; nobody to ask is that none is.
        runtime::monotonic_duration producer_expiration;
        metadata::producer_expiry::asking producers_used;
        // Where the ceiling is held against readiness; outlives this.
        const readiness_hook* readiness;
        readiness_devices control;
        // How the shards' metadata calls each other. The first two outlive
        // every shard's.
        Shards* calls;
        const typename service::peers* others;
        metadata::service_groups groups;
        seastar::scheduling_group runs;
        // Of a topic whose creator names nothing, and what an empty segment of
        // so many bytes takes on this storage.
        model::topic_policy topic_defaults;
        seastar::noncopyable_function<byte_count(byte_count segment)>
          empty_segment_takes;
    };

    explicit shard_metadata(providers with)
      : with_(std::move(with))
      , of_{with_.owner.cluster(), with_.owner.broker(), with_.owner.shard(), with_.shards, with_.config.ring_size, with_.maximum_batch}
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
    // Of what read() found. A start on more than fits is its caller's to
    // refuse, before any shard goes on.
    [[nodiscard]] metadata_memory memory() const noexcept {
        const auto& state = machine_->state();
        const auto spare = with_.config.history_bytes.value()
                           - raft::journal::least_history(with_.config).value();
        return {
          state.held(),
          byte_count{
            state.bound().value()
            + (spare > overhead_.value() ? spare - overhead_.value() : 0)}};
    }
    // The tenant of whoever names none, where the shard holds the vnode that
    // records it.
    [[nodiscard]] std::optional<model::tenant_id>
    recorded_tenant() const noexcept {
        const auto* zero = machine_->find({raft::group_kind::vnode, 0});
        return zero ? std::get<metadata::vnode_identity>(zero->identity)
                        .default_tenant
                    : std::nullopt;
    }
    // What the others go by, once every shard's was read.
    [[nodiscard]] metadata_read found() const {
        metadata_read all{
          .memory = memory(),
          .room = machine_->state().most_planned(),
          .planned = machine_->planned(),
          .tenant = recorded_tenant()};
        for (const auto& id : groups_of(of_))
            if (id.kind == raft::group_kind::vnode)
                all.vnodes.push_back(id.number);
        return all;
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
    // goes on from it: commands are taken from here on. `found` is what every
    // shard's read told, by its number.
    [[nodiscard]] seastar::future<std::optional<metadata_refusal>>
    serve(std::span<const metadata_read> found) {
        assert_current();
        auto common = agree(found);
        if (!common)
            co_return refused_metadata(
              of_,
              {start_action::damage, start_reason::groups},
              with_.directory,
              "the shards' metadata does not hold each vnode of the ring once");
        common_.emplace(std::move(*common));
        codec::cooperative_work work{codec::limits::defaults(), stop_};
        const auto served = co_await storage::detail::settled(
          [&] { return go_on(work); });
        if (!served) co_return refusal(served.error());
        co_return std::nullopt;
    }

    // Once every shard serves: takes what clients ask for, on any shard.
    void open() {
        assert_current();
        if (service_) service_->open();
    }

    // Ends what read(), create() or serve() does at its next step, and takes no
    // more of what clients ask for. A journal that serves goes on: what stops
    // after this may still need it.
    void request_abort() noexcept {
        assert_current();
        stop_.request_abort();
        if (service_) service_->refuse_requests();
    }

    // Takes nothing more. The snapshot that is being written is given up and
    // its files unlinked; every command accepted is written, applied and
    // answered, one of the shard's own among them that keeps the time it
    // served, and those that are not are answered as never proposed; and then a
    // footer says how far the journal is durable. Answers its first failure.
    [[nodiscard]] seastar::future<runtime::result<void>> close() {
        assert_current();
        if (!stop_.abort_requested()) stop_.request_abort();
        pressure_.stop();
        if (service_) service_->refuse();
        if (expiry_) co_await expiry_->stop();
        // It is accepted at once, or waits for room until the driver's close.
        auto last_tick = tick_at_stop();
        if (snapshots_) co_await snapshots_->close();
        if (reclaimer_) co_await reclaimer_->stop();
        reclaimer_.reset();
        runtime::result<void> ended;
        if (driver_)
            ended = co_await driver_->close();
        else if (log_)
            ended = co_await log_->close();
        co_await std::move(last_tick);
        // The driver's end answered what waited in it.
        if (service_) co_await service_->close();
        if (machine_) {
            machine_->tell_plan(nullptr, nullptr);
            machine_->tell_crowded(nullptr, nullptr);
            machine_->tell_decisions(nullptr, nullptr);
            machine_->tell_commands(nullptr, nullptr);
        }
        service_.reset();
        expiry_.reset();
        proposer_.reset();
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
    [[nodiscard]] metadata::metric_values metrics() const noexcept {
        if (!log_ || !snapshots_) return {.damaged_spans = damaged_spans_};
        const auto& of = log_->statistics();
        const auto& commands = proposer_->counts();
        const auto& there = machine_->counts();
        const auto& state = machine_->state();
        std::uint64_t reserved = 0, unreserved = 0;
        if (service_ && service_->ledger()) {
            const auto planned = service_->ledger()->planned();
            reserved = planned.own + planned.shared;
            unreserved = service_->ledger()->least_left().value();
        }
        return {
          .writes = of.writes,
          .records = of.records,
          .bytes = of.written_bytes,
          .write_microseconds = of.write_nanoseconds / 1000,
          .files = log_->files_in_use(),
          .damaged_spans = damaged_spans_,
          .snapshots = snapshots_->statistics().marked,
          .snapshot_bytes = snapshots_->statistics().bytes,
          // A scrape adds up what the shards say, and theirs are about alike.
          .served_seconds = of_.shard == 0
                              ? machine_->served().nanoseconds() / 1'000'000'000
                              : 0,
          .commands = commands.done,
          .commands_refused = commands.refused,
          .commands_exhausted = commands.exhausted,
          .commands_timed_out = commands.timed_out,
          .command_microseconds = commands.nanoseconds / 1000,
          .topics = there.topics,
          .ranges = there.ranges,
          .segments = there.segments,
          .producers = state.producers(),
          .state_bytes = state.held().value(),
          .state_limit_bytes = state.bound().value(),
          .state_reserved_bytes = reserved,
          .state_unreserved_bytes = unreserved};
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
        return *machine_;
    }
    [[nodiscard]] const model::tenant_id& default_tenant() const noexcept {
        return common_->tenant;
    }
    [[nodiscard]] const metadata::producer_expiry* producers() const noexcept {
        return expiry_ ? &*expiry_ : nullptr;
    }
    // While it serves.
    [[nodiscard]] service* requests() noexcept {
        return service_ ? &*service_ : nullptr;
    }
    [[nodiscard]] metadata::proposer* proposes() noexcept {
        return proposer_ ? &*proposer_ : nullptr;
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

    // What all shards go by, each by itself from what every read told.
    struct common final {
        model::tenant_id tenant;
        metadata::vnode_routes routes;
        // Of every shard, by its number.
        std::vector<metadata::capacity_ledger::shard> shards;
    };
    [[nodiscard]] std::optional<common>
    agree(std::span<const metadata_read> found) const {
        std::vector<std::vector<std::uint32_t>> held;
        held.reserve(found.size());
        std::vector<metadata::capacity_ledger::shard> shards;
        shards.reserve(found.size());
        std::optional<model::tenant_id> tenant;
        for (const auto& one : found) {
            held.push_back(one.vnodes);
            shards.push_back({one.room, one.planned});
            if (one.tenant) tenant = one.tenant;
        }
        auto routes = metadata::vnode_routes::make(of_.ring_size, held);
        if (!routes || !tenant) return std::nullopt;
        return common{*tenant, std::move(*routes), std::move(shards)};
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
        if (!state_held_) {
            const auto overhead = storage::reservation_cost(*with_.state, {});
            if (!overhead) co_return refusal(overhead.error());
            overhead_ = *overhead;
            auto held = with_.state->try_reserve(
              byte_count{
                with_.state->limits().bytes.value() - overhead_.value()});
            if (!held) co_return refusal(held.error());
            state_held_ = std::move(*held);
        }
        machine_.emplace(
          with_.deadlines.source(),
          state_held_->retained_bytes(),
          with_.low_on_memory,
          of_.shards);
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
        auto replay = replaying();
        auto read = co_await raft::read_journal(
          std::move(*opened), reading(), *with_.budget, &replay, work);
        if (!read)
            co_return refusal(read.error(), short_of_memory(read.error()));
        found_ = std::move(*read);
        const auto& report = found_->report();
        if (!report.begun) co_return co_await without_a_journal(work);
        if (
          auto refused = judge_metadata(
            *found_, *machine_, of_, with_.directory))
            co_return refused;
        damaged_spans_ = report.damages;
        tell_read(report, since(began));
        co_return std::nullopt;
    }
    // As the driver gives a journal back to the machine, for as long as the
    // shard has the memory; its snapshots the machine asks for itself.
    [[nodiscard]] raft::journal_replay replaying() {
        auto replay = driver::replaying(*machine_, directory_->reader());
        replay.apply = [this, next = std::move(replay.apply)](
                         const raft::group_log& group,
                         raft::log_index from,
                         raft::journal_entries& read) mutable {
            return with_.low_on_memory()
                     ? seastar::make_ready_future<runtime::result<void>>(
                         runtime::failure(
                           runtime::operation_error{
                             errc::resource_exhausted,
                             runtime::operation_kind::resource}))
                     : next(group, from, read);
        };
        return replay;
    }
    // A start can only be refused for memory where it is given less than it
    // had.
    [[nodiscard]] std::string
    short_of_memory(const runtime::operation_error& why) const {
        if (
          start_error_action(why, start_call::journal).reason
          != start_reason::budget)
            return {};
        return "the shard's metadata holds more than the memory it is given "
               "now ("
               + std::to_string(machine_->most_read().value())
               + " bytes of it were read); start with the metadata settings "
                 "and the memory that it last ran with";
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
            co_return judge_metadata(*found_, *machine_, of_, with_.directory);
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
        // The shard has served nothing yet.
        metadata::command first{
          .id = mint<model::command_id>(),
          .proposed_at = model::served_time{1},
          .wall_at = with_.wall_clock(),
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
        return encoded(first);
    }
    [[nodiscard]] static runtime::result<bytes::fragmented_buffer>
    encoded(const metadata::command& what) {
        auto made = metadata::encode_command(what);
        if (!made)
            return runtime::failure(
              runtime::operation_error{
                made.error().code(), runtime::operation_kind::journal});
        return std::move(*made);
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
        auto config = with_.config;
        if (auto taken = take_from_histories(config); !taken) co_return taken;
        auto made = raft::journal::make(journal_providers(), config, state);
        if (!made) co_return runtime::failure(made.error());
        log_ = std::move(*made);
        co_await forget();
        if (auto started = co_await log_->start(); !started) co_return started;
        machine_->serving();
        machine_->tell_decisions(
          [](
            void* self,
            const raft::group_id&,
            raft::log_index at,
            const metadata::decision& what) noexcept {
              auto& tell = static_cast<shard_metadata*>(self)->with_.decided;
              if (tell) tell(at, what);
          },
          this);
        machine_->tell_commands(
          [](void* self, const metadata::applied_command& what) noexcept {
              static_cast<shard_metadata*>(self)->tell_command(what);
          },
          this);
        if (machine_->state().near() && !above_bound_)
            tell_near_bound(this, true);
        machine_->state().tell(&tell_near_bound, this);
        driver_.emplace(*machine_, *log_, of_.broker, with_.commits);
        if (auto taken = driver_->start(); !taken) co_return taken;
        proposer_.emplace(
          *machine_,
          *log_,
          *driver_,
          metadata::proposer::providers{
            with_.wall_clock,
            [this](
              std::span<std::uint8_t, model::command_id::width> into) noexcept {
                with_.entropy(into);
            },
            with_.deadlines.source(),
            [this](
              metadata::command_kind kind,
              metadata::short_of what,
              const metadata::command_answer& why) noexcept {
                tell_exhausted(kind, what, why);
            }});
        make_service();
        make_expiry();
        arm_tick(runtime::duration_of(tick_after));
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
        tell_state();
        co_return runtime::result<void>{};
    }
    void make_service() {
        service_.emplace(
          typename service::providers{
            .shards = with_.calls,
            .others = with_.others,
            .groups = with_.groups,
            .runs = with_.runs,
            .deadlines = with_.deadlines,
            .routes = common_->routes,
            .default_tenant = common_->tenant,
            .defaults = with_.topic_defaults,
            .maximum_batch = with_.maximum_batch,
            .empty_segment_takes =
              [this](byte_count segment) {
                  return with_.empty_segment_takes(segment);
              },
            .shards_held = common_->shards},
          *proposer_);
        machine_->tell_plan(
          [](void* self, const metadata::planned_load& planned) noexcept {
              static_cast<shard_metadata*>(self)->service_->plan(planned);
          },
          this);
    }
    void make_expiry() {
        expiry_.emplace(
          *machine_,
          *proposer_,
          metadata::producer_expiry::providers{
            .deadlines = with_.deadlines,
            .expiration = with_.producer_expiration,
            .ask = std::move(with_.producers_used),
            .removed =
              [this](const metadata::decision& what) noexcept {
                  if (with_.decided) with_.decided({}, what);
              },
            .runs = with_.runs});
        machine_->tell_crowded(
          [](void* self) noexcept {
              static_cast<shard_metadata*>(self)->expiry_->make_room();
          },
          this);
        expiry_->start();
    }
    // What the state holds above its bound is the histories' to give, and with
    // it the room that commands need which make some, where the histories have
    // that too. The groups are then snapshotted sooner; a command waits until
    // the histories hold no more than is left to them. The next start gives
    // them all of it again.
    runtime::result<void> take_from_histories(raft::journal_config& config) {
        const auto& state = machine_->state();
        if (state.held() <= state.bound()) return {};
        const auto room = state.bound().value() - state.most_grown().value();
        const byte_count above{
          std::min(state.held().value() + room, memory().most.value())
          - state.bound().value()};
        auto taken = with_.budget->try_reserve(above);
        if (!taken) return runtime::failure(taken.error());
        config.history_bytes = byte_count{
          config.history_bytes.value() - above.value() - overhead_.value()};
        above_bound_ = std::move(*taken);
        log::broker().warn(
          "metadata state above its bound shard={} held={} bound={} "
          "journal_history_bytes={}: only what makes it grow is refused; "
          "delete topics, shorten their retention or give the shard more "
          "memory",
          of_.shard,
          state.held().value(),
          state.bound().value(),
          config.history_bytes.value());
        return {};
    }
    static void tell_near_bound(void* context, bool near) noexcept {
        const auto& of = *static_cast<const shard_metadata*>(context);
        const auto& state = of.machine_->state();
        try {
            if (near)
                log::broker().warn(
                  "metadata state near its bound shard={} held={} bound={}: "
                  "what makes it grow is refused above {}",
                  of.of_.shard,
                  state.held().value(),
                  state.bound().value(),
                  state.most_grown().value());
            else
                log::broker().info(
                  "metadata state left its bound shard={} held={} bound={}",
                  of.of_.shard,
                  state.held().value(),
                  state.bound().value());
        } catch (const std::bad_alloc&) {
            // The line had no room.
        }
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

    // Rings when the shard's newest stamp may have stood still for long enough.
    struct tick_timer final : runtime::wheel_entry {
        explicit tick_timer(shard_metadata& owner) noexcept
          : wheel_entry([](runtime::wheel_entry& entry) noexcept {
              static_cast<tick_timer&>(entry).metadata->tick_due();
          })
          , metadata(&owner) {}
        shard_metadata* metadata;
    };
    // The time served since the shard's newest command was accepted. None where
    // commands came faster than the clock moves, each stamped above the one
    // before it.
    [[nodiscard]] runtime::monotonic_duration unkept() const noexcept {
        const auto served = machine_->served(), newest = machine_->newest();
        return runtime::monotonic_duration{
          served > newest ? served.nanoseconds() - newest.nanoseconds() : 0};
    }
    void arm_tick(runtime::monotonic_duration rest) noexcept {
        static_cast<void>(with_.deadlines.arm(
          tick_timer_,
          now().checked_add(rest).value_or(now()),
          runtime::deadline_wheel::precision::exact));
    }
    void tick_due() noexcept {
        const auto lost = unkept();
        const auto after = runtime::duration_of(tick_after);
        if (lost < after)
            arm_tick(*after.checked_sub(lost));
        else
            ticking_ = tick_and_arm();
    }
    seastar::future<> tick_and_arm() {
        co_await tick();
        // One that was refused is made again as late as the next would be.
        if (!stop_.abort_requested())
            arm_tick(runtime::duration_of(tick_after));
    }
    seastar::future<> tick_at_stop() {
        tick_timer_.cancel();
        if (!proposer_) return seastar::make_ready_future<>();
        if (!ticking_.available())
            return std::exchange(ticking_, seastar::make_ready_future<>());
        if (unkept() < runtime::duration_of(tick_at_stop_after))
            return seastar::make_ready_future<>();
        return tick();
    }
    // Keeps the time served so far in the log of the shard's own group. It
    // answers nothing: one that is refused, for memory too, is only not made.
    seastar::future<> tick() {
        static_cast<void>(co_await proposer_->commit(
          of_catalog(), metadata::tick{}, std::nullopt, {}));
    }

    [[nodiscard]] raft::group_id of_catalog() const noexcept {
        return {raft::group_kind::shard_catalog, of_.shard};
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
    void tell_state() const {
        const auto& there = machine_->counts();
        const auto& state = machine_->state();
        const auto planned = machine_->planned();
        log::broker().info(
          "metadata_state_start shard={} topics={} ranges={} segments={} "
          "producers={} bytes={} limit_bytes={} reserved_bytes={} "
          "served_seconds={}",
          of_.shard,
          there.topics,
          there.ranges,
          there.segments,
          state.producers(),
          state.held().value(),
          state.bound().value(),
          planned.own + planned.shared,
          machine_->served().nanoseconds() / 1'000'000'000);
    }
    void tell_command(const metadata::applied_command& what) noexcept {
        if (with_.commanded) with_.commanded(what);
        try {
            if (const auto line = line_of(what))
                log::broker().info("{} shard={}", *line, of_.shard);
        } catch (const std::bad_alloc&) {
            // The line had no room.
        }
    }
    void tell_exhausted(
      metadata::command_kind kind,
      metadata::short_of what,
      const metadata::command_answer& why) noexcept {
        if (!exhausted_
               .try_take(now(), runtime::duration_of(exhausted_quiet), 1)
               .granted) {
            ++exhausted_untold_;
            return;
        }
        const auto& state = machine_->state();
        log::broker().warn(
          "metadata command refused for want of memory shard={} command={} "
          "short_of={} needed={} left={} state_bytes={} limit_bytes={} "
          "suppressed={}",
          of_.shard,
          to_string(kind),
          to_string(what),
          why.number(),
          why.left(),
          state.held().value(),
          state.bound().value(),
          std::exchange(exhausted_untold_, 0));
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
        if (short_of.histories)
            text += " history_bytes="
                    + std::to_string(log_->history_held().value()) + '/'
                    + std::to_string(log_->history_limit().value());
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
    // The state's whole budget, what a reservation costs besides its bytes, and
    // what this start's state holds above that budget.
    std::optional<storage::workload_reservation> state_held_, above_bound_;
    byte_count overhead_;
    std::optional<metadata::group_machine> machine_;
    std::optional<common> common_;
    journal_pressure pressure_;
    std::optional<raft::journal_directory<Files>> directory_;
    std::unique_ptr<raft::recovered_journal> found_;
    bool unmade_{false};
    byte_count left_;
    storage::zero_chunk_ptr zeros_;
    std::unique_ptr<raft::journal> log_;
    std::optional<driver> driver_;
    std::optional<metadata::proposer> proposer_;
    std::optional<service> service_;
    std::optional<metadata::producer_expiry> expiry_;
    std::optional<raft::group_snapshots<Files>> snapshots_;
    std::optional<raft::journal_reclaimer> reclaimer_;
    tick_timer tick_timer_{*this};
    seastar::future<> ticking_{seastar::make_ready_future<>()};
    std::uint64_t damaged_spans_{0};
    runtime::gcra slow_writes_;
    std::uint64_t slow_writes_untold_{0};
    runtime::gcra exhausted_;
    std::uint64_t exhausted_untold_{0};
    bool refusal_told_{false};
    // Files of superseded snapshots that stay, as they were last told.
    std::uint64_t left_files_{0};
};

} // namespace kwaque::broker
