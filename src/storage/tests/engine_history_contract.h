#pragma once

#include "src/base/error.h"
#include "src/base/units.h"
#include "src/codec/cooperative.h"
#include "src/codec/digest.h"
#include "src/codec/limits.h"
#include "src/model/position.h"
#include "src/runtime/file.h"
#include "src/runtime/first_failure.h"
#include "src/runtime/time.h"
#include "src/storage/device_placement.h"
#include "src/storage/format_context.h"
#include "src/storage/fragment_table.h"
#include "src/storage/local_append.h"
#include "src/storage/local_engine.h"
#include "src/storage/local_paths.h"
#include "src/storage/local_store_bootstrap.h"
#include "src/storage/local_store_config.h"
#include "src/storage/local_store_inspection.h"
#include "src/storage/recovery_inventory.h"
#include "src/storage/recovery_merge.h"
#include "src/storage/retention.h"
#include "src/storage/segment_lifecycle.h"
#include "src/storage/segment_reader.h"
#include "src/storage/space_sampler.h"
#include "src/storage/tests/engine_budgets.h"
#include "src/storage/tests/engine_history.h"
#include "src/storage/tests/engine_ledger.h"
#include "src/storage/tests/local_append_contract.h"
#include "src/storage/tests/local_engine_contract.h"
#include "src/storage/tests/local_installation_contract.h"
#include "src/storage/tests/local_store_contract.h"
#include "src/storage/tests/local_store_walks.h"
#include "src/storage/tests/segment_lifecycle_contract.h"
#include "src/storage/tests/segment_table_test_access.h"
#include "src/storage/tests/segment_test_support.h"
#include "src/storage/tests/wal_writer_contract.h"
#include "src/storage/workload_budget.h"

#include <seastar/core/abort_source.hh>
#include <seastar/core/future.hh>
#include <seastar/core/shared_ptr.hh>
#include <seastar/util/noncopyable_function.hh>

#include <algorithm>
#include <array>
#include <charconv>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <exception>
#include <functional>
#include <initializer_list>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

namespace kwaque::storage::testing::engine_history_contract {
using store_contract::require;
using store_contract::take;
namespace appends = local_append_contract;
namespace engines = local_engine_contract;
namespace lifecycle = segment_lifecycle_contract;

// The lives of a shard that a run may cut, the first being the one that
// begins with the store's first start.
inline constexpr std::size_t history_cut_lives = 3;
// Segments one history creates; a creation past them does nothing.
inline constexpr std::size_t maximum_history_segments = 8;

// Where a run is cut: in each life, the device crashes once it has taken this
// many operations that may have changed it, counted from where what is under
// test begins. Between two such operations a crash leaves the same device, so a
// sweep that takes every count takes every crash there is.
struct history_cuts final {
    std::size_t from{0};
    // The first life's changes are counted from its start's first.
    bool first_start{false};
    std::array<std::optional<std::uint64_t>, history_cut_lives> at{};
};
// What a test looks at or does around each crash and step, called with the
// life's number. A crash leaves the device down until the owners it left
// running have stopped. `acknowledged` is called each time the run is told that
// something is durable, and nothing new is asked until it returns. A step that
// throws fails the run unless `ended` answers that it ends the life as a cut
// does.
using history_hook
  = seastar::noncopyable_function<seastar::future<>(std::uint32_t)>;
// One thing a run asks of the shard: its life, and its operation's place in the
// history.
struct history_step final {
    enum class kind : std::uint8_t { start, operation, stop, seal };
    kind what{kind::operation};
    std::uint32_t life{0};
    std::size_t index{0};
    bool operator==(const history_step&) const = default;
};
// `files` is how many WAL files the device holds, whatever each one is: the
// chain's, a successor under its own name or a temporary one, and spares.
// `available` is what is free on it, or nothing while an operation is in flight
// there.
struct history_hooks final {
    history_hook before_crash;
    history_hook after_crash;
    history_hook before_start;
    seastar::noncopyable_function<std::uint64_t()> changes;
    seastar::noncopyable_function<std::uint32_t()> files;
    seastar::noncopyable_function<std::optional<byte_count>()> available;
    std::function<void(const std::string&)> told;
    seastar::noncopyable_function<seastar::future<>()> acknowledged;
    std::function<void(const history_step&)> asking;
    std::function<bool(const history_step&, bool)> ended;
};
// A small request is placed in the WAL and held in a run of 16 KiB, a large one
// in its segment alone, so a history's runs close every way a run can. The WAL
// holds four small files and a control reserve from its first start, so a
// history rotates it, keeps spares and makes successors ahead.
inline local_engine_config history_configuration() {
    auto config = engines::configuration();
    config.append.segment_placement_bytes = appends::middle_placement;
    config.append.held_run_bytes = byte_count{16_KiB};
    config.wal = wal_writer_contract::with_defaults();
    config.wal.capacity_bytes = byte_count{32_KiB};
    // As many as any merge rebuilds, beyond any history's segments in its
    // files.
    config.merge.obligations = maximum_recovery_obligations;
    return config;
}
// The part of the device no share holds, which control records, checkpoints and
// the segments' own descriptors are written from: more than a history writes of
// them at once.
inline constexpr byte_count history_floor{512_KiB};
// What a tight device holds: the floor (512 KiB), the WAL's four files of
// 32 KiB and its control reserve (768 KiB at the history's limits), and three
// segments' first steps with their seals, each at least the least step a share
// is cut to (1,548,288 bytes with its seal at the fixtures' alignment):
// 6,086,656 bytes, and no room for a fourth.
inline constexpr byte_count tight_history_device{6_MiB};
// Scheduler events from one of the sampler's passes to the next.
inline constexpr unsigned history_pass_events = 12;
struct history_settings final {
    local_engine_config engine{history_configuration()};
    std::size_t segments{maximum_history_segments};
};
struct history_report final {
    engine_ledger::verdict verdict{engine_ledger::verdict::holds};
    std::string about;
    std::uint32_t lives{0};
    // The most segments that took appends at one time.
    std::uint32_t writable{0};
    // The changing operations the device took in each life from where its
    // cuts are counted, and whether the life's cut came before it ended.
    std::array<std::uint64_t, history_cut_lives> changes{};
    std::array<bool, history_cut_lives> reached{};
    // Segments a crash left unsealed that were sealed at their recovered
    // boundaries and read back after it.
    std::uint32_t recovered_sealed{0};
    // Temporaries of interrupted publications the starts' store steps
    // removed.
    std::uint32_t temporaries{0};
    // Creations given up while they waited for a place, and those refused for
    // space.
    std::uint32_t given_up{0}, refused_space{0};
    // Of the lives that stopped, the WAL's rotations.
    std::uint64_t rotations{0};
};

// One run of a history over one shard's storage, with a ledger of what its
// caller did and was told. A cut, the crash operation or the restart operation
// ends a life. Each start after a life is given the catalog the ledger's
// knowledge makes; every segment is read back, and each one a crash left
// unsealed is sealed at its recovered boundary and read back again.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer,
  typename Step>
class history_run final {
public:
    history_run(
      Backend& files,
      Owner& owner,
      const local_device_spec& spec,
      const engine_budgets& budgets,
      Driver drive,
      Timer& timer,
      Step step)
      : files_(files)
      , owner_(owner)
      , devices_{spec}
      , budgets_(budgets)
      , drive_(drive)
      , timer_(timer)
      , step_(step)
      , paths_(take(local_paths::make(spec.root))) {}

    [[nodiscard]] const engine_ledger& ledger() const noexcept {
        return ledger_;
    }

    seastar::future<history_report> run(
      const engine_history& history,
      history_cuts cuts,
      history_hooks hooks,
      history_settings settings = {}) {
        hooks_ = std::move(hooks);
        settings_ = std::move(settings);
        if (hooks_.told) ledger_.record(hooks_.told);
        history_report report;
        std::exception_ptr failed;
        try {
            report = co_await lives(history, cuts);
        } catch (...) {
            failed = std::current_exception();
        }
        if (failed) {
            co_await close_failed();
            std::rethrow_exception(failed);
        }
        co_return report;
    }

    // A start on the store another run left, and everything read back. The
    // lines of `told` from `answered` on are heard without their answers.
    seastar::future<history_report>
    check(std::span<const std::string> told, std::size_t answered) {
        history_report report;
        std::exception_ptr failed;
        try {
            std::vector<std::string_view> notes;
            for (std::size_t i = 0; i != told.size(); ++i)
                if (
                  ledger_.hear(told[i], i >= answered)
                  == engine_ledger::line::note)
                    notes.push_back(told[i]);
            for (const auto generation : ledger_.segments())
                segments_.push_back({generation, appends::context(generation)});
            for (const auto note : notes)
                if (const auto asked = authorized(note))
                    if (auto* segment = find(asked->first))
                        segment->authorization = deletion_authorization{
                          segment->context, asked->second};
            ledger_.crash();
            life_ = 1;
            ++report.lives;
            const bool began = co_await begin();
            require(began, "a start with no cut was cut");
            co_await read_back_all();
            const bool stopped = co_await stop();
            require(stopped, "a stop with no cut was cut");
            report.verdict = ledger_.first();
            report.about = ledger_.about();
        } catch (...) {
            failed = std::current_exception();
        }
        if (failed) {
            co_await close_failed();
            std::rethrow_exception(failed);
        }
        co_return report;
    }

private:
    // The run is over: what it left open is closed before its failure is
    // told, whatever that closing fails with.
    seastar::future<> close_failed() {
        started_ = false;
        if (passing_) {
            abandon(std::move(*passing_));
            passing_.reset();
        }
        for (auto& request : outstanding_) {
            abandon(std::move(request.accepted));
            abandon(std::move(request.result));
        }
        outstanding_.clear();
        try {
            if (engine_)
                static_cast<void>(co_await drive_.lifecycle(engine_->stop()));
            for (auto& left : abandoned_)
                co_await drive_.lifecycle(std::move(left));
        } catch (...) {
            static_cast<void>(std::current_exception());
        }
        abandoned_.clear();
        close_life();
    }

    seastar::future<history_report>
    lives(const engine_history& history, history_cuts cuts) {
        history_report report;
        co_await installation_contract::bootstrap(
          files_, owner_, spec(), budgets_.metadata, work_, drive_);
        require(
          static_cast<bool>(hooks_.changes)
            || std::ranges::none_of(
              cuts.at, [](const auto& cut) { return cut.has_value(); }),
          "a run is cut and its device does not count its changes");
        std::size_t next = 0;
        for (;; ++life_) {
            cut_ = life_ < cuts.at.size() ? cuts.at[life_] : std::nullopt;
            // A start that follows a life is under test from its beginning.
            counting_ = false;
            if (life_ != 0 || cuts.first_start) count();
            ++report.lives;
            const bool after_crash = std::exchange(crashed_, false);
            // What ends this life when it is not a cut.
            auto ended = history_op::settle;
            if (life_ != 0 && hooks_.before_start)
                co_await hooks_.before_start(life_);
            bool whole = co_await asked(
              {history_step::kind::start, life_, next},
              [this] { return begin(); });
            if (whole && life_ != 0) co_await read_back_all();
            if (whole && after_crash)
                whole = co_await asked(
                  {history_step::kind::seal, life_, next},
                  [this] { return seal_recovered(); });
            while (whole && next != history.operations.size()) {
                if (next >= cuts.from) count();
                const auto index = next;
                const auto operation = history.operations[next++];
                if (
                  operation.op == history_op::crash
                  || operation.op == history_op::restart) {
                    ended = operation.op;
                    break;
                }
                whole = co_await asked(
                  {history_step::kind::operation, life_, index},
                  [this, operation] { return apply(operation); });
            }
            if (whole && ended != history_op::crash) {
                count();
                whole = co_await asked(
                  {history_step::kind::stop, life_, next},
                  [this] { return stop(); });
            }
            if (life_ < history_cut_lives) {
                report.changes[life_] = counting_ ? changed() - base_ : 0;
                report.reached[life_] = !whole;
            }
            if (!whole) {
                // A cut: the history's operations end with it.
                next = history.operations.size();
                co_await crash();
                continue;
            }
            if (ended == history_op::crash) {
                co_await crash();
                continue;
            }
            if (ended != history_op::restart) break;
        }
        report.verdict = ledger_.first();
        report.about = ledger_.about();
        report.writable = most_writable_;
        report.recovered_sealed = recovered_sealed_;
        report.temporaries = temporaries_;
        report.given_up = given_up_;
        report.rotations = rotations_;
        report.refused_space = refused_space_;
        co_return report;
    }

    using engine_type = local_engine<Backend, Owner, Clock>;
    using name = engine_ledger::name;
    struct held final {
        std::uint64_t generation;
        segment_context context;
        // Where its appends go, in the life it was created in.
        std::optional<local_append_target> target;
        std::uint64_t next_logical{100};
        // It takes appends in this life, as far as its caller was told.
        bool writable{false};
        bool gone{false};
        // What its seal answered with, and what its removal was asked with.
        seastar::lw_shared_ptr<const sealed_segment_expectation> expected;
        std::optional<deletion_authorization> authorization;
    };
    struct offered final {
        engine_ledger::request_id id;
        std::uint64_t generation;
        std::string wire;
        seastar::future<local_append_acceptance> accepted;
        seastar::future<local_append_outcome> result;
    };

    [[nodiscard]] const local_device_spec& spec() const noexcept {
        return devices_[0];
    }
    [[nodiscard]] local_segment_name named(const held& segment) const {
        return {segment.context.segment(), segment.context.generation()};
    }
    // The `ordinal`-th segment `wanted` holds for, in creation order.
    template<typename Wanted>
    [[nodiscard]] held* choose(std::uint8_t ordinal, Wanted wanted) {
        std::vector<held*> among;
        for (auto& segment : segments_)
            if (wanted(segment)) among.push_back(&segment);
        return among.empty() ? nullptr : among[ordinal % among.size()];
    }

    [[nodiscard]] std::uint64_t changed() {
        return hooks_.changes ? hooks_.changes() : 0;
    }
    void count() {
        if (counting_) return;
        counting_ = true;
        base_ = changed();
    }
    [[nodiscard]] bool cut_reached() {
        return cut_ && counting_ && changed() - base_ >= *cut_;
    }
    // Runs scheduler events until `pending` is ready; false when this
    // life's cut comes first.
    template<typename T>
    seastar::future<bool> reach(seastar::future<T>& pending) {
        while (!cut_reached()) {
            sampling();
            looked_at();
            if (!co_await step_(pending)) {
                require(
                  pending.available(),
                  "an operation stopped without a result and without a cut");
                co_return true;
            }
        }
        co_return false;
    }
    // Left where it stood by a cut: joined after the crash, and nothing it
    // answers then is an answer.
    template<typename T>
    void abandon(seastar::future<T> pending) {
        abandoned_.push_back(
          std::move(pending).then_wrapped(
            [](seastar::future<T> done) { done.ignore_ready_future(); }));
    }

    // One thing asked of the shard, between the two hooks. False when the
    // life ends with it: its cut came first, or it threw and the hook took
    // that for the life's end.
    template<typename Ask>
    seastar::future<bool> asked(history_step step, Ask ask) {
        if (hooks_.asking) hooks_.asking(step);
        std::exception_ptr thrown;
        bool whole = false;
        try {
            whole = co_await ask();
        } catch (...) {
            thrown = std::current_exception();
        }
        const bool ends = hooks_.ended
                          && hooks_.ended(step, static_cast<bool>(thrown));
        if (!thrown) co_return whole;
        if (!ends) std::rethrow_exception(thrown);
        co_return false;
    }

    // A start with the catalog the ledger's knowledge makes.
    seastar::future<bool> begin() {
        if (life_ != 0) ledger_.restart();
        catalog_.clear();
        for (auto& segment : segments_) {
            const auto listed = ledger_.listed(segment.generation);
            if (listed == engine_ledger::listing::none) continue;
            if (listed == engine_ledger::listing::kept) {
                catalog_.push_back(engines::listed(segment.generation));
                continue;
            }
            // What was asked with before, or a segment its owner discards
            // as one that was never sealed.
            if (!segment.authorization)
                segment.authorization = deletion_authorization{
                  segment.context, std::nullopt};
            catalog_.push_back(
              engines::listed(segment.generation, segment.authorization));
        }
        heard_.emplace();
        kept_promised_space();
        failed_for_space_ = false;
        engine_ = engines::made_engine<Clock>(
          files_, owner_, devices_, spec(), budgets_, settings_.engine);
        // As a broker's start: the store step first, then the engine. Its
        // closure is the coroutine's own copy: nothing reads the temporary
        // after the first suspension.
        auto starting = [this](this auto) -> seastar::future<engine_start> {
            co_await store_step();
            co_return co_await engine_.start(
              timer_,
              timer_.deadlines(),
              catalog_,
              {heard_->sink(),
               [this](const local_storage_failure& failure) noexcept {
                   const auto& why = failure.failure.error();
                   failed_for_space_ = failed_for_space_
                                       || (why && refuses_space(*why));
               },
               {},
               {},
               [this](const segment_expectation_report& report) noexcept {
                   for (auto& segment : segments_)
                       if (segment.context == report.segment && !segment.gone)
                           segment.expected = report.expected;
               }},
              0);
        }();
        if (!co_await reach(starting)) {
            abandon(std::move(starting));
            co_return false;
        }
        const auto began = co_await std::move(starting);
        lifecycle::succeeded("a start", began.failure.outcome());
        require(
          began.state == engine_state::ready,
          "a start did not leave the shard ready");
        // The sampler starts after the engine, and its first pass ends before
        // anything is asked of the shard.
        started_ = true;
        co_return co_await passed();
    }
    // The broker's sampler, over this one shard: a pass asks the engine what it
    // owes, reads the device's file system and hands the share. Its passes run
    // beside whatever else the shard does.
    [[nodiscard]] std::unique_ptr<space_sampler> sampler() {
        using owed_bytes = space_sampler::owed_bytes;
        space_sampler_config config;
        config.floor_percent = 0;
        config.floor_minimum = history_floor;
        config.inode_floor_percent = 0;
        return take(
          space_sampler::make(
            {.pools = std::span{&devices_[0].root, 1},
             .filesystems = std::span{&devices_[0].directory.device, 1},
             .shards = 1,
             .space =
               [this](std::size_t) {
                   return files_.space(devices_[0].root).then([](auto read) {
                       return space_sampler::space_read{std::move(read)};
                   });
               },
             .owed =
               [this](std::uint32_t) {
                   return seastar::make_ready_future<
                     runtime::result<owed_bytes>>(engine_->space_owed(
                     std::span{&devices_[0].directory.device, 1}));
               },
             .hand =
               [this](std::uint32_t, const space_sampler::pool_shares& shares) {
                   engine_->space_sampled(std::span{shares}.first(1));
                   return seastar::make_ready_future<>();
               },
             .failed = [](const runtime::first_failure&) noexcept {}},
            config));
    }
    // One pass to its end, after the one in flight; false when the life's cut
    // comes first.
    seastar::future<bool> passed() {
        for (bool last = false; !last;) {
            last = !passing_;
            auto pass = passing_ ? std::move(*passing_) : sampler_->sample();
            passing_.reset();
            held_back_ = true;
            const bool whole = co_await reach(pass);
            held_back_ = false;
            if (!whole) {
                abandon(std::move(pass));
                co_return false;
            }
            co_await std::move(pass);
        }
        co_return true;
    }
    // Called between two events: a pass every history_pass_events of them, as
    // one runs every period beside the shard's work.
    void sampling() {
        if (!started_ || held_back_) return;
        if (passing_) {
            if (!passing_->available()) return;
            passing_->get();
            passing_.reset();
        }
        if (++since_pass_ < history_pass_events) return;
        since_pass_ = 0;
        passing_.emplace(sampler_->sample());
    }
    // Called between two events of a shard that serves: its WAL never has more
    // files on the device than it keeps, whatever moves one of them.
    void looked_at() {
        if (!started_ || !hooks_.files || !hooks_.changes) return;
        const auto seen = hooks_.changes();
        if (std::exchange(looked_, seen) == seen) return;
        const auto held = hooks_.files();
        require(
          held <= settings_.engine.wal.retained_files,
          "the WAL has more files on its device than it keeps");
    }
    // Called between two operations. At a sampler's pass the shard's share is
    // what its device has free past the floor and what it owes
    // (divide_space()), so the shard's promises, its share, its segments'
    // promises and what its WAL is short of then come to the device's free
    // bytes less the floor. Between two passes they pass that only by what was
    // written outside every promise: the control plane's records, checkpoints
    // and descriptors, which the floor is kept for, and anything the shard
    // wrote and did not count as owed. So they fit what the device has free.
    // Not asked while a file is being made or a window extended, whose bytes
    // are owed until the last is written and taken from the device before.
    void fits_the_device() {
        kept_promised_space();
        if (
          !started_ || !hooks_.available || !outstanding_.empty() || passing_
          || local_engine_test_access::remaking(*engine_)
          || segment_table_test_access::extensions(*engine_->table()) != 0)
            return;
        const auto available = hooks_.available();
        if (!available) return;
        const auto share
          = engine_->placement()->share(spec().owner.device()).value();
        const auto owed = engine_->table()->owed()[0].value()
                          + engine_->wal_shortfall().value();
        require(
          owed + share <= available->value(),
          "a shard was promised more than its device has free");
    }
    // No write inside promised space met no space on its device: checked
    // between operations, at a stop and at a crash, and before a start
    // forgets it.
    void kept_promised_space() const {
        require(
          !failed_for_space_,
          "a write inside promised space met no space on its device");
    }
    // The store's inspection over its devices, as a broker's start runs it
    // before the engine's.
    seastar::future<> store_step() {
        seastar::abort_source abort;
        codec::cooperative_work work{codec::limits::defaults(), abort};
        const local_store_open_options existing{local_store_intent::must_exist};
        const auto made = co_await initialize_local_stores(
          files_,
          owner_,
          std::span<const local_device_spec>{devices_},
          existing,
          budgets_.metadata,
          store_contract::limits(),
          work,
          storage::testing::local_walks_here{});
        take(made.failure.outcome());
        require(
          made.temporaries_beyond == 0 && made.temporaries_unremoved == 0,
          "a start left a temporary it found");
        temporaries_ += made.temporaries_removed;
        auto left = fragment_table<local_temporary>::make(
          maximum_start_temporaries);
        for (std::size_t i = 0; i != devices_.size(); ++i) {
            local_temporary_sink sink{&left, static_cast<std::uint8_t>(i)};
            take(
              co_await inspect_local_store(
                files_,
                owner_,
                devices_[i],
                budgets_.metadata,
                store_contract::limits(),
                work,
                &sink));
            require(
              left.size() == 0 && sink.beyond == 0,
              "a temporary an interrupted publication left was there after "
              "the start removed them");
        }
    }

    // A stop with nothing left unanswered. The sampler stops first.
    seastar::future<bool> stop() {
        if (passing_ && !co_await passed()) co_return false;
        started_ = false;
        if (const auto* wal = local_engine_test_access::wal(*engine_))
            rotations_ += wal->statistics().rotations;
        auto stopping = engine_->stop();
        if (!co_await reach(stopping)) {
            abandon(std::move(stopping));
            co_return false;
        }
        lifecycle::succeeded("a stop", co_await std::move(stopping));
        kept_promised_space();
        // What was accepted drained until each group's result was decided
        // at its one durability barrier (the WAL's for a WAL-placed group,
        // its segment's for a segment-placed one).
        for (auto& request : outstanding_) {
            const auto decided = co_await drive_.lifecycle(
              std::move(request.accepted));
            static_cast<void>(answered(
              request,
              decided.accepted(),
              co_await drive_.lifecycle(std::move(request.result))));
        }
        outstanding_.clear();
        close_life();
        static_cast<void>(ledger_.progressed());
        if (hooks_.acknowledged) co_await hooks_.acknowledged();
        co_return true;
    }
    // The device crashes with the life wherever it stood. A backend whose
    // device cannot be crashed runs no history that asks for it.
    seastar::future<> crash() {
        if constexpr (requires(Backend& files) { files.crash(); }) {
            kept_promised_space();
            ledger_.crash();
            started_ = false;
            if (passing_) {
                abandon(std::move(*passing_));
                passing_.reset();
            }
            for (auto& request : outstanding_) {
                abandon(std::move(request.accepted));
                abandon(std::move(request.result));
            }
            outstanding_.clear();
            if (hooks_.before_crash) co_await hooks_.before_crash(life_);
            take(co_await drive_.lifecycle(files_.crash()));
            if (hooks_.after_crash) co_await hooks_.after_crash(life_);
            // Joined before anything closes.
            for (auto& left : abandoned_)
                co_await drive_.lifecycle(std::move(left));
            abandoned_.clear();
            // What closes after a crash may fail.
            if (engine_)
                static_cast<void>(co_await drive_.lifecycle(engine_->stop()));
            close_life();
            files_.power_on();
            crashed_ = true;
        } else {
            require(false, "a history crashes a device that cannot be crashed");
            co_return;
        }
    }
    void close_life() {
        engine_.reset();
        heard_.reset();
        for (auto& segment : segments_) {
            segment.target.reset();
            segment.writable = false;
        }
    }

    // Tells the ledger one request's answers; whether it was reported
    // durable.
    bool answered(
      const offered& request, bool accepted, const local_append_outcome& told) {
        if (!accepted) {
            ledger_.refused(request.id);
            return false;
        }
        ledger_.accepted(request.id);
        if (told.status == local_append_status::durable && told.receipt) {
            // The block as its receipt says it was written, stamps
            // included.
            ledger_.durable(
              request.id,
              told.receipt->block.records.bytes().begin().value(),
              appends::block_at(
                request.wire,
                request.generation,
                told.receipt->block,
                8192,
                told.receipt->stamps));
            return true;
        }
        ledger_.failed(request.id);
        if (auto* segment = find(request.generation)) segment->writable = false;
        return false;
    }
    // The sealed extent a removal was asked with, as a line among the ledger's.
    void note_authorized(
      std::uint64_t generation, const segment_immutable_expectation& sealed) {
        std::string text = "removal " + std::to_string(generation);
        for (const std::uint64_t value : std::initializer_list<std::uint64_t>{
               sealed.coverage.logical().begin().value(),
               sealed.coverage.logical().end().value(),
               sealed.coverage.physical().begin().value(),
               sealed.coverage.physical().end().value(),
               sealed.coverage.bytes().begin().value(),
               sealed.coverage.bytes().end().value(),
               sealed.file_end.value()})
            text += " " + std::to_string(value);
        for (const auto byte : sealed.digest.bytes())
            text += " " + std::to_string(byte);
        ledger_.note(text);
    }
    [[nodiscard]] static std::optional<
      std::pair<std::uint64_t, segment_immutable_expectation>>
    authorized(std::string_view note) {
        constexpr std::string_view prefix = "note removal ";
        if (!note.starts_with(prefix)) return std::nullopt;
        note.remove_prefix(prefix.size());
        std::array<std::uint64_t, 8 + codec::content_digest_bytes> values{};
        for (auto& value : values) {
            const auto end = std::min(note.find(' '), note.size());
            const auto* last = note.data() + end;
            const auto parsed = std::from_chars(note.data(), last, value);
            if (end == 0 || parsed.ec != std::errc{} || parsed.ptr != last)
                return std::nullopt;
            note.remove_prefix(std::min(end + 1, note.size()));
        }
        if (!note.empty()) return std::nullopt;
        const auto logical = model::range_logical_span::make(
          model::range_logical_end{values[1]},
          model::range_logical_end{values[2]});
        const auto physical = model::segment_relative_span::make(
          model::segment_relative_end{values[3]},
          model::segment_relative_end{values[4]});
        const auto bytes = model::file_byte_span::make(
          runtime::file_position{values[5]}, runtime::file_position{values[6]});
        if (!logical || !physical || !bytes) return std::nullopt;
        codec::content_digest digest{};
        for (std::size_t i = 0; i != digest.size(); ++i) {
            if (values[8 + i] > 255) return std::nullopt;
            digest[i] = static_cast<unsigned char>(values[8 + i]);
        }
        return std::pair{
          values[0],
          segment_immutable_expectation{
            storage::coverage{*logical, *physical, *bytes},
            codec::extent_digest{digest},
            runtime::file_position{values[7]}}};
    }
    [[nodiscard]] held* find(std::uint64_t generation) {
        for (auto& segment : segments_)
            if (segment.generation == generation) return &segment;
        return nullptr;
    }

    // Waits for the oldest request in flight and tells the ledger its answer;
    // false when this life's cut comes first.
    seastar::future<bool> settle_oldest() {
        auto& request = outstanding_.front();
        if (
          !co_await reach(request.accepted) || !co_await reach(request.result))
            co_return false;
        const auto decided = co_await std::move(request.accepted);
        const bool durable = answered(
          request, decided.accepted(), co_await std::move(request.result));
        outstanding_.pop_front();
        if (durable && hooks_.acknowledged) co_await hooks_.acknowledged();
        co_return true;
    }

    seastar::future<bool> apply(history_operation operation) {
        auto* table = engine_->table();
        fits_the_device();
        switch (operation.op) {
        case history_op::append: {
            const bool stale = (operation.c & 0x80U) != 0;
            const bool large = (operation.c & 0x40U) != 0;
            auto* segment = choose(operation.a, [stale](const held& one) {
                return one.target && one.writable != stale;
            });
            if (!segment) co_return true;
            for (unsigned i = 0; i != operation.b % 4U + 1U; ++i) {
                auto wire = large
                              ? appends::valued_wire(
                                  segment->next_logical,
                                  appends::large_value,
                                  segment->generation)
                              : appends::child_wire(
                                  segment->next_logical, segment->generation);
                // Requests in flight together never share a work account:
                // each has its own, borrowed until its acceptance is ready.
                auto work = std::make_unique<codec::cooperative_work>(
                  codec::limits::defaults(), abort_);
                // Without room for one more in the appends' budget, its caller
                // waits for those in flight.
                auto offered = co_await appends::offer(
                  wire,
                  budgets_.appends,
                  *work,
                  large ? appends::large_width : std::size_t{67});
                while (!offered && !outstanding_.empty()) {
                    if (!co_await settle_oldest()) co_return false;
                    offered = co_await appends::offer(
                      wire,
                      budgets_.appends,
                      *work,
                      large ? appends::large_width : std::size_t{67});
                }
                // Writing the segment may have failed meanwhile.
                if (!segment->target || (segment->writable == stale)) break;
                const auto id = ledger_.offer(
                  segment->generation, segment->next_logical++, wire);
                auto stages = engine_->append()->append(
                  *segment->target, take(std::move(offered)), *work);
                auto accepted = std::move(stages.accepted)
                                  .finally(
                                    [kept = std::move(work)] noexcept {});
                outstanding_.push_back(
                  {id,
                   segment->generation,
                   std::move(wire),
                   std::move(accepted),
                   std::move(stages.result)});
                // Acceptance and group formation run to where they wait on the
                // device before anything else is asked; otherwise a timed
                // preemption decides grouping, and the same history writes
                // other bytes.
                co_await drive_.lifecycle(seastar::make_ready_future<>());
            }
            co_return true;
        }
        case history_op::settle: {
            while (!outstanding_.empty())
                if (!co_await settle_oldest()) co_return false;
            co_return true;
        }
        case history_op::read: {
            if (auto* segment = choose(operation.a, [](const held& one) {
                    return !one.gone;
                }))
                co_await read_back(*segment, false);
            co_return true;
        }
        case history_op::create: {
            if (segments_.size() >= settings_.segments) co_return true;
            const std::uint64_t generation = segments_.size() + 1;
            segments_.push_back({generation, appends::context(generation)});
            try {
                ledger_.create_asked(generation);
            } catch (...) {
                // The ledger was not told: there is no such segment.
                segments_.pop_back();
                throw;
            }
            // Its caller's own account and abort source, borrowed until it
            // is joined.
            struct caller final {
                seastar::abort_source abort;
                codec::cooperative_work work{codec::limits::defaults(), abort};
            };
            auto owned = std::make_unique<caller>();
            auto& asker = *owned;
            auto creating = created(
                              *table,
                              generation,
                              (operation.c & 0x40U) != 0,
                              asker.work,
                              asker.abort)
                              .finally([kept = std::move(owned)] noexcept {});
            // Past the shard's writable places, or its places for unsealed or
            // prepared segments, a creation waits for one. Once nothing runs
            // that could free it, only a later operation would: its caller
            // gives it up.
            bool given_up = false;
            const auto waits = [table] {
                using access = segment_table_test_access;
                return std::ranges::any_of(
                  std::array{
                    access::bound::writable,
                    access::bound::adoptable,
                    access::bound::prepared},
                  [table](access::bound one) {
                      return access::waiters(*table, one) != 0;
                  });
            };
            while (!cut_reached()) {
                const bool stepped = co_await step_(creating);
                if (creating.available()) break;
                if (stepped) continue;
                require(
                  !given_up && waits(),
                  "a creation stopped without a result and without a cut");
                given_up = true;
                asker.abort.request_abort();
            }
            if (cut_reached()) {
                // A crash frees no place: a creation waiting for one is given
                // up before the crash joins it.
                if (waits()) asker.abort.request_abort();
                abandon(std::move(creating));
                co_return false;
            }
            const auto made = co_await std::move(creating);
            auto& segment = segments_.back();
            if (given_up) {
                ++given_up_;
                require(
                  !made && made.error().code() == errc::aborted && !waits()
                    && (!table->life(segment.context) || table->life(segment.context) == segment_life::prepared),
                  "a creation given up while it waited for a place was not "
                  "answered aborted, or left a waiter or an owner");
            }
            if (made) {
                ledger_.created(generation);
                segment.target = *made;
                segment.writable = true;
                most_writable_ = std::max(
                  most_writable_,
                  static_cast<std::uint32_t>(std::ranges::count_if(
                    segments_, [](const held& one) { return one.writable; })));
                if (hooks_.acknowledged) co_await hooks_.acknowledged();
            } else {
                // Refused for space by the device table; a budget's, a
                // bound's or the table's own refusal is the resource's.
                if (
                  made.error().code() == errc::resource_exhausted
                  && made.error().operation()
                       != runtime::operation_kind::resource)
                    ++refused_space_;
                // A creation that left an owner may have left files.
                ledger_.create_refused(
                  generation, !table->life(segment.context));
            }
            co_return true;
        }
        case history_op::seal: {
            auto* segment = choose(
              operation.a, [](const held& one) { return one.writable; });
            if (!segment) co_return true;
            ledger_.seal_asked(segment->generation);
            segment->writable = false;
            auto sealing = table->seal(segment->context);
            if (!co_await reach(sealing)) {
                abandon(std::move(sealing));
                co_return false;
            }
            const auto sealed = co_await std::move(sealing);
            if (!sealed.failure.failed() && sealed.extent && sealed.expected) {
                ledger_.sealed(segment->generation);
                segment->expected = sealed.expected;
                if (hooks_.acknowledged) co_await hooks_.acknowledged();
            } else {
                ledger_.seal_failed(segment->generation);
            }
            co_return true;
        }
        case history_op::checkpoint: {
            auto cutting = engine_->checkpoint()->request();
            if (!co_await reach(cutting)) {
                abandon(std::move(cutting));
                co_return false;
            }
            static_cast<void>(co_await std::move(cutting));
            co_return true;
        }
        case history_op::remove: {
            auto* segment = choose(
              operation.a, [](const held& one) { return !one.gone; });
            if (!segment) co_return true;
            // Its caller was not told yet that writing it has failed.
            if (table->life(segment->context) == segment_life::failed)
                segment->writable = false;
            if (segment->writable) {
                // A segment that is still written is not removed.
                const auto refused = co_await drive_.lifecycle(
                  table->remove({segment->context, std::nullopt}));
                require(
                  refused.verdict == authorization_verdict::attached
                    && !refused.gone && refused.removed == 0,
                  "a segment that is still written was removed");
                co_return true;
            }
            segment->authorization = deletion_authorization{
              segment->context, std::nullopt};
            if (segment->expected)
                segment->authorization->sealed = segment->expected->extent;
            ledger_.removal_asked(segment->generation);
            if (segment->authorization->sealed)
                note_authorized(
                  segment->generation, *segment->authorization->sealed);
            auto removing = table->remove(
              *segment->authorization,
              segment->expected ? &*segment->expected : nullptr);
            if (!co_await reach(removing)) {
                abandon(std::move(removing));
                co_return false;
            }
            const auto removed = co_await std::move(removing);
            if (removed.gone) {
                ledger_.removed(segment->generation);
                segment->gone = true;
                if (hooks_.acknowledged) co_await hooks_.acknowledged();
            }
            co_return true;
        }
        case history_op::advance: {
            // Nothing is waited for: whatever runs by itself runs.
            seastar::promise<> never;
            auto waiting = never.get_future();
            bool whole = true;
            for (unsigned i = 0; whole && i != operation.a % 16U + 1U; ++i) {
                if (cut_reached()) {
                    whole = false;
                } else if (!co_await step_(waiting)) {
                    break;
                }
            }
            never.set_value();
            co_await std::move(waiting);
            co_return whole;
        }
        case history_op::restart:
        case history_op::crash:
            break;
        }
        co_return true;
    }

    // The next segment, placed by the device table: created at once, or its
    // files made first and then activated.
    seastar::future<runtime::result<local_append_target>> created(
      segment_table<Backend, Owner, Clock>& table,
      std::uint64_t generation,
      bool ahead,
      codec::cooperative_work& work,
      seastar::abort_source& abort) {
        const auto asked = lifecycle::unplaced_creation(spec(), generation);
        if (!ahead) co_return co_await table.create(asked, work, &abort);
        if (auto made = co_await table.prepare(asked, work, &abort); !made)
            co_return runtime::failure(made.error());
        co_return co_await table.activate(
          asked.descriptor.segment,
          {.logical_origin = asked.logical_origin},
          work,
          &abort);
    }

    // Seals every recovering segment at its recovered boundary and reads it
    // back, until a pass seals none.
    seastar::future<bool> seal_recovered() {
        for (bool sealed_any = true; sealed_any;) {
            sealed_any = false;
            for (auto& segment : segments_) {
                auto* table = engine_->table();
                const auto boundary = table->recovered_boundary(
                  segment.context);
                if (!boundary) continue;
                ledger_.seal_asked(segment.generation);
                auto sealing = table->seal_recovered(
                  segment.context, boundary->file_end, ++decided_);
                if (!co_await reach(sealing)) {
                    abandon(std::move(sealing));
                    co_return false;
                }
                const auto sealed = co_await std::move(sealing);
                require(
                  !sealed.failure.failed() && sealed.sealed && sealed.expected,
                  "a segment a crash left unsealed did not seal at its "
                  "recovered boundary");
                ledger_.sealed(segment.generation);
                segment.expected = sealed.expected;
                ++recovered_sealed_;
                if (hooks_.acknowledged) co_await hooks_.acknowledged();
                co_await read_back(segment, true);
                sealed_any = true;
            }
        }
        co_return true;
    }

    seastar::future<> read_back_all() {
        for (auto& segment : segments_) {
            const auto own = take(
              co_await drive_.lifecycle(
                files_.exists(take(paths_.segment(0, named(segment))))));
            const auto marked = take(
              co_await drive_.lifecycle(
                files_.exists(take(paths_.deleting(0, named(segment))))));
            require(!(own && marked), "a segment is under both of its names");
            static_cast<void>(ledger_.named(
              segment.generation,
              own      ? name::own
              : marked ? name::deleting
                       : name::absent));
            if (own) {
                co_await read_back(segment, true);
            } else {
                static_cast<void>(ledger_.image_missing(segment.generation));
            }
        }
    }
    // Reported requests are checked in the device's data file only after a
    // start or once the segment is sealed or recovered: before that a run may
    // keep them unwritten.
    seastar::future<> read_back(held& segment, bool started) {
        // Everything a reader may be shown.
        constexpr std::uint64_t everything = 1U << 20U;
        auto* table = engine_->table();
        const auto life = table->life(segment.context);
        const bool image = started || !life || *life == segment_life::sealed
                           || *life == segment_life::recovering;
        if (
          life ? segment_admits_readers(*life)
               : static_cast<bool>(segment.expected)) {
            auto opened = co_await drive_.lifecycle(table->open_session(
              segment.context,
              lifecycle::sight(everything),
              budgets_.readers,
              work_,
              segment.expected ? &*segment.expected : nullptr));
            if (opened) {
                std::deque<std::string> kept;
                std::vector<engine_ledger::read_batch> batches;
                segment_read_position from{
                  model::range_logical_end{100}, std::nullopt};
                auto stop = segment_read_stop::limit;
                while (stop == segment_read_stop::limit) {
                    auto read = co_await lifecycle::read_from(
                      *opened, from, byte_count{1_MiB}, drive_);
                    for (const auto& batch : read.batches) {
                        kept.push_back(flat(batch.bytes));
                        batches.push_back(
                          {batch.logical.begin().value(), kept.back()});
                    }
                    // A read that returns nothing and no end went nowhere.
                    stop = read.batches.empty()
                               && read.stop == segment_read_stop::limit
                             ? segment_read_stop::failed
                             : read.stop;
                    from = read.next;
                }
                static_cast<void>(ledger_.read_back(
                  segment.generation,
                  batches,
                  everything,
                  stop == segment_read_stop::end_of_segment
                    || stop == segment_read_stop::short_of_visibility));
            }
        }
        if (!image) co_return;
        const auto data = take(
          paths_.segment_file(0, named(segment), local_segment_file::data));
        if (!take(co_await drive_.lifecycle(files_.exists(data)))) {
            static_cast<void>(ledger_.image_missing(segment.generation));
            co_return;
        }
        static_cast<void>(ledger_.image_back(
          segment.generation,
          co_await store_contract::read_all_bytes(files_, data, drive_)));
    }

    Backend& files_;
    Owner& owner_;
    std::array<local_device_spec, 1> devices_;
    const engine_budgets& budgets_;
    Driver drive_;
    Timer& timer_;
    Step step_;
    local_paths paths_;
    seastar::abort_source abort_;
    // The account of the operations the driver awaits one at a time.
    codec::cooperative_work work_{codec::limits::defaults(), abort_};
    engine_ledger ledger_;
    std::uint32_t life_{0};
    // This life's cut, whether the device's changes are counted yet, and
    // its count where the counting began.
    std::optional<std::uint64_t> cut_;
    bool counting_{false};
    std::uint64_t base_{0};
    std::deque<held> segments_;
    std::deque<offered> outstanding_;
    std::vector<seastar::future<>> abandoned_;
    std::vector<recovery_catalog_entry> catalog_;
    std::optional<lifecycle::told> heard_;
    engines::leased_engine<engine_type> engine_;
    history_hooks hooks_;
    history_settings settings_;
    std::uint32_t most_writable_{0};
    // The last life ended in a crash; the owner decisions its recovered
    // seals are made under, one each; and the segments sealed so.
    bool crashed_{false};
    std::uint64_t decided_{0};
    std::uint32_t recovered_sealed_{0};
    std::uint32_t temporaries_{0}, given_up_{0}, refused_space_{0};
    // The sampler, and its pass in flight; `held_back_` while one is waited
    // for. `started_` from the engine's start to its stop or crash, while its
    // passes run and its WAL's files are counted.
    std::unique_ptr<space_sampler> sampler_{sampler()};
    std::optional<seastar::future<>> passing_;
    bool started_{false}, held_back_{false};
    unsigned since_pass_{0};
    std::uint64_t rotations_{0};
    // The device's changes when its WAL files were last counted.
    std::uint64_t looked_{0};
    // This life told a failure for want of space.
    bool failed_for_space_{false};
};

template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer,
  typename Step>
seastar::future<history_report> run_history(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  const engine_budgets& budgets,
  Driver drive,
  Timer& timer,
  Step step,
  const engine_history& history,
  history_cuts cuts,
  history_hooks hooks = {},
  history_settings settings = {}) {
    history_run<Clock, Backend, Owner, Driver, Timer, Step> run{
      files, owner, spec, budgets, drive, timer, step};
    co_return co_await run.run(
      history, cuts, std::move(hooks), std::move(settings));
}

} // namespace kwaque::storage::testing::engine_history_contract
