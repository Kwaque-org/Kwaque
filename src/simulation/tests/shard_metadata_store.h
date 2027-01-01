#pragma once

#include "src/base/readiness.h"
#include "src/base/units.h"
#include "src/broker/metadata_start.h"
#include "src/broker/pressure_episodes.h"
#include "src/broker/shard_metadata.h"
#include "src/codec/cooperative.h"
#include "src/codec/limits.h"
#include "src/metadata/apply.h"
#include "src/metadata/producer_expiry.h"
#include "src/raft/journal.h"
#include "src/raft/journal_charge.h"
#include "src/raft/journal_directory.h"
#include "src/raft/journal_files.h"
#include "src/raft/journal_recovery.h"
#include "src/raft/journal_types.h"
#include "src/raft/single_voter.h"
#include "src/raft/tests/journal_harness.h"
#include "src/resource/workload_class.h"
#include "src/runtime/cross_shard.h"
#include "src/runtime/error.h"
#include "src/runtime/file.h"
#include "src/runtime/first_failure.h"
#include "src/runtime/time.h"
#include "src/simulation/fake_file.h"
#include "src/simulation/tests/journal_simulation.h"
#include "src/storage/device_latch.h"
#include "src/storage/local_paths.h"
#include "src/storage/local_types.h"
#include "src/storage/workload_budget.h"

#include <seastar/core/abort_source.hh>
#include <seastar/core/future.hh>
#include <seastar/core/scheduling.hh>
#include <seastar/core/shared_ptr.hh>
#include <seastar/core/smp.hh>
#include <seastar/util/critical_alloc_section.hh>
#include <seastar/util/later.hh>

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <functional>
#include <memory>
#include <optional>
#include <source_location>
#include <span>
#include <string>
#include <utility>
#include <vector>

namespace kwaque::simulation::testing {
namespace journal_simulation = raft::testing::journal_simulation;
using journal_simulation::simulated;
using raft::testing::must;

// The shards of such a store, whose calls to each other run where they are
// made.
class shards_of_one final {
public:
    // All of them the default one: these calls stay on their shard.
    [[nodiscard]] static metadata::service_groups lanes() {
        const auto one = seastar::default_smp_service_group();
        return {one, one, one, one, one, {64, 64, 64, 64, 64}};
    }
    shards_of_one(std::uint32_t here, std::uint32_t count) noexcept
      : here_(here)
      , count_(count) {}
    [[nodiscard]] unsigned current() const noexcept { return here_; }
    [[nodiscard]] unsigned count() const noexcept { return count_; }
    template<typename Func, typename... Args>
    auto invoke_on(
      seastar::shard_id, seastar::smp_service_group, Func func, Args... args) {
        return runtime::detail::invoke_inline(
          runtime::detail::bind_arguments(std::move(func), std::move(args)...));
    }

private:
    std::uint32_t here_, count_;
};

// Every shard's metadata of one store, on one simulated device and one reactor
// shard, as the broker composes and starts them.
class metadata_store final {
public:
    using metadata_type
      = broker::shard_metadata<fake_file_system, shards_of_one>;
    struct part final {
        std::unique_ptr<storage::workload_budget> budget, state;
        storage::device_latch_ptr latch;
        std::unique_ptr<shards_of_one> calls;
        std::unique_ptr<metadata_type> metadata;
        // What its last read told.
        broker::metadata_read found;
        // Failures told, and whether a start ever ran on the shard's store.
        unsigned failures{0};
        bool started{false};
    };

    explicit metadata_store(
      const simulated& on, std::uint32_t shards = 2, std::uint32_t ring = 8)
      : with(on)
      , config(journal_simulation::short_files())
      , paths_(must(storage::local_paths::make(on.root))) {
        lay_out(shards, ring);
        for (std::uint32_t shard = 0; shard != shards; ++shard) {
            const auto path = directory(shard);
            must(done(with.files.create_directories(path)));
            for (auto at = path; at != with.root;
                 at = storage::local_parent_path(at))
                must(done(
                  with.files.sync_directory(storage::local_parent_path(at))));
        }
    }
    ~metadata_store() { end(); }
    metadata_store(const metadata_store&) = delete;
    metadata_store& operator=(const metadata_store&) = delete;

    // The configuration of the next start, with none running.
    void lay_out(
      std::uint32_t shards,
      std::uint32_t ring,
      std::optional<std::uint32_t> groups = std::nullopt) {
        end();
        config.ring_size = ring;
        config.groups = groups.value_or((ring + shards - 1) / shards + 1);
        // Three shards' journals fit one shard's memory.
        config.pending_proposal_bytes = byte_count{512_KiB};
        config.history_bytes = byte_count{
          raft::journal::least_history(config).value() + spare_history.value()};
        if (parts.size() < shards) parts.resize(shards);
        shards_ = shards;
        services.at.assign(shards, nullptr);
        for (auto& one : parts) {
            one.latch = seastar::make_lw_shared<storage::device_latch>();
            const auto cut = [this](storage::workload_budget_limits limits) {
                return storage::cut_budget(
                  with.manager.acquire_workload(
                    resource::workload_class::metadata),
                  limits);
            };
            const auto held = must(
              raft::journal_charge(
                *cut(
                  {64,
                   with.manager.hard_budget(resource::workload_class::metadata),
                   64}),
                config));
            one.budget.reset();
            one.budget = cut(
              {static_cast<std::uint32_t>(held.tasks),
               held.bytes,
               static_cast<std::uint32_t>(held.handles)});
            one.state.reset();
            one.state = cut({1, state_bytes, 1});
        }
    }

    template<typename T>
    T done(seastar::future<T> pending) {
        return with.drive.lifecycle(std::move(pending)).get();
    }

    [[nodiscard]] runtime::file_path directory(std::uint32_t shard) const {
        return must(paths_.journal(shard));
    }
    [[nodiscard]] runtime::file_path
    path(std::uint32_t shard, std::uint32_t file) const {
        return storage::local_child_path(
                 directory(shard), raft::journal_file_name(file))
          .value();
    }
    [[nodiscard]] storage::local_store_context
    owner(std::uint32_t shard) const {
        return with.owner_of(shard);
    }

    // A shard's metadata in a new life of the process, closed before another.
    metadata_type& open(std::uint32_t shard) {
        auto& one = parts.at(shard);
        end(shard);
        one.calls = std::make_unique<shards_of_one>(shard, shards_);
        one.metadata = std::make_unique<metadata_type>(
          typename metadata_type::providers{
            .files = &with.files,
            .root = with.root,
            .directory = directory(shard),
            .owner = owner(shard),
            .shards = shards_,
            .maximum_batch = maximum_batch,
            .config = config,
            .budget = one.budget.get(),
            .state = one.state.get(),
            .low_on_memory =
              []() noexcept { return reads_left == 0 || reads_left-- == 0; },
            .latch = one.latch,
            .commits = seastar::current_scheduling_group(),
            .deadlines = with.deadlines,
            .wall_clock = []() noexcept { return clock; },
            .entropy =
              [this](std::span<std::uint8_t, 16> into) noexcept {
                  for (auto& byte : into)
                      byte = static_cast<std::uint8_t>(drawn_() >> 24U);
              },
            .started_before =
              [&one](codec::cooperative_work&) {
                  return seastar::make_ready_future<runtime::result<bool>>(
                    one.started);
              },
            .failed =
              [&one](const runtime::first_failure&) noexcept {
                  ++one.failures;
              },
            .decided =
              [this](
                raft::log_index at, const metadata::decision& what) noexcept {
                  const seastar::memory::scoped_critical_alloc_section aside;
                  decided.emplace_back(at, what);
              },
            .producer_expiration = producer_expiration,
            .producers_used =
              [this](std::vector<metadata::idle_producer> asked) {
                  // As from other shards.
                  return seastar::yield().then(
                    [this, asked = std::move(asked)] {
                        return used ? used(asked)
                                    : runtime::result<
                                        metadata::producer_expiry::in_use>{};
                    });
              },
            .readiness = &readiness,
            .control = 1,
            .calls = one.calls.get(),
            .others = &services,
            .groups = shards_of_one::lanes(),
            .runs = seastar::current_scheduling_group(),
            .topic_defaults
            = model::topic_policy::make(model::standard_topic_policy).value(),
            .empty_segment_takes = [](byte_count segment) { return segment; }});
        return *one.metadata;
    }
    [[nodiscard]] metadata_type& at(std::uint32_t shard) {
        return *parts.at(shard).metadata;
    }
    // Reads the shard's journal into another machine, with none serving, and
    // changes nothing.
    template<typename Machine>
    raft::journal_report read_into(std::uint32_t shard, Machine& machine) {
        end(shard);
        auto& one = parts.at(shard);
        const raft::journal_reading reading{owner(shard), config, true};
        raft::journal_directory<fake_file_system> files{
          with.files, with.root, directory(shard), one.latch, reading};
        seastar::abort_source never;
        codec::cooperative_work work{codec::limits::defaults(), never};
        auto opened = must(done(files.open(*one.budget, work)));
        auto replay = raft::single_voter<Machine>::replaying(
          machine, files.reader());
        const auto found = must(done(
          raft::read_journal(
            std::move(opened), reading, *one.budget, &replay, work)));
        with.drive.lifecycle(found->close()).get();
        return found->report();
    }
    // What the shard's read says, in a new life.
    std::optional<broker::metadata_refusal> read(std::uint32_t shard) {
        auto refused = done(open(shard).read());
        if (!refused) note(shard);
        return refused;
    }
    // What a shard's read told, of one that was read by itself.
    void note(std::uint32_t shard) {
        const seastar::memory::scoped_critical_alloc_section aside;
        parts.at(shard).found = at(shard).found();
    }
    // Every shard's read, and then every shard's journal made that has none.
    void make() {
        for (std::uint32_t shard = 0; shard != shards_; ++shard)
            static_cast<void>(read(shard));
        for (std::uint32_t shard = 0; shard != shards_; ++shard)
            if (at(shard).unmade()) accept(done(at(shard).create()));
        end();
    }
    // Every shard serves.
    void serve() {
        for (std::uint32_t shard = 0; shard != shards_; ++shard)
            accept(read(shard));
        for (std::uint32_t shard = 0; shard != shards_; ++shard)
            go_on(shard);
        for (std::uint32_t shard = 0; shard != shards_; ++shard)
            at(shard).open();
    }
    // One that was read, by what the others' last reads told: what one that was
    // not read would have, where that is all that matters of it.
    void go_on(std::uint32_t shard) {
        accept(done(at(shard).serve(found())));
        parts[shard].started = true;
    }
    [[nodiscard]] std::vector<broker::metadata_read> found() const {
        std::vector<broker::metadata_read> all;
        for (std::uint32_t shard = 0; shard != shards_; ++shard) {
            auto one = parts[shard].found;
            one.vnodes.clear();
            for (const auto& id : broker::groups_of(
                   {.shard = shard,
                    .shards = shards_,
                    .ring_size = config.ring_size}))
                if (id.kind == raft::group_kind::vnode)
                    one.vnodes.push_back(id.number);
            all.push_back(std::move(one));
        }
        return all;
    }
    static void accept(const std::optional<broker::metadata_refusal>& refused) {
        if (refused)
            raft::testing::fail_case(
              "a start was refused: " + refused->text,
              std::source_location::current());
    }
    runtime::result<void> close(std::uint32_t shard) {
        return done(at(shard).close());
    }
    // Closes what is open, whatever it answers.
    void end(std::uint32_t shard) {
        auto& one = parts.at(shard);
        if (!one.metadata) return;
        static_cast<void>(done(one.metadata->close()));
        one.metadata.reset();
    }
    void end() {
        for (std::uint32_t shard = 0; shard != parts.size(); ++shard)
            end(shard);
    }
    // After the power went, or as it goes: the next life finds what was
    // durable.
    void lose_power() {
        with.drive.supply->down = true;
        must(with.drive.drive.lifecycle(with.files.crash()).get());
        power_back();
    }
    void power_back() {
        end();
        for (auto& one : parts)
            one.latch = seastar::make_lw_shared<storage::device_latch>();
        with.drive.supply->cut.reset();
        with.drive.supply->events.reset();
        with.drive.supply->down = false;
        with.files.power_on();
    }

    // The names in a shard's directory, in order.
    std::vector<std::string> names(std::uint32_t shard) {
        std::vector<std::string> found;
        auto cursor = must(done(with.files.open_directory(directory(shard))));
        for (bool end = false; !end;) {
            const auto page = must(done(cursor.next({})));
            end = page.end();
            for (const auto& entry : page.entries())
                found.emplace_back(entry.name.value());
        }
        must(done(cursor.close()));
        std::ranges::sort(found);
        return found;
    }

    const simulated& with;
    raft::journal_config config;
    // Of every shard's groups, from the next lay_out() on.
    byte_count state_bytes{256_KiB};
    byte_count maximum_batch{1'052'672};
    // Above the least of its histories, for every shard's journal from then on.
    byte_count spare_history;
    // Records and snapshots that a read is given before its shard has little
    // memory left.
    static inline std::uint64_t reads_left{UINT64_MAX};
    typename metadata_type::service::peers services;
    std::vector<part> parts;
    // Held and let go, in turn.
    std::vector<bool> ceilings;
    broker::readiness_hook readiness{
      [this](readiness_reason, bool held, readiness_devices) noexcept {
          ceilings.push_back(held);
      }};
    static inline runtime::wall_time clock{1'767'225'600'000'000'001};
    runtime::monotonic_duration producer_expiration{
      runtime::duration_of(std::chrono::hours{24})};
    // Of producers that the state has not heard of, those that some shard has.
    std::function<runtime::result<metadata::producer_expiry::in_use>(
      std::span<const metadata::idle_producer>)>
      used;
    // Told by any shard, in all its lives.
    std::vector<std::pair<raft::log_index, metadata::decision>> decided;

private:
    storage::local_paths paths_;
    std::uint32_t shards_{0};
    journal_simulation::numbers drawn_{7};
};

} // namespace kwaque::simulation::testing
