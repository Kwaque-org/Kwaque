#pragma once

#include "src/base/units.h"
#include "src/broker/metadata_event.h"
#include "src/broker/metadata_start.h"
#include "src/broker/pressure_episodes.h"
#include "src/broker/shard_metadata.h"
#include "src/codec/cooperative.h"
#include "src/metadata/apply.h"
#include "src/metadata/commands.h"
#include "src/metadata/group_machine.h"
#include "src/metadata/service.h"
#include "src/model/identity.h"
#include "src/model/topic_policy.h"
#include "src/raft/journal.h"
#include "src/raft/journal_charge.h"
#include "src/raft/journal_types.h"
#include "src/raft/tests/journal_contract.h"
#include "src/resource/resource_manager.h"
#include "src/resource/workload_class.h"
#include "src/runtime/deadlines.h"
#include "src/runtime/error.h"
#include "src/runtime/file.h"
#include "src/runtime/first_failure.h"
#include "src/runtime/testing/reactor_tasks.h"
#include "src/runtime/time.h"
#include "src/simulation/environment.h"
#include "src/simulation/fake_file.h"
#include "src/simulation/fake_file_test_support.h"
#include "src/simulation/scheduler_driver.h"
#include "src/simulation/shard_set.h"
#include "src/simulation/tests/journal_simulation.h"
#include "src/simulation/tests/local_store_fixture.h"
#include "src/simulation/virtual_shard.h"
#include "src/storage/device_latch.h"
#include "src/storage/local_paths.h"
#include "src/storage/local_types.h"
#include "src/storage/tests/engine_budgets.h"
#include "src/storage/workload_budget.h"

#include <seastar/core/future.hh>
#include <seastar/core/scheduling.hh>
#include <seastar/core/shared_ptr.hh>
#include <seastar/core/smp.hh>
#include <seastar/core/thread.hh>

#include <array>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <optional>
#include <source_location>
#include <span>
#include <stdexcept>
#include <string>
#include <type_traits>
#include <utility>
#include <vector>

namespace kwaque::resource {
// A manager for another shard of the same reactor, which has the metrics of one
// alone.
class resource_manager_test_access final {
public:
    [[nodiscard]] static std::unique_ptr<resource_manager>
    beside(const resource_manager& first) {
        auto made = std::make_unique<resource_manager>(first.handles_);
        for (const auto of : all_workload_classes)
            made->memory_admissions_[workload_index(of)].emplace(
              made->handles_.config().budget(of).value());
        made->state_ = resource_manager_state::started;
        return made;
    }
};
} // namespace kwaque::resource

namespace kwaque::simulation::testing {

// A broker's metadata over several shards of one simulated world: each has its
// journal on the one device, and calls the others as the broker's do, with the
// delays and the units of real ones.
class metadata_plane final {
public:
    using metadata_type
      = broker::shard_metadata<fake_file_system, simulation::shard_set>;
    using service = metadata_type::service;
    struct options final {
        std::uint16_t shards{1};
        std::uint32_t ring{8};
        // Of each group between any two shards. As many as a call's own queue
        // has.
        std::uint32_t units{1};
        // Of those that ask the ledger, where they are to have fewer.
        std::optional<std::uint32_t> install_units{};
        bool reorder{true};
        std::uint64_t seed{1};
        // Of every shard's groups.
        byte_count state{1_MiB};
        // Commands have a scheduling group of their own; else they run at once,
        // in the turn of whoever asks on their shard.
        bool apart{true};
        // What each write takes.
        std::optional<runtime::monotonic_duration> write_takes{};
        // What each way between two shards takes, at the least.
        std::optional<runtime::monotonic_duration> hop_takes{};
        std::uint32_t files{4};
        // Of the pages that a crash finds unsynchronized, how many in a
        // hundred it keeps.
        std::uint8_t kept{0};
    };

    // In a thread.
    explicit metadata_plane(const options& how)
      : how_(how)
      , environment_(make(how))
      , runs_(seastar::create_scheduling_group("commands", 100).get())
      , root_(raft::testing::must(runtime::file_path::make("/kwaque/store")))
      , paths_(raft::testing::must(storage::local_paths::make(root_)))
      , parts_(how.shards) {
        environment_->start().get();
        for (auto& group : groups_)
            group = seastar::create_smp_service_group(
                      {.max_nonlocal_requests = 1})
                      .get();
        for (std::uint32_t shard = 0; shard != how.shards; ++shard) {
            const auto path = directory(shard);
            auto& files = environment_->file_system();
            raft::testing::must(run(files.create_directories(path)));
            // Durable, as an installation leaves them.
            for (auto at = path; at.value().size() > root_.value().size();
                 at = storage::local_parent_path(at))
                raft::testing::must(
                  run(files.sync_directory(storage::local_parent_path(at))));
        }
        // The store's own place is there before any store is.
        auto& device = environment_->file_system();
        raft::testing::must(
          fake_file_test_access::sync_directory(
            device,
            raft::testing::must(
              fake_file_test_access::resolve(device, "/kwaque"))));
        peers_.at.assign(how.shards, nullptr);
        broker::readiness_hook ignored;
        readiness_ = std::move(ignored);
    }
    ~metadata_plane() {
        close();
        run(environment_->stop());
        for (const auto& group : groups_)
            seastar::destroy_smp_service_group(*group).get();
        seastar::destroy_scheduling_group(runs_).get();
    }
    metadata_plane(const metadata_plane&) = delete;
    metadata_plane& operator=(const metadata_plane&) = delete;

    // Drives the world until it is done. One that has not ended after more
    // events than anything here takes waits for good.
    template<typename T>
    T run(seastar::future<T> pending) {
        for (unsigned steps = 0, idle = 0;; ++steps) {
            runtime::testing::drain_reactor_tasks().get();
            if (pending.available()) break;
            const bool still = environment_->event_scheduler().pending_events()
                               == 0;
            idle = still ? idle + 1 : 0;
            if (steps == most_steps || idle == 1'000)
                throw scheduler_liveness_error{};
            step();
        }
        if constexpr (std::is_void_v<T>)
            pending.get();
        else
            return pending.get();
    }
    // One event of the world, as the shard that it is of, or the power going.
    void step() {
        if (events_left == 0U) return lose_power();
        turn();
        if (events_left) --*events_left;
    }
    // Every shard's writes end where they are, and what they do next fails.
    void lose_power() {
        events_left.reset();
        if (std::exchange(down_, true)) return;
        auto gone = environment_->file_system().crash();
        for (;;) {
            runtime::testing::drain_reactor_tasks().get();
            if (gone.available()) break;
            turn();
        }
        raft::testing::must(gone.get());
    }
    [[nodiscard]] bool down() const noexcept { return down_; }
    // The next start finds what was durable. Whatever was left of this life
    // ends first.
    void power_back() {
        events_left.reset();
        end_all(false);
        serving_ = down_ = false;
        environment_->file_system().power_on();
    }
    // Lets that much time go by, or as much of it as there is power.
    void pass(runtime::monotonic_duration span) {
        struct alarm final : runtime::wheel_entry {
            alarm() noexcept
              : wheel_entry([](runtime::wheel_entry& entry) noexcept {
                  static_cast<alarm&>(entry).rung = true;
              }) {}
            bool rung{false};
        } until;
        const runtime::deadlines_handle deadlines{environment_->deadlines()};
        static_cast<void>(deadlines.arm(
          until,
          deadlines.now().checked_add(span).value(),
          runtime::deadline_wheel::precision::exact));
        while (!until.rung)
            step();
    }
    // Runs `what` as that shard, until what it answers is there.
    template<typename Func>
    auto on(std::uint32_t shard, Func what) {
        return run(asked(shard, std::move(what)));
    }
    // The same, not waited for.
    template<typename Func>
    auto asked(std::uint32_t shard, Func what) {
        return environment_->shards().control(shard, std::move(what));
    }

    // Makes every shard's journal, once, and then has every shard serve.
    void start() {
        for (std::uint32_t shard = 0; shard != how_.shards; ++shard)
            if (!made_)
                on(shard, [this, shard] {
                    return seastar::async([this, shard] {
                        open(shard);
                        static_cast<void>(at(shard).read().get());
                        accept(at(shard).create().get());
                        raft::testing::must(at(shard).close().get());
                        end(shard);
                    });
                });
        made_ = true;
        std::vector<broker::metadata_read> found(how_.shards);
        for (std::uint32_t shard = 0; shard != how_.shards; ++shard)
            on(shard, [this, shard, &found] {
                return seastar::async([this, shard, &found] {
                    open(shard);
                    accept(at(shard).read().get());
                    found[shard] = at(shard).found();
                });
            });
        for (std::uint32_t shard = 0; shard != how_.shards; ++shard)
            on(shard, [this, shard, &found] {
                return seastar::async([this, shard, &found] {
                    accept(at(shard).serve(found).get());
                });
            });
        if (before_open) before_open();
        for (std::uint32_t shard = 0; shard != how_.shards; ++shard)
            on(shard, [this, shard] { at(shard).open(); });
        serving_ = true;
    }
    // False where the power went meanwhile.
    [[nodiscard]] bool try_start() {
        try {
            start();
        } catch (...) {
            if (!down_) throw;
        }
        return !down_;
    }
    // As a broker stops: every shard is told first, then all end at once.
    void close() {
        // One that did not come to serve ends as it is.
        if (!std::exchange(serving_, false)) return end_all(false);
        stop_requests();
        end_all(true);
    }

    void stop_requests() {
        for (std::uint32_t shard = 0; shard != how_.shards; ++shard)
            on(shard, [this, shard] { at(shard).request_abort(); });
    }

    // Only as that shard.
    [[nodiscard]] metadata_type& at(std::uint32_t shard) {
        return *parts_.at(shard).metadata;
    }
    [[nodiscard]] service& requests(std::uint32_t shard) {
        return *at(shard).requests();
    }
    [[nodiscard]] std::uint32_t shards() const noexcept { return how_.shards; }
    [[nodiscard]] environment& world() noexcept { return *environment_; }
    [[nodiscard]] seastar::scheduling_group runs() const noexcept {
        return runs_;
    }
    // Of each shard, from the next start on.
    void give(byte_count state) noexcept { how_.state = state; }
    // Until no call is under way on any shard, whoever left it, and every
    // command that was accepted is applied.
    void quiet() {
        const auto still = [this] {
            for (std::uint32_t shard = 0; shard != how_.shards; ++shard) {
                const virtual_shard_turn turn{shard};
                if (requests(shard).under_way() != 0) return false;
                for (const auto& id : broker::groups_of(
                       {.shard = shard,
                        .shards = how_.shards,
                        .ring_size = how_.ring})) {
                    const auto group = raft::testing::must(
                      at(shard).log()->group(id));
                    if (group->applied() != group->accepted_index())
                        return false;
                }
            }
            return true;
        };
        for (unsigned steps = 0;; ++steps) {
            runtime::testing::drain_reactor_tasks().get();
            if (down_ || still()) return;
            if (steps == most_steps) throw scheduler_liveness_error{};
            step();
        }
    }
    // Until every shard has told the ledger of all that there is.
    void settle() {
        for (unsigned looks = 0;; ++looks) {
            if (looks == 10'000) throw scheduler_liveness_error{};
            bool told = true;
            for (std::uint32_t shard = 0; shard != how_.shards; ++shard)
                told = on(
                         shard,
                         [this, shard] {
                             return requests(shard).on_their_way().told();
                         })
                       && told;
            if (told) return;
        }
    }

private:
    void turn() {
        // What runs already is of the first shard, and not of the event's.
        runtime::testing::drain_reactor_tasks().get();
        scheduler_driver_detail::run_next_turn(
          environment_->event_scheduler(), 1)
          .get();
    }
    // All at once; each has to end well where there was power.
    void end_all(bool well) {
        std::vector<seastar::future<>> ended;
        for (std::uint32_t shard = 0; shard != how_.shards; ++shard)
            if (parts_[shard].metadata)
                ended.push_back(asked(shard, [this, shard, well] {
                    return seastar::async([this, shard, well] {
                        const auto told = at(shard).close().get();
                        end(shard);
                        if (well && !down_) raft::testing::must(told);
                    });
                }));
        for (auto& one : ended)
            run(std::move(one));
    }
    static constexpr unsigned most_steps = 2'000'000;
    struct part final {
        std::unique_ptr<resource::resource_manager> manager;
        std::unique_ptr<storage::workload_budget> budget, state;
        std::unique_ptr<metadata_type> metadata;
    };
    static std::unique_ptr<environment> make(const options& how) {
        auto values = local_store_fixture::config_values(
          {.long_run = true, .seed = how.seed},
          local_store_fixture::store_profile);
        if (how.kept != 0)
            values.file.crash_policy = fake_crash_policy{
              .data_percent = how.kept};
        if (how.write_takes) {
            values.file.write_latency_min = *how.write_takes;
            values.file.write_latency_mean = *how.write_takes;
        }
        values.virtual_shards = how.shards;
        values.cross_shard_calls.units_per_pair = how.units;
        values.cross_shard_calls.reorder = how.reorder;
        if (how.hop_takes) {
            values.cross_shard_calls.minimum_nanoseconds
              = how.hop_takes->nanoseconds();
            values.cross_shard_calls.fast_nanoseconds
              = values.cross_shard_calls.slow_nanoseconds
              = 2 * how.hop_takes->nanoseconds();
        }
        return local_store_fixture::take(
          environment::make(
            local_store_fixture::take(
              environment_config::make(std::move(values)))));
    }
    void accept(const std::optional<broker::metadata_refusal>& refused) const {
        // As it has to be where the power went.
        if (refused && down_) throw std::runtime_error{refused->text};
        if (refused)
            raft::testing::fail_case(
              "a start was refused: " + refused->text,
              std::source_location::current());
    }
    [[nodiscard]] runtime::file_path directory(std::uint32_t shard) const {
        return raft::testing::must(paths_.journal(shard));
    }
    [[nodiscard]] seastar::smp_service_group group(std::size_t kind) const {
        return *groups_.at(kind);
    }

    // In a thread, as that shard.
    void end(std::uint32_t shard) {
        auto& one = parts_[shard];
        one.metadata.reset();
        one.budget.reset();
        one.state.reset();
        if (one.manager) one.manager->stop().get();
        one.manager.reset();
    }
    void open(std::uint32_t shard) {
        auto& one = parts_[shard];
        if (shard != 0) {
            one.manager = resource::resource_manager_test_access::beside(
              environment_->resource_manager());
        }
        auto& manager = one.manager ? *one.manager
                                    : environment_->resource_manager();
        auto config = raft::testing::journal_simulation::short_files();
        config.ring_size = how_.ring;
        config.files = how_.files;
        config.groups = (how_.ring + how_.shards - 1) / how_.shards + 1;
        config.pending_proposal_bytes = byte_count{512_KiB};
        config.history_bytes = raft::journal::least_history(config);
        const auto cut = storage::testing::manager_cut(manager);
        const auto of = resource::workload_class::metadata;
        const auto whole = manager.hard_budget(of);
        const auto held = raft::testing::must(
          raft::journal_charge(*cut(of, {64, whole, 64}), config));
        one.budget = cut(
          of,
          {static_cast<std::uint32_t>(held.tasks),
           held.bytes,
           static_cast<std::uint32_t>(held.handles)});
        one.state = cut(of, {1, how_.state, 1});
        one.metadata = std::make_unique<metadata_type>(metadata_type::providers{
          .files = &environment_->file_system(),
          .root = root_,
          .directory = directory(shard),
          .owner = storage::local_store_context::make(
                     raft::testing::numbered<model::cluster_id>(1),
                     raft::testing::voter(7).broker,
                     raft::testing::numbered<storage::device_store_id>(3),
                     shard)
                     .value(),
          .shards = how_.shards,
          .maximum_batch = byte_count{1'052'672},
          .config = config,
          .budget = one.budget.get(),
          .state = one.state.get(),
          .low_on_memory = []() noexcept { return false; },
          .latch = seastar::make_lw_shared<storage::device_latch>(),
          .commits = seastar::current_scheduling_group(),
          .deadlines = runtime::deadlines_handle{environment_->deadlines()},
          .wall_clock =
            []() noexcept {
                committed_in = seastar::current_scheduling_group();
                return runtime::wall_time{1'767'225'600'000'000'001};
            },
          .entropy =
            [this](std::span<std::uint8_t, 16> into) noexcept {
                environment_->identity_entropy().fill(into);
            },
          .started_before =
            [](codec::cooperative_work&) {
                return seastar::make_ready_future<runtime::result<bool>>(false);
            },
          .failed =
            [this, shard](const runtime::first_failure& why) noexcept {
                ++failures;
                failure = "shard " + std::to_string(shard)
                          + (down_ ? ", with no power: " : ": ")
                          + (why.error() ? why.error()->render()
                                         : std::string{"an exception"});
            },
          .decided = [this](
                       raft::log_index,
                       const metadata::decision&) noexcept { ++decisions; },
          .commanded =
            [this](const metadata::applied_command& what) noexcept {
                const seastar::memory::scoped_critical_alloc_section aside;
                commands.push_back(
                  {metadata::kind_of(what.what.body),
                   what.answer,
                   what.topic,
                   broker::line_of(what).value_or("")});
            },
          .producer_expiration = runtime::duration_of(std::chrono::hours{24}),
          .producers_used = {},
          .readiness = &readiness_,
          .control = 1,
          .calls = &environment_->shards(),
          .others = &peers_,
          .groups
          = {group(0), group(1), group(2), group(3), group(4), {how_.units, how_.units, how_.units, how_.units, how_.install_units.value_or(how_.units)}},
          .runs = how_.apart ? runs_ : seastar::current_scheduling_group(),
          .topic_defaults
          = model::topic_policy::make(model::standard_topic_policy).value(),
          .empty_segment_takes = [](byte_count segment) { return segment; }});
    }

public:
    unsigned failures{0};
    // Told by any shard.
    std::uint64_t decisions{0};
    struct told_command final {
        metadata::command_kind kind;
        metadata::command_answer answer;
        model::topic_id topic;
        std::string line;
    };
    std::vector<told_command> commands;
    // What the last of them was.
    std::string failure;
    // Between the last shard's start and the first one's opening.
    std::function<void()> before_open;
    // Of the world, before the power goes.
    std::optional<std::uint64_t> events_left;
    // Where the newest command was made.
    static inline seastar::scheduling_group committed_in;

private:
    options how_;
    std::unique_ptr<environment> environment_;
    seastar::scheduling_group runs_;
    std::array<std::optional<seastar::smp_service_group>, 5> groups_;
    runtime::file_path root_;
    storage::local_paths paths_;
    service::peers peers_;
    broker::readiness_hook readiness_;
    std::vector<part> parts_;
    bool made_{false}, serving_{false}, down_{false};
};

} // namespace kwaque::simulation::testing
