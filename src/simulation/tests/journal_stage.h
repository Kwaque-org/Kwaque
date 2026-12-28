#pragma once

#include "src/base/units.h"
#include "src/bytes/fragmented_buffer.h"
#include "src/raft/group_log.h"
#include "src/raft/group_snapshots.h"
#include "src/raft/journal.h"
#include "src/raft/journal_creation.h"
#include "src/raft/journal_files.h"
#include "src/raft/journal_reclaim.h"
#include "src/raft/single_voter.h"
#include "src/raft/tests/journal_harness.h"
#include "src/raft/tests/journal_machine.h"
#include "src/runtime/error.h"
#include "src/runtime/first_failure.h"
#include "src/simulation/fake_file.h"
#include "src/simulation/tests/journal_simulation.h"

#include <seastar/core/abort_source.hh>
#include <seastar/core/future.hh>
#include <seastar/core/scheduling.hh>

#include <boost/test/unit_test.hpp>

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <optional>
#include <set>
#include <string>
#include <utility>
#include <vector>

namespace kwaque::raft::testing::journal_simulation {

// A shard's journal with everything over it, as a broker runs them: the machine
// of its groups, their driver, their snapshots, and what gives its room back.
class journal_stage final {
public:
    using driver = single_voter<table_machine>;
    using snapshots_of = group_snapshots<fake_file_system>;
    struct options final {
        std::uint32_t groups{2};
        // Whether room is given back by itself.
        bool reclaims{true};
        std::size_t objects_a_page{4088};
        // See table_machine.
        table_machine::places* placed{nullptr};
        // Called once a start serves, before anything more is written.
        std::function<void(const journal_stage&)> served{};
    };

    journal_stage(
      const simulated& on, const journal_config& config, options how)
      : with(on)
      , how_(std::move(how))
      , shard(on.journal(
          config,
          {.free_files = config.files - 1, .terms_are_numbers = true})) {
        must(shard->close());
        shard->log.reset();
        must(start());
        for (std::uint32_t number = 0; number != how_.groups; ++number)
            begin(vnode(number), voter(7).replica);
    }
    ~journal_stage() {
        if (now) static_cast<void>(close());
    }
    journal_stage(const journal_stage&) = delete;
    journal_stage& operator=(const journal_stage&) = delete;

    // A group as a journal is made with it: its first command sets key 0 to 0.
    group_log_ptr begin(group_id id, replica_incarnation_id replica) {
        const auto first = [] {
            return bytes_of(table_machine::setting(0, 0));
        };
        journal_groups groups{
          .ids = {&id, 1},
          .mint = [replica]() noexcept { return replica; },
          .first_command =
            [&first](group_id) {
                return runtime::result<bytes::fragmented_buffer>{first()};
            }};
        must(shard->done(begin_groups(*shard->log, voter(7).broker, groups)));
        const auto group = must(shard->log->group(id));
        auto data = first();
        const log_command command{id, {now->term(), log_index{2}}, data};
        group->apply(log_index{1});
        state.stamp(command);
        state.apply(command);
        group->apply(log_index{2});
        return group;
    }

    // A new life: its machine has what its start gave it back.
    runtime::result<void> start() {
        state = table_machine{};
        state.objects_a_page = how_.objects_a_page;
        state.placed = how_.placed;
        snapshot_failures = reclaimer_failures = 0;
        auto replay = driver::replaying(state, shard->opener());
        if (auto started = shard->start(&replay); !started) return started;
        now.emplace(
          state,
          *shard->log,
          voter(7).broker,
          seastar::current_scheduling_group());
        must(now->start());
        snapshots.emplace(
          with.files,
          shard->root_path(),
          shard->directory_path(),
          *shard->log,
          snapshots_of::providers{
            .budget = shard->budget.get(),
            .owner = shard->owner(),
            .latch = shard->latch,
            .take =
              [this](
                group_log_ptr group,
                log_index above,
                seastar::abort_source& stop) {
                  return now->take(std::move(group), above, stop);
              },
            .failed =
              [this](const runtime::first_failure& why) noexcept {
                  ++snapshot_failures;
                  if (why.error()) snapshot_failure = why.error()->render();
              }});
        reclaimer.emplace(
          *shard->log,
          journal_reclaimer::providers{
            .budget = shard->budget.get(),
            .snapshot =
              [this](group_log_ptr group) {
                  return snapshots->write(std::move(group));
              },
            .failed =
              [this](const runtime::first_failure&) noexcept {
                  ++reclaimer_failures;
              },
            .unread =
              [this](
                const group_log& group,
                const runtime::operation_error&) noexcept {
                  unread.push_back(group.id());
              }});
        if (how_.served) how_.served(*this);
        reclaiming_ = false;
        if (how_.reclaims) reclaim();
        return {};
    }
    // Lets room be given back from here on, in this life.
    void reclaim() {
        reclaimer->start();
        reclaiming_ = true;
    }
    // As a broker stops them.
    runtime::result<void> close() {
        shard->done(snapshots->close());
        if (reclaiming_) shard->done(reclaimer->stop());
        reclaimer.reset();
        auto ended = shard->closed_by(now->close());
        snapshots.reset();
        now.reset();
        return ended;
    }
    void restart() {
        must(close());
        shard->log.reset();
        must(start());
    }
    // After the power went, whoever cut it: what is left of the life ends on a
    // dead device.
    void crashed() {
        if (now) static_cast<void>(close());
        power_back(with, *shard);
    }
    void lose_power() {
        with.drive.supply->down = true;
        must(with.drive.drive.lifecycle(with.files.crash()).get());
        crashed();
    }

    [[nodiscard]] group_log_ptr group(std::uint32_t number) const {
        return must(shard->log->group(vnode(number)));
    }
    seastar::future<driver::answer> propose(
      std::uint32_t number,
      std::uint64_t key,
      std::size_t bytes = 40,
      journal_lane lane = journal_lane::ordinary) {
        return now->propose(
          {group(number),
           bytes_of(table_machine::setting(key, ++value_, bytes))},
          lane);
    }
    // Applied, and its effect in the tables that a start is held to.
    void set(std::uint32_t number, std::uint64_t key, std::size_t bytes = 40) {
        const auto told = shard->done(propose(number, key, bytes));
        BOOST_REQUIRE(told);
    }
    // Commands of a busy group until the journal has begun another file.
    void fill_file(std::uint32_t number, std::uint64_t keys = 64) {
        const auto cuts = shard->log->statistics().cuts;
        while (shard->log->statistics().cuts == cuts)
            set(number, ++key_ % keys, 60'000);
    }
    // Lets everything go on until nothing is left to do but what waits for a
    // time.
    void rest() {
        settle();
        for (unsigned idle = 0; idle != 3;) {
            const auto before = with.deadlines.now();
            if (!with.drive.step().get()) return;
            // The next thing is due later than any device takes.
            const auto took = with.deadlines.now().checked_elapsed_since(
              before);
            idle = took && took->nanoseconds() > 100'000'000 ? idle + 1 : 0;
        }
    }

    // The names in the journal's directory, but those of its own files.
    [[nodiscard]] std::set<std::string> others() const {
        std::set<std::string> found;
        const auto listed = must(
          shard->done(with.files.list(shard->directory_path(), {})));
        for (const auto& entry : listed.entries())
            if (!parse_journal_name(entry.name.value()))
                found.insert(entry.name.value());
        return found;
    }
    // Those that the groups' newest markers name.
    [[nodiscard]] std::set<std::string> named() const {
        std::set<std::string> names;
        shard->log->each_group([&](const group_log_ptr& group) {
            const auto& held = group->snapshot();
            if (!held) return;
            for (std::uint32_t i = 0; i != held->snapshot.file_count; ++i)
                names.insert(snapshot_file_name(
                               {group->replica(), held->snapshot.last_index, i})
                               .value());
        });
        return names;
    }

    const simulated& with;

private:
    options how_;
    std::uint64_t value_{0}, key_{0};
    bool reclaiming_{false};

public:
    std::unique_ptr<fake_shard> shard;
    table_machine state;
    std::optional<driver> now;
    std::optional<snapshots_of> snapshots;
    std::optional<journal_reclaimer> reclaimer;
    unsigned snapshot_failures{0}, reclaimer_failures{0};
    // Groups whose records did not read back.
    std::vector<group_id> unread;
    std::string snapshot_failure;
};

using answers = std::vector<seastar::future<journal_stage::driver::answer>>;

inline void all_applied(journal_stage& on, answers told) {
    for (auto& one : told) {
        const auto answer = on.shard->done(std::move(one));
        BOOST_REQUIRE(answer);
    }
}

} // namespace kwaque::raft::testing::journal_simulation
