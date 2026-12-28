#include "src/base/units.h"
#include "src/raft/tests/journal_contract.h"
#include "src/raft/tests/journal_harness.h"
#include "src/resource/workload_class.h"
#include "src/runtime/deadlines.h"
#include "src/runtime/fault.h"
#include "src/runtime/testing/allocation_failures.h"
#include "src/runtime/testing/reactor_tasks.h"
#include "src/runtime/time.h"
#include "src/simulation/fake_file_test_support.h"
#include "src/simulation/scheduler_driver.h"
#include "src/simulation/tests/local_store_fixture.h"
#include "src/storage/workload_budget.h"

#include <seastar/core/abort_source.hh>
#include <seastar/core/coroutine.hh>
#include <seastar/core/thread.hh>
#include <seastar/testing/test_case.hh>
#include <seastar/util/later.hh>

#include <boost/test/unit_test.hpp>

#include <chrono>
#include <cstdint>
#include <cstdlib>
#include <exception>
#include <memory>
#include <optional>
#include <string>
#include <utility>
#include <vector>

namespace {
using namespace kwaque;
using namespace kwaque::raft;
using namespace kwaque::raft::testing;
namespace contract = kwaque::raft::testing::journal_contract;
namespace fixture = kwaque::simulation::testing::local_store_fixture;
using simulation::fake_file_system;
using simulation::fake_file_test_access;
using simulation::fake_submission_kind;
using fake_shard = shard_journal<fake_file_system, fixture::ordered_driver>;

// Everything that can run without the device, whose operations stay in flight.
void settle() { runtime::testing::drain_reactor_tasks().get(); }

struct simulated final {
    fake_file_system& files;
    runtime::file_path root;
    storage::local_store_context owner;
    resource::resource_manager& manager;
    fixture::ordered_driver drive;
    runtime::deadlines_handle deadlines;

    [[nodiscard]] std::unique_ptr<fake_shard> journal(
      const journal_config& config = small_journal(),
      std::uint32_t free_files = 2,
      bool synchronous = true,
      std::uint32_t number = 0) const {
        return std::make_unique<fake_shard>(
          files,
          root,
          owner,
          manager,
          drive,
          config,
          free_files,
          synchronous,
          number);
    }
    [[nodiscard]] std::uint64_t submitted(fake_submission_kind kind) const {
        return fake_file_test_access::submitted(files, kind);
    }
    // Pages of the journal's file that a power loss would take.
    [[nodiscard]] std::size_t volatile_pages(const fake_shard& shard) const {
        return must(
          fake_file_test_access::volatile_page_count(
            files,
            must(fake_file_test_access::resolve(files, shard.path().value()))));
    }
};

template<typename Body>
seastar::future<>
simulate(Body body, fixture::environment_options options = {.long_run = true}) {
    return fixture::with_store_classes(
      [body = std::move(body)](
        auto& files,
        auto&,
        const auto& spec,
        resource::resource_manager& manager,
        auto drive,
        auto& timer) -> seastar::future<> {
          simulated with{
            files,
            spec.root,
            spec.shard_owner(0).value(),
            manager,
            drive,
            runtime::deadlines_handle{timer.deadlines()}};
          co_await seastar::async([&body, &with] { body(with); });
      },
      std::move(options));
}
// One case of the contract, which ends with the journal closed and whole.
template<typename Case>
seastar::future<> on_journal(Case of) {
    return simulate([of](const simulated& with) {
        auto shard = with.journal();
        of(*shard);
        must(shard->close());
    });
}

// A proposal, from its offer to its report.
struct proposal final {
    explicit proposal(journal_durability durability = journal_durability::now)
      : batch(durability) {}
    staged_batch batch;
    std::optional<seastar::future<runtime::result<void>>> accepted, reported;

    void offer(
      fake_shard& shard,
      journal_lane lane = journal_lane::ordinary,
      seastar::abort_source* abort = nullptr,
      const runtime::deadlines_handle* deadlines = nullptr,
      std::optional<runtime::monotonic_time> deadline = std::nullopt) {
        reported.emplace(batch.batch.reported());
        accepted.emplace(
          shard.log->propose(batch.batch, lane, abort, deadlines, deadline));
    }
    void write(fake_shard& shard) {
        reported.emplace(batch.batch.reported());
        accepted.emplace(shard.log->write(batch.batch));
    }
    [[nodiscard]] bool is_accepted() { return answered() && *answer_; }
    [[nodiscard]] bool is_waiting() { return !answered(); }
    [[nodiscard]] std::optional<errc> refusal() {
        if (!answered() || *answer_) return std::nullopt;
        return answer_->error().code();
    }
    [[nodiscard]] bool is_reported() const { return reported->available(); }

private:
    bool answered() {
        if (!answer_ && accepted->available()) answer_ = accepted->get();
        return answer_.has_value();
    }
    std::optional<runtime::result<void>> answer_;
};
using proposals = std::vector<std::unique_ptr<proposal>>;

std::unique_ptr<proposal> offered(
  fake_shard& shard,
  const group_log_ptr& group,
  std::uint64_t seed,
  std::size_t size = 40,
  journal_lane lane = journal_lane::ordinary) {
    auto made = std::make_unique<proposal>();
    made->batch.append(group, std::nullopt, {command(1, seed, size)});
    made->offer(shard, lane);
    return made;
}
std::vector<group_log_ptr> create(fake_shard& shard, std::uint32_t count) {
    std::vector<group_log_ptr> groups;
    for (std::uint32_t number = 0; number != count; ++number)
        groups.push_back(shard.create(number));
    return groups;
}
// Runs the device until the proposal is reported, and answers its report.
runtime::result<void> report(fake_shard& shard, proposal& of) {
    return shard.done(std::move(*of.reported));
}
// The entries records of one write.
std::vector<const journal_entries*> entry_records(const written& of) {
    std::vector<const journal_entries*> found;
    for (const auto& record : of)
        if (const auto* held = std::get_if<journal_entries>(&record.value))
            found.push_back(held);
    return found;
}
} // namespace

SEASTAR_TEST_CASE(journal_terms_and_bounds) {
    return on_journal(
      [](fake_shard& shard) { contract::terms_and_bounds(shard); });
}
SEASTAR_TEST_CASE(journal_entries_in_ranges) {
    return on_journal(
      [](fake_shard& shard) { contract::entries_in_ranges(shard); });
}
SEASTAR_TEST_CASE(journal_overwrites) {
    return on_journal([](fake_shard& shard) { contract::overwrites(shard); });
}
SEASTAR_TEST_CASE(journal_configurations_by_index) {
    return on_journal(
      [](fake_shard& shard) { contract::configurations_by_index(shard); });
}
SEASTAR_TEST_CASE(journal_installed_snapshots) {
    return on_journal(
      [](fake_shard& shard) { contract::installed_snapshots(shard); });
}
SEASTAR_TEST_CASE(journal_refused_changes) {
    return on_journal(
      [](fake_shard& shard) { contract::refused_changes(shard); });
}
SEASTAR_TEST_CASE(journal_clean_then_create) {
    return on_journal(
      [](fake_shard& shard) { contract::clean_then_create(shard); });
}
SEASTAR_TEST_CASE(journal_many_entries) {
    return on_journal([](fake_shard& shard) { contract::many_entries(shard); });
}
SEASTAR_TEST_CASE(journal_random_logs) {
    for (const std::uint64_t seed : {1U, 2U, 3U})
        co_await on_journal([seed](fake_shard& shard) {
            contract::random_logs(shard, seed, 300);
        });
}

// Groups that commit together share a write, and it needs no flush: it is
// durable once it is done.
SEASTAR_TEST_CASE(journal_one_write_a_round) {
    return simulate([](const simulated& with) {
        auto shard = with.journal();
        const auto groups = create(*shard, 64);
        for (const std::size_t count : {1U, 4U, 64U}) {
            for (std::uint64_t round = 0; round != 5; ++round) {
                const auto writes = with.submitted(fake_submission_kind::write);
                const auto flushes = with.submitted(
                  fake_submission_kind::flush);
                const auto records = shard->log->statistics().records;
                proposals offers;
                for (std::size_t i = 0; i != count; ++i)
                    offers.push_back(offered(*shard, groups[i], round));
                for (auto& offer : offers)
                    must(report(*shard, *offer));
                BOOST_CHECK_EQUAL(
                  with.submitted(fake_submission_kind::write), writes + 1);
                BOOST_CHECK_EQUAL(
                  with.submitted(fake_submission_kind::flush), flushes);
                BOOST_CHECK_EQUAL(
                  shard->log->statistics().records, records + count);
                BOOST_CHECK_EQUAL(with.volatile_pages(*shard), 0U);
            }
        }
        must(shard->close());
    });
}
// The control: through an ordinary handle the same reports are untrue.
SEASTAR_TEST_CASE(journal_on_an_ordinary_handle_is_not_durable) {
    return simulate([](const simulated& with) {
        auto shard = with.journal(small_journal(), 2, false);
        const auto group = shard->create(0);
        auto offer = offered(*shard, group, 1);
        must(report(*shard, *offer));
        BOOST_CHECK_GT(with.volatile_pages(*shard), 0U);
        must(shard->close());
    });
}

// An idle journal waits for no company: its write is on the device before any
// time has passed.
SEASTAR_TEST_CASE(journal_idle_commit_is_written_at_once) {
    return simulate([](const simulated& with) {
        auto shard = with.journal();
        const auto group = shard->create(0);
        const auto before = with.deadlines.now();
        const auto writes = with.submitted(fake_submission_kind::write);
        auto offer = offered(*shard, group, 1);
        settle();
        BOOST_CHECK_EQUAL(
          with.submitted(fake_submission_kind::write), writes + 1);
        BOOST_CHECK(with.deadlines.now() == before);
        must(report(*shard, *offer));
        must(shard->close());
    });
}

// What arrives while a write is in flight goes into the next, as much as a
// write holds and however many proposals that is.
SEASTAR_TEST_CASE(journal_storm_is_one_write) {
    return simulate([](const simulated& with) {
        auto shard = with.journal();
        const auto groups = create(*shard, 64);
        auto held = offered(*shard, groups[0], 1);
        settle();
        const auto before = shard->log->statistics();
        proposals storm;
        for (std::uint64_t i = 0; i != 1023; ++i)
            storm.push_back(offered(*shard, groups[i % 64], i, 512));
        settle();
        for (const auto& offer : storm) {
            BOOST_REQUIRE(offer->is_accepted());
            BOOST_REQUIRE(!offer->is_reported());
        }
        for (auto& offer : storm)
            must(report(*shard, *offer));
        const auto after = shard->log->statistics();
        BOOST_CHECK_EQUAL(after.writes, before.writes + 2);
        // The one that was in flight, then one record a group.
        BOOST_CHECK_EQUAL(after.records, before.records + 1 + 64);
        BOOST_CHECK_EQUAL(after.entries, before.entries + 1 + 1023);
        must(shard->close());
        const auto writes = shard->scan();
        const auto records = entry_records(writes.back());
        BOOST_REQUIRE_EQUAL(records.size(), 64U);
        for (const auto* record : records)
            BOOST_CHECK_GE(record->entries().size(), 15U);
    });
}

// Each group of proposals that forms behind a write is the next one, whole.
SEASTAR_TEST_CASE(journal_groups_form_behind_a_write) {
    return simulate([](const simulated& with) {
        auto shard = with.journal();
        const auto groups = create(*shard, 4);
        // One after another, each is a write.
        auto writes = shard->log->statistics().writes;
        for (std::uint64_t i = 0; i != 4; ++i) {
            auto alone = offered(*shard, groups[0], i);
            must(report(*shard, *alone));
            BOOST_CHECK_EQUAL(shard->log->statistics().writes, ++writes);
        }
        proposals flying;
        flying.push_back(offered(*shard, groups[0], 10));
        settle();
        for (std::size_t count = 1; count != 5; ++count) {
            proposals forming;
            for (std::size_t i = 0; i != count; ++i)
                forming.push_back(offered(*shard, groups[i], 20 + i));
            settle();
            for (const auto& offer : forming)
                BOOST_CHECK(offer->is_accepted() && !offer->is_reported());
            for (auto& offer : flying)
                must(report(*shard, *offer));
            BOOST_CHECK_EQUAL(shard->log->statistics().writes, ++writes);
            for (const auto& offer : forming)
                BOOST_CHECK(!offer->is_reported());
            flying = std::move(forming);
        }
        for (auto& offer : flying)
            must(report(*shard, *offer));
        BOOST_CHECK_EQUAL(shard->log->statistics().writes, ++writes);
        must(shard->close());
    });
}

// With a write in flight nothing else is written, and nobody is answered.
SEASTAR_TEST_CASE(journal_answers_nothing_before_it_is_durable) {
    return simulate([](const simulated& with) {
        auto shard = with.journal();
        const auto groups = create(*shard, 2);
        const auto writes = with.submitted(fake_submission_kind::write);
        auto first = offered(*shard, groups[0], 1);
        settle();
        auto second = offered(*shard, groups[0], 2);
        auto third = offered(*shard, groups[1], 3);
        for (unsigned turn = 0; turn != 10; ++turn)
            settle();
        BOOST_CHECK_EQUAL(
          with.submitted(fake_submission_kind::write), writes + 1);
        for (auto* offer : {&*first, &*second, &*third}) {
            BOOST_CHECK(offer->is_accepted());
            BOOST_CHECK(!offer->is_reported());
        }
        // The log is what is durable of it.
        BOOST_CHECK_EQUAL(groups[0]->last_index().value(), 1U);
        BOOST_CHECK_EQUAL(groups[0]->accepted_index().value(), 3U);
        must(report(*shard, *first));
        BOOST_CHECK(!second->is_reported());
        BOOST_CHECK_EQUAL(groups[0]->last_index().value(), 2U);
        must(report(*shard, *third));
        BOOST_CHECK(second->is_reported());
        must(report(*shard, *second));
        BOOST_CHECK(
          second->batch.batch.changes()[0].durable
          == (log_point{log_term{1}, log_index{3}}));
        must(shard->close());
    });
}

// Two groups' entries, one group's replaced in the same write, and the hard
// states of both: what a store's writer makes of three tasks.
SEASTAR_TEST_CASE(journal_batches_of_two_groups_in_one_write) {
    return simulate([](const simulated& with) {
        auto shard = with.journal();
        contract::twin one{*shard, 1}, two{*shard, 2};
        one.create_in({1, 1, 1, 1});
        two.create(15, [] {
            std::vector<stated_entry> entries{configured(1, voters({7}))};
            for (std::uint64_t i = 2; i != 20; ++i)
                entries.push_back(command(2, i));
            return entries;
        }());
        const auto writes = shard->log->statistics().writes;
        auto held = std::make_unique<proposal>();
        held->batch.batch.put_hard_state(
          two.group, {log_term{15}, voter(7), log_index{19}, voter(7).replica});
        held->write(*shard);
        settle();
        const auto state = [](std::uint64_t term, std::uint64_t commit) {
            return hard_state{
              log_term{term},
              std::nullopt,
              log_index{commit},
              voter(7).replica};
        };
        const std::vector<stated_entry> first{
          command(5, 5), command(5, 6), command(5, 7), command(5, 8)};
        const std::vector<stated_entry> second{
          command(15, 20), command(15, 21)};
        const std::vector<stated_entry> third{command(6, 60), command(7, 70)};
        proposals tasks;
        for (int i = 0; i != 3; ++i)
            tasks.push_back(std::make_unique<proposal>());
        tasks[0]->batch.batch.put_hard_state(one.group, state(11, 4));
        tasks[0]->batch.append(one.group, log_index{5}, first);
        tasks[1]->batch.append(two.group, log_index{20}, second);
        tasks[1]->batch.batch.put_hard_state(two.group, state(16, 20));
        tasks[2]->batch.append(one.group, log_index{6}, third);
        tasks[2]->batch.batch.put_hard_state(one.group, state(12, 6));
        for (auto& task : tasks)
            task->write(*shard);
        settle();
        for (auto& task : tasks) {
            BOOST_CHECK(task->is_accepted());
            must(report(*shard, *task));
        }
        BOOST_CHECK_EQUAL(shard->log->statistics().writes, writes + 2);
        // The first is told only what the third did not replace.
        BOOST_CHECK(
          tasks[0]->batch.batch.changes()[1].durable
          == (log_point{log_term{5}, log_index{5}}));
        BOOST_CHECK(
          tasks[1]->batch.batch.changes()[0].durable
          == (log_point{log_term{15}, log_index{21}}));
        BOOST_CHECK(
          tasks[2]->batch.batch.changes()[0].durable
          == (log_point{log_term{7}, log_index{7}}));
        one.model.append(5, first);
        one.model.append(6, third);
        one.model.put(state(12, 6));
        two.model.append(20, second);
        two.model.put(state(16, 20));
        one.check();
        two.check();
        must(shard->close());
    });
}

// The same three batches where a write holds no more than one of them, than the
// first two, or than all.
SEASTAR_TEST_CASE(journal_batches_split_between_writes) {
    return simulate([](const simulated& with) {
        std::uint32_t number = 0;
        for (const std::size_t large : {60'000U, 40'000U, 10'000U}) {
            auto config = small_journal();
            config.cohort_bytes = byte_count{256_KiB};
            auto shard = with.journal(config, 2, true, number++);
            contract::twin one{*shard, 1}, two{*shard, 2};
            one.create_in({1, 1, 1, 1});
            two.create_in({1, 1});
            auto held = offered(*shard, shard->create(3), 1);
            settle();
            const auto writes = shard->log->statistics().writes;
            const auto filled = [large](
                                  std::uint64_t term, std::uint64_t seed) {
                return std::vector<stated_entry>{
                  command(term, seed, large),
                  command(term, seed + 1, large),
                  command(term, seed + 2, large)};
            };
            const auto first = filled(5, 10), second = filled(6, 20),
                       third = filled(7, 30);
            proposals tasks;
            const auto stage = [&](
                                 const group_log_ptr& group,
                                 std::uint64_t at,
                                 const std::vector<stated_entry>& entries) {
                tasks.push_back(std::make_unique<proposal>());
                tasks.back()->batch.append(group, log_index{at}, entries);
                tasks.back()->write(*shard);
            };
            stage(one.group, 5, first);
            stage(two.group, 3, second);
            stage(one.group, 6, third);
            settle();
            for (auto& task : tasks)
                must(report(*shard, *task));
            must(report(*shard, *held));
            // 180 KB each, 120 KB, or 30 KB, in writes of 256 KiB.
            const auto expected = large == 60'000   ? 3U
                                  : large == 40'000 ? 2U
                                                    : 1U;
            BOOST_CHECK_EQUAL(
              shard->log->statistics().writes, writes + 1 + expected);
            BOOST_CHECK(
              tasks[0]->batch.batch.changes()[0].durable
              == (log_point{log_term{5}, log_index{5}}));
            one.model.append(5, first);
            one.model.append(6, third);
            two.model.append(3, second);
            one.check();
            two.check();
            must(shard->close());
        }
    });
}

// A wait ends by its deadline, its abort or the journal's close with nothing
// written; once accepted, a proposal is written whoever left.
SEASTAR_TEST_CASE(journal_ends_by_side) {
    return simulate([](const simulated& with) {
        auto config = small_journal();
        config.pending_proposals = 4;
        config.pending_proposal_bytes = byte_count{1_MiB};
        auto shard = with.journal(config);
        const auto group = shard->create(0);
        // Each takes a quarter of the units, and they are not given back.
        proposals taken;
        for (std::uint64_t i = 0; i != 4; ++i) {
            taken.push_back(offered(*shard, group, i));
            must(report(*shard, *taken.back()));
        }
        const auto last = group->accepted_index();
        const auto writes = with.submitted(fake_submission_kind::write);
        const auto waiting = [&](
                               seastar::abort_source* abort,
                               std::optional<runtime::monotonic_time> until) {
            auto made = std::make_unique<proposal>();
            made->batch.append(group, std::nullopt, {command(1, 99)});
            made->offer(
              *shard,
              journal_lane::ordinary,
              abort,
              until ? &with.deadlines : nullptr,
              until);
            settle();
            return made;
        };
        const auto soon = with.deadlines.now()
                            .checked_add(runtime::monotonic_duration{1'000'000})
                            .value();
        auto late = waiting(nullptr, soon);
        BOOST_CHECK(late->is_waiting());
        BOOST_CHECK(
          shard->done(std::move(*late->accepted)).error().code()
          == errc::timed_out);
        seastar::abort_source left;
        auto gone = waiting(&left, std::nullopt);
        BOOST_CHECK(gone->is_waiting());
        left.request_abort();
        settle();
        BOOST_CHECK(gone->refusal() == errc::aborted);
        // Between the grant of its units and its next step, too.
        seastar::abort_source leaving;
        auto granted = waiting(&leaving, std::nullopt);
        BOOST_CHECK(granted->is_waiting());
        taken.front()->batch.batch.release_units();
        leaving.request_abort();
        settle();
        BOOST_CHECK(granted->refusal() == errc::aborted);
        auto again = waiting(nullptr, std::nullopt);
        BOOST_CHECK(again->is_accepted());
        must(report(*shard, *again));
        const auto last_taken = group->accepted_index();
        // Both waits passed the head; the next one in line is not held back.
        auto behind = waiting(nullptr, std::nullopt);
        BOOST_CHECK(behind->is_waiting());
        again->batch.batch.release_units();
        settle();
        BOOST_CHECK(behind->is_accepted());
        // Its caller's abort is too late.
        must(report(*shard, *behind));
        BOOST_CHECK_EQUAL(
          with.submitted(fake_submission_kind::write), writes + 2);
        BOOST_CHECK_EQUAL(last_taken.value(), last.value() + 1);
        BOOST_CHECK_EQUAL(group->accepted_index().value(), last.value() + 2);
        seastar::abort_source after;
        taken[1]->batch.batch.release_units();
        auto accepted = waiting(&after, std::nullopt);
        BOOST_CHECK(accepted->is_accepted() && !accepted->is_reported());
        after.request_abort();
        settle();
        must(report(*shard, *accepted));
        BOOST_CHECK_EQUAL(group->last_index().value(), last.value() + 3);

        // The close writes what was accepted and answers the rest.
        taken[2]->batch.batch.release_units();
        auto written = waiting(nullptr, std::nullopt);
        auto unwritten = waiting(nullptr, std::nullopt);
        BOOST_CHECK(written->is_accepted());
        BOOST_CHECK(unwritten->is_waiting());
        auto closing = shard->closing();
        settle();
        BOOST_CHECK(unwritten->refusal() == errc::closed);
        BOOST_CHECK(!written->is_reported());
        must(report(*shard, *written));
        must(shard->done(std::move(closing)));
        std::uint64_t entries = 0;
        for (const auto& write : shard->scan())
            for (const auto* record : entry_records(write))
                entries += record->entries().size();
        BOOST_CHECK_EQUAL(entries, last.value() + 4);
        for (auto* done : {&taken[3], &behind, &accepted, &written})
            (*done)->batch.batch.release_units();
    });
}

// Without the units an ordinary proposal needs, a freeing command and a group's
// own changes go on.
SEASTAR_TEST_CASE(journal_freeing_goes_on_beside_what_waits) {
    return simulate([](const simulated& with) {
        auto config = small_journal();
        config.pending_proposals = 2;
        config.pending_proposal_bytes = byte_count{1_MiB};
        auto shard = with.journal(config);
        const auto group = shard->create(0);
        proposals taken;
        for (std::uint64_t i = 0; i != 2; ++i) {
            taken.push_back(offered(*shard, group, i));
            must(report(*shard, *taken.back()));
        }
        auto waits = offered(*shard, group, 9);
        settle();
        BOOST_CHECK(waits->is_waiting());
        auto freeing = offered(*shard, group, 10, 40, journal_lane::freeing);
        must(report(*shard, *freeing));
        staged_batch own;
        own.batch.put_hard_state(
          group, {log_term{2}, voter(7), log_index{3}, voter(7).replica});
        must(shard->write(own));
        BOOST_CHECK(waits->is_waiting());
        taken.front()->batch.batch.release_units();
        must(report(*shard, *waits));
        must(shard->close());
        for (auto& batch : taken)
            batch->batch.batch.release_units();
        waits->batch.batch.release_units();
        freeing->batch.batch.release_units();
    });
}

// Units are granted in the order they were asked for, a large proposal's
// before a small one's behind it; and one that has its units is durable within
// eight writes, whatever else is proposed.
SEASTAR_TEST_CASE(journal_units_are_first_come) {
    return simulate([](const simulated& with) {
        auto config = small_journal();
        config.file_bytes = byte_count{16_MiB};
        auto shard = with.journal(config);
        const auto groups = create(*shard, 2);
        proposals busy;
        while (true) {
            busy.push_back(offered(*shard, groups[0], busy.size(), 65'000));
            settle();
            if (busy.back()->is_waiting()) break;
        }
        BOOST_CHECK_GE(busy.size(), 60U);
        auto small = offered(*shard, groups[1], 1);
        settle();
        BOOST_CHECK(small->is_waiting());
        const auto writes = shard->log->statistics().writes;
        // Units come back as batches are applied, and the large one is first.
        std::size_t applied = 0;
        while (!small->is_accepted()) {
            BOOST_REQUIRE_LT(applied, busy.size());
            must(report(*shard, *busy[applied]));
            busy[applied++]->batch.batch.release_units();
            settle();
            if (small->is_accepted()) BOOST_CHECK(busy.back()->is_accepted());
        }
        must(report(*shard, *small));
        BOOST_CHECK_LE(shard->log->statistics().writes - writes, 8U);
        must(shard->close());
        busy.clear();
        small.reset();
    });
}

// A proposal that the files have no room for waits before it is accepted, in
// its lane, and only a batch that fits is ever written.
SEASTAR_TEST_CASE(journal_waits_for_room) {
    return simulate([](const simulated& with) {
        auto config = small_journal();
        config.file_bytes = byte_count{2_MiB};
        auto shard = with.journal(config);
        const auto group = shard->create(0);
        proposals written;
        std::unique_ptr<proposal> waits;
        while (!waits) {
            auto next = offered(*shard, group, written.size(), 65'000);
            settle();
            if (next->is_waiting()) {
                waits = std::move(next);
                break;
            }
            must(report(*shard, *next));
            next->batch.batch.release_units();
            written.push_back(std::move(next));
        }
        // Each takes 16 blocks; three are the footers', one is the seal's, one
        // was the header's and one the group's.
        BOOST_CHECK_EQUAL(written.size(), (512U - 3 - 1 - 1 - 1) / 16);
        // A small one behind it could fit, and waits its turn.
        auto small = offered(*shard, group, 1);
        settle();
        BOOST_CHECK(small->is_waiting());
        auto closing = shard->closing();
        settle();
        BOOST_CHECK(waits->refusal() == errc::closed);
        BOOST_CHECK(small->refusal() == errc::closed);
        must(shard->done(std::move(closing)));
    });
}
// Room is counted for every accepted batch as if it were written alone, and
// again as they are written together: a file takes far more than it has blocks.
SEASTAR_TEST_CASE(journal_counts_room_as_it_is_used) {
    return simulate([](const simulated& with) {
        auto config = small_journal();
        config.file_bytes = byte_count{2_MiB};
        auto shard = with.journal(config);
        const auto group = shard->create(0);
        for (unsigned round = 0; round != 2; ++round) {
            proposals offers;
            for (std::uint64_t i = 0; i != 600; ++i)
                offers.push_back(offered(*shard, group, i));
            // 480 blocks are fewer than these.
            BOOST_CHECK(offers.back()->is_waiting());
            for (auto& offer : offers)
                must(report(*shard, *offer));
        }
        BOOST_CHECK_EQUAL(group->last_index().value(), 1201U);
        must(shard->close());
    });
}
// Free files that ordinary proposals, or freeing ones too, leave to others are
// not theirs to begin with, whatever room the head has.
SEASTAR_TEST_CASE(journal_keeps_its_last_files) {
    return simulate([](const simulated& with) {
        for (const std::uint32_t free_files : {0U, 1U}) {
            auto shard = with.journal(
              small_journal(), free_files, true, free_files);
            const auto group = shard->create(0);
            auto ordinary = offered(*shard, group, 1);
            auto freeing = offered(*shard, group, 2, 40, journal_lane::freeing);
            settle();
            BOOST_CHECK(ordinary->is_waiting());
            BOOST_CHECK_EQUAL(freeing->is_waiting(), free_files == 0);
            staged_batch own;
            own.batch.put_hard_state(
              group, {log_term{2}, voter(7), log_index{1}, voter(7).replica});
            must(shard->write(own));
            if (free_files == 1) must(report(*shard, *freeing));
            BOOST_CHECK(ordinary->is_waiting());
            auto closing = shard->closing();
            settle();
            BOOST_CHECK(ordinary->refusal() == errc::closed);
            must(shard->done(std::move(closing)));
        }
    });
}
// A proposal whose place in the histories there is no room for waits before it
// is accepted; the freeing commands have the last eighth, and a compaction
// lets the others on.
SEASTAR_TEST_CASE(journal_waits_for_its_histories) {
    return simulate([](const simulated& with) {
        auto config = small_journal();
        config.pending_proposals = 1;
        config.pending_proposal_bytes = byte_count{1_MiB};
        config.groups = 1;
        config.file_bytes = byte_count{16_MiB};
        config.history_bytes = raft::journal::least_history(config);
        auto shard = with.journal(config);
        const auto group = shard->create(0);
        const auto limit = config.history_bytes.value();
        std::unique_ptr<proposal> waits;
        for (std::uint64_t i = 0; !waits; ++i) {
            auto next = offered(*shard, group, i);
            settle();
            if (next->is_waiting())
                waits = std::move(next);
            else
                must(report(*shard, *next));
        }
        const auto held = shard->log->history_held().value();
        BOOST_CHECK_GT(held, limit - limit / 8 - 256);
        BOOST_CHECK_LE(held, limit - limit / 8);
        std::unique_ptr<proposal> last;
        for (std::uint64_t i = 0; !last; ++i) {
            auto next = offered(*shard, group, i, 40, journal_lane::freeing);
            settle();
            if (next->is_waiting())
                last = std::move(next);
            else
                must(report(*shard, *next));
        }
        BOOST_CHECK_GT(shard->log->history_held().value(), limit - 256);
        BOOST_CHECK_LE(shard->log->history_held().value(), limit);
        BOOST_CHECK(waits->is_waiting());
        staged_batch done;
        done.batch.mark_snapshot(
          group,
          {vnode(0),
           snapshot_marker_kind::taken,
           reference(group->last_index().value(), 1),
           group->encoded_chain(),
           voters({7})});
        done.batch.compact(group, group->last_index());
        must(shard->write(done));
        must(report(*shard, *waits));
        must(report(*shard, *last));
        // The lane has one slot, which a batch keeps until it is gone.
        waits.reset();
        last.reset();
        // A group that leaves takes what waits for its places with it. Its own
        // batches never waited for any.
        staged_batch rises;
        rises.batch.put_hard_state(
          group,
          {log_term{3'000}, std::nullopt, log_index{1}, voter(7).replica});
        must(shard->write(rises));
        for (std::uint64_t part = 0; part != 2; ++part) {
            std::vector<stated_entry> own;
            for (std::uint64_t i = 1; i != 1'200; ++i)
                own.push_back({1'200 * part + i, entry_kind::no_op, {}});
            staged_batch fills;
            fills.append(
              group, log_index{group->last_index().value() + 1}, own);
            must(shard->write(fills));
        }
        BOOST_CHECK_GT(shard->log->history_held().value(), limit - limit / 8);
        proposal orphan;
        orphan.batch.append(
          group, std::nullopt, {{3'000, entry_kind::no_op, {}}});
        orphan.offer(*shard);
        settle();
        BOOST_CHECK(orphan.is_waiting());
        staged_batch gone;
        gone.batch.clean(group);
        must(shard->write(gone));
        settle();
        BOOST_CHECK(orphan.refusal() == errc::invalid_argument);
        // One batch may not take all that there is.
        proposal greedy;
        std::vector<stated_entry> entries;
        for (std::uint64_t term = 1; term != 2'050; ++term)
            entries.push_back({term, entry_kind::no_op, {}});
        const auto other = shard->create(0);
        greedy.batch.append(other, log_index{1}, entries);
        greedy.write(*shard);
        settle();
        BOOST_CHECK(greedy.refusal() == errc::out_of_range);
        must(shard->close());

        // With less, nothing would free it in time.
        config.history_bytes = byte_count{config.history_bytes.value() - 1};
        BOOST_CHECK(
          raft::journal::charge(*shard->budget, config).error().code()
          == errc::invalid_argument);
    });
}
// One that leaves the head of its lane lets the one behind it by.
SEASTAR_TEST_CASE(journal_leaving_a_lane_lets_the_next_by) {
    return simulate([](const simulated& with) {
        auto config = small_journal();
        config.file_bytes = byte_count{2_MiB};
        auto shard = with.journal(config);
        const auto group = shard->create(0);
        seastar::abort_source abort;
        std::unique_ptr<proposal> waits;
        for (std::uint64_t i = 0; !waits; ++i) {
            auto next = std::make_unique<proposal>();
            next->batch.append(group, std::nullopt, {command(1, i, 65'000)});
            next->offer(*shard, journal_lane::ordinary, &abort);
            settle();
            if (next->is_waiting())
                waits = std::move(next);
            else
                must(report(*shard, *next));
        }
        auto small = offered(*shard, group, 1);
        settle();
        BOOST_CHECK(small->is_waiting());
        abort.request_abort();
        settle();
        BOOST_CHECK(waits->refusal() == errc::aborted);
        BOOST_CHECK(small->is_accepted());
        must(report(*shard, *small));
        // A deadline does the same, for the one it ends and the one behind.
        auto late = std::make_unique<proposal>();
        late->batch.append(group, std::nullopt, {command(1, 1, 65'000)});
        late->offer(
          *shard,
          journal_lane::ordinary,
          nullptr,
          &with.deadlines,
          with.deadlines.now()
            .checked_add(runtime::monotonic_duration{1'000'000})
            .value());
        auto behind = offered(*shard, group, 2);
        settle();
        BOOST_CHECK(late->is_waiting());
        BOOST_CHECK(behind->is_waiting());
        BOOST_CHECK(
          shard->done(std::move(*late->accepted)).error().code()
          == errc::timed_out);
        settle();
        BOOST_CHECK(behind->is_accepted());
        must(report(*shard, *behind));
        must(shard->close());
        small.reset();
        behind.reset();
    });
}

// A batch that can wait for company makes no write of its own, until there is
// enough of it, another batch, or the close.
SEASTAR_TEST_CASE(journal_unhurried_batches_wait_for_a_write) {
    return simulate([](const simulated& with) {
        auto shard = with.journal();
        const auto groups = create(*shard, 2);
        const auto unhurried = [&](std::uint64_t seed, std::size_t size) {
            auto made = std::make_unique<proposal>(
              journal_durability::with_next_write);
            made->batch.append(
              groups[0],
              log_index{groups[0]->accepted_index().value() + 1},
              {command(1, seed, size)});
            made->write(*shard);
            settle();
            BOOST_CHECK(made->is_accepted());
            return made;
        };
        const auto writes = [&] { return shard->log->statistics().writes; };
        auto before = writes();
        auto first = unhurried(1, 40);
        BOOST_CHECK_EQUAL(shard->budget->snapshot().rejected, 0U);
        BOOST_CHECK(!first->is_reported());
        auto now = offered(*shard, groups[1], 2);
        must(report(*shard, *now));
        must(report(*shard, *first));
        BOOST_CHECK_EQUAL(writes(), ++before);
        // 64 KiB of them are a write.
        auto large = unhurried(3, 60'000);
        settle();
        BOOST_CHECK(!large->is_reported());
        auto more = unhurried(4, 6'000);
        must(report(*shard, *more));
        BOOST_CHECK(large->is_reported());
        must(report(*shard, *large));
        BOOST_CHECK_EQUAL(writes(), ++before);
        auto last = unhurried(5, 40);
        auto closing = shard->closing();
        must(report(*shard, *last));
        must(shard->done(std::move(closing)));
    });
}

// Entries accepted, replaced while they are written, and replaced again by the
// first ones: no report ever covers an entry whose replacement is not durable.
SEASTAR_TEST_CASE(journal_overwrites_in_flight) {
    return simulate([](const simulated& with) {
        auto shard = with.journal();
        contract::twin log{*shard, 0};
        log.create_in({1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1});
        const auto append = [&](std::vector<stated_entry> entries) {
            auto made = std::make_unique<proposal>();
            made->batch.append(log.group, log_index{12}, entries);
            made->write(*shard);
            settle();
            BOOST_REQUIRE(made->is_accepted());
            return made;
        };
        const auto a = command(1, 1), b = command(2, 2);
        const log_point before{log_term{1}, log_index{11}};
        auto first = append({a, command(1, 3)});
        auto second = append({b});
        // A vote between them has nothing to do with entries, and tells none.
        auto vote = std::make_unique<proposal>();
        vote->batch.batch.put_hard_state(
          log.group, {log_term{11}, voter(8), log_index{11}, voter(7).replica});
        vote->write(*shard);
        auto third = append({a});
        const auto durable = [](const proposal& of) {
            return of.batch.batch.changes()[0].durable;
        };
        must(report(*shard, *first));
        // Its entries are durable, and to be replaced: no snapshot holds them.
        const auto held_there = log.group->configuration_at(log_index{12});
        BOOST_REQUIRE(held_there.has_value());
        staged_batch early;
        early.batch.mark_snapshot(
          log.group,
          {vnode(0),
           snapshot_marker_kind::taken,
           reference(12, 1),
           log.group->encoded_chain(),
           **held_there});
        BOOST_CHECK(
          shard->log->write(early.batch).get().error().code()
          == errc::invalid_argument);
        BOOST_CHECK(durable(*first) == before);
        BOOST_CHECK(log.group->durable() == before);
        BOOST_CHECK_EQUAL(log.group->last_index().value(), 13U);
        must(report(*shard, *third));
        must(report(*shard, *second));
        BOOST_CHECK(durable(*second) == before);
        must(report(*shard, *vote));
        BOOST_CHECK(durable(*vote) == before);
        log.model.put(*log.group->state());
        BOOST_CHECK(durable(*third) == (log_point{log_term{1}, log_index{12}}));
        log.model.append(12, {a});
        log.check();

        // The same with each write held in turn, so that every one replaces
        // what is durable by then or in flight.
        auto fourth = append({b});
        auto fifth = append({command(2, 9), command(2, 10), command(3, 11)});
        must(report(*shard, *fourth));
        BOOST_CHECK(durable(*fourth) == before);
        settle();
        // Inside a record that is being written: its chain is told before the
        // batch that holds it is let go.
        auto inside = std::make_unique<proposal>();
        inside->batch.append(log.group, log_index{13}, {command(4, 12)});
        inside->write(*shard);
        auto after = std::make_unique<proposal>();
        after->batch.append(log.group, log_index{14}, {command(4, 13)});
        after->write(*shard);
        settle();
        BOOST_CHECK(inside->is_accepted() && after->is_accepted());
        must(report(*shard, *fifth));
        BOOST_CHECK(durable(*fifth) == (log_point{log_term{2}, log_index{12}}));
        must(report(*shard, *after));
        log.model.append(12, {command(2, 9)});
        log.model.append(13, {command(4, 12), command(4, 13)});
        log.check();

        // And in the same write as what it replaces, after other batches whose
        // entries went into one record.
        auto held = append({command(5, 1)});
        proposals same;
        const auto stage = [&](std::uint64_t at, std::vector<stated_entry> of) {
            same.push_back(std::make_unique<proposal>());
            same.back()->batch.append(log.group, log_index{at}, of);
            same.back()->write(*shard);
        };
        stage(13, {command(5, 2), command(5, 3)});
        stage(15, {command(5, 4), command(5, 5)});
        stage(16, {command(6, 6)});
        stage(14, {command(6, 7), command(6, 8)});
        stage(15, {command(7, 9)});
        settle();
        for (auto& batch : same)
            must(report(*shard, *batch));
        must(report(*shard, *held));
        log.model.append(
          12, {command(5, 1), command(5, 2), command(6, 7), command(7, 9)});
        log.check();
        must(shard->close());
    });
}

// Entries that go on from a snapshot not durable yet go on from its term, not
// from the one that the log it discards had there.
SEASTAR_TEST_CASE(journal_goes_on_from_a_snapshot_in_flight) {
    return simulate([](const simulated& with) {
        auto shard = with.journal();
        contract::twin log{*shard, 0};
        log.create_in({1, 5, 5, 5});
        snapshot_marker marker{
          vnode(0),
          snapshot_marker_kind::installed,
          reference(3, 2),
          entry_chain{codec::content_digest{{9}}},
          voters({7, 8})};
        proposals batches;
        const auto stage = [&](auto fill) {
            batches.push_back(std::make_unique<proposal>());
            fill(batches.back()->batch);
            batches.back()->write(*shard);
            settle();
            BOOST_CHECK(batches.back()->is_accepted());
        };
        stage(
          [&](staged_batch& of) { of.batch.mark_snapshot(log.group, marker); });
        stage([&](staged_batch& of) {
            of.append(log.group, log_index{4}, {command(3, 1)});
        });
        stage([&](staged_batch& of) {
            of.append(log.group, log_index{4}, {command(4, 2)});
        });
        for (auto& batch : batches)
            must(report(*shard, *batch));
        // Nothing of the log it discards counts from its acceptance on.
        BOOST_CHECK_EQUAL(
          batches[1]->batch.batch.changes()[0].durable.index.value(), 3U);
        log.model.mark(marker);
        log.model.append(4, {command(4, 2)});
        log.check();
        must(shard->close());
    });
}

// A read that suspends answers what the log held, or says that it changed.
SEASTAR_TEST_CASE(journal_reads_beside_changes) {
    return simulate([](const simulated& with) {
        auto shard = with.journal();
        contract::twin log{*shard, 0};
        log.create_in({1, 1, 1, 1, 1});
        log.append_in(6, {1, 1, 1, 1, 1});
        seastar::abort_source never;
        codec::cooperative_work work{codec::limits::defaults(), never};
        const auto read = [&](std::uint64_t first, std::uint64_t end) {
            auto pending = shard->log->entries(
              log.group,
              log_index{first},
              log_index{end},
              byte_count{1_MiB},
              *shard->reads,
              work);
            settle();
            BOOST_REQUIRE(!pending.available());
            return pending;
        };
        const auto during = [&](proposal& change) {
            change.write(*shard);
            settle();
            BOOST_REQUIRE(change.is_accepted());
        };
        // An append is no change of what was asked for.
        auto pending = read(1, 6);
        proposal appended;
        appended.batch.append(log.group, log_index{11}, {command(1, 1)});
        during(appended);
        auto found = must(shard->done(std::move(pending)));
        BOOST_CHECK(found.end == journal_read_end::read);
        BOOST_CHECK_EQUAL(found.entries.size(), 5U);
        must(report(*shard, appended));
        log.model.append(11, {command(1, 1)});

        // Entries are replaced on the device's side of the read or before it.
        // The change is durable first: its write was issued first.
        proposal overwrite;
        overwrite.batch.append(log.group, log_index{5}, {command(2, 2)});
        overwrite.write(*shard);
        // Entry 4 lies inside a record, so the write waits for a read too.
        must(shard->done(std::move(*overwrite.accepted)));
        settle();
        pending = read(1, 12);
        must(report(*shard, overwrite));
        found = must(shard->done(std::move(pending)));
        BOOST_CHECK(found.end == journal_read_end::replaced);
        BOOST_CHECK(found.entries.empty());
        log.model.append(5, {command(2, 2)});
        log.check();

        // A compaction leaves a read what it has, and at least one entry.
        log.append_in(6, {2, 2});
        log.append_in(8, {2, 2});
        proposal compaction;
        compaction.batch.batch.mark_snapshot(log.group, log.model.taken(9));
        compaction.batch.batch.compact(log.group, log_index{9});
        during(compaction);
        pending = read(1, 10);
        must(report(*shard, compaction));
        found = must(shard->done(std::move(pending)));
        BOOST_CHECK(found.end == journal_read_end::read);
        BOOST_CHECK_GE(found.entries.size(), 1U);
        BOOST_CHECK_LT(found.entries.size(), 9U);
        log.model.mark(log.model.taken(9));
        log.model.compact(9);
        log.check();
        found = {};
        must(shard->close());
    });
}
// A read whose budget holds the first of its records and not the next answers
// what it has; one that holds none is refused.
SEASTAR_TEST_CASE(journal_reads_within_a_budget) {
    return simulate([](const simulated& with) {
        auto shard = with.journal();
        contract::twin log{*shard, 0};
        log.create_in({1});
        for (std::uint64_t index = 2; index != 42; ++index)
            log.append_in(index, {1});
        const auto read = [&](
                            std::uint64_t first, storage::workload_budget& of) {
            seastar::abort_source never;
            codec::cooperative_work work{codec::limits::defaults(), never};
            return shard->done(shard->log->entries(
              log.group,
              log_index{first},
              log_index{42},
              byte_count{1_MiB},
              of,
              work));
        };
        const auto cut = [&](byte_count bytes) {
            return storage::cut_budget(
              with.manager.acquire_workload(resource::workload_class::metadata),
              {2, bytes, 1});
        };
        // No record is read for nothing.
        const auto reads = with.submitted(fake_submission_kind::read);
        seastar::abort_source never;
        codec::cooperative_work work{codec::limits::defaults(), never};
        BOOST_CHECK_EQUAL(
          must(shard->done(shard->log->entries(
                 log.group,
                 log_index{1},
                 log_index{42},
                 byte_count{1},
                 *shard->reads,
                 work)))
            .entries.size(),
          1U);
        BOOST_CHECK_EQUAL(
          with.submitted(fake_submission_kind::read), reads + 1);
        // As many tasks as one read takes, however many records.
        const auto whole = cut(byte_count{8_MiB});
        BOOST_CHECK_EQUAL(must(read(1, *whole)).entries.size(), 41U);
        const auto some = cut(byte_count{whole->snapshot().peak_bytes / 4});
        std::uint64_t index = 1;
        for (unsigned reads = 0; index != 42; ++reads) {
            BOOST_REQUIRE_LT(reads, 10U);
            const auto found = must(read(index, *some));
            BOOST_CHECK(found.end == journal_read_end::read);
            BOOST_REQUIRE_GT(found.entries.size(), 0U);
            index += found.entries.size();
        }
        const auto none = cut(byte_count{1024});
        BOOST_CHECK(!read(1, *none).has_value());
        must(shard->close());
    });
}
// Overwrites inside records of several groups at once: each waits for its read,
// and none is refused for another's.
SEASTAR_TEST_CASE(journal_overwrites_read_in_turn) {
    return simulate([](const simulated& with) {
        auto config = small_journal();
        config.cohort_bytes = byte_count{1_MiB};
        auto shard = with.journal(config);
        std::vector<std::unique_ptr<contract::twin<fake_shard>>> logs;
        for (std::uint32_t number = 0; number != 4; ++number) {
            logs.push_back(
              std::make_unique<contract::twin<fake_shard>>(*shard, number));
            std::vector<stated_entry> entries{configured(1, voters({7}))};
            for (std::uint64_t i = 0; i != 12; ++i)
                entries.push_back(command(1, i, 60'000));
            logs.back()->create(9, entries);
        }
        proposals overwrites;
        for (auto& log : logs) {
            overwrites.push_back(std::make_unique<proposal>());
            overwrites.back()->batch.append(
              log->group, log_index{9}, {command(2, 1)});
            overwrites.back()->write(*shard);
        }
        for (std::size_t i = 0; i != logs.size(); ++i) {
            must(shard->done(std::move(*overwrites[i]->accepted)));
            must(report(*shard, *overwrites[i]));
            logs[i]->model.append(9, {command(2, 1)});
            logs[i]->check();
        }
        must(shard->close());
    });
}
// While one batch waits for a read, those called after it wait too, of whatever
// group, and are judged by what it leaves: a new term, a shorter log.
SEASTAR_TEST_CASE(journal_batches_wait_behind_a_read) {
    return simulate([](const simulated& with) {
        auto shard = with.journal();
        contract::twin one{*shard, 1}, two{*shard, 2};
        one.create(1, {configured(1, voters({7}))});
        one.append_in(2, {1, 1, 1, 1, 1, 1, 1, 1, 1});
        two.create_in({1, 1, 1});
        const auto stage = [&](auto fill) {
            auto made = std::make_unique<proposal>();
            fill(*made);
            made->write(*shard);
            return made;
        };
        const hard_state next{
          log_term{2}, std::nullopt, log_index{1}, voter(7).replica};
        const auto a = command(2, 1), b = command(2, 2), c = command(2, 3),
                   d = command(3, 4), e = command(3, 5);
        proposals batches;
        batches.push_back(stage([&](proposal& of) {
            of.batch.batch.put_hard_state(one.group, next);
            of.batch.append(one.group, log_index{6}, {a});
        }));
        // Of the term that the first one brings.
        batches.push_back(stage([&](proposal& of) {
            of.batch.append(one.group, log_index{7}, {b});
            of.batch.append(two.group, log_index{4}, {d});
        }));
        // After the entry that the second one brings to another group.
        batches.push_back(stage([&](proposal& of) {
            of.batch.append(two.group, log_index{5}, {e});
        }));
        batches.push_back(stage([&](proposal& of) {
            of.batch.append(one.group, log_index{8}, {c});
        }));
        settle();
        for (auto& batch : batches)
            BOOST_CHECK(batch->is_waiting());
        for (auto& batch : batches) {
            must(shard->done(std::move(*batch->accepted)));
            must(report(*shard, *batch));
        }
        one.model.put(next);
        one.model.append(6, {a, b, c});
        two.model.append(4, {d, e});
        one.check();
        two.check();

        // The close ends what still waits.
        batches.clear();
        batches.push_back(stage([&](proposal& of) {
            of.batch.append(two.group, log_index{3}, {command(3, 6)});
        }));
        batches.push_back(stage([&](proposal& of) {
            of.batch.append(two.group, log_index{4}, {command(3, 7)});
        }));
        settle();
        BOOST_CHECK(batches[0]->is_waiting());
        auto closing = shard->closing();
        must(shard->done(std::move(closing)));
        for (auto& batch : batches)
            BOOST_CHECK(batch->refusal() == errc::closed);
    });
}
// The read that fails ends the journal: what was called behind it is not
// accepted over the entries it was to replace.
SEASTAR_TEST_CASE(journal_ends_at_a_failed_read) {
    fixture::environment_options options{.long_run = true};
    options.faults.push_back(
      fixture::fault_at(
        1,
        runtime::builtin_fault_point::file_read,
        std::nullopt,
        1,
        runtime::fault_action::file_failure_before_effect));
    return simulate(
      [](const simulated& with) {
          auto shard = with.journal();
          const auto group = shard->create(0);
          staged_batch entries;
          entries.append(
            group,
            log_index{2},
            {command(1, 1), command(1, 2), command(1, 3), command(1, 4)});
          must(shard->write(entries));
          auto cut = std::make_unique<proposal>();
          cut->batch.append(
            group, log_index{4}, {command(1, 5), command(1, 6)});
          cut->write(*shard);
          auto behind = std::make_unique<proposal>();
          behind->batch.append(group, log_index{6}, {command(1, 7)});
          behind->write(*shard);
          const auto told = shard->done(std::move(*cut->accepted));
          BOOST_REQUIRE(!told.has_value());
          BOOST_CHECK(told.error().code() == errc::io_failure);
          settle();
          BOOST_CHECK(behind->refusal() == errc::closed);
          BOOST_CHECK_EQUAL(group->last_index().value(), 5U);
          BOOST_CHECK(!shard->close().has_value());
      },
      std::move(options));
}
// A group that leaves while a proposal of it waits takes the proposal with it.
SEASTAR_TEST_CASE(journal_refuses_a_proposal_of_a_group_that_left) {
    return simulate([](const simulated& with) {
        auto config = small_journal();
        config.pending_proposals = 1;
        config.pending_proposal_bytes = byte_count{1_MiB};
        config.groups = 2;
        auto shard = with.journal(config);
        const auto groups = create(*shard, 2);
        // No place for a third, held or only asked for.
        BOOST_CHECK(
          shard->log->group(vnode(9)).error().code()
          == errc::resource_exhausted);
        auto taken = offered(*shard, groups[0], 1);
        must(report(*shard, *taken));
        auto waits = offered(*shard, groups[1], 2);
        settle();
        BOOST_CHECK(waits->is_waiting());
        staged_batch gone;
        gone.batch.clean(groups[1]);
        must(shard->write(gone));
        taken->batch.batch.release_units();
        settle();
        BOOST_CHECK(waits->refusal() == errc::invalid_argument);
        // Its place is another's now, and one asked for in passing keeps none.
        BOOST_CHECK(shard->log->group(vnode(8)).has_value());
        BOOST_CHECK(shard->create(9)->state().has_value());
        must(shard->close());
    });
}
// What a journal cannot be made of leaves its file its caller's.
SEASTAR_TEST_CASE(journal_refused_leaves_the_file_open) {
    return simulate([](const simulated& with) {
        auto shard = with.journal();
        must(shard->close());
        const auto config = small_journal();
        journal_head head{
          .file = must(shard->done(with.files.open(
            shard->path(),
            {.access = runtime::file_access::read_write,
             .synchronous = true}))),
          .incarnation = fake_shard::incarnation(),
          .end = runtime::file_position{4096}};
        const auto need = must(
          journal::standing_charge(*shard->budget, config));
        const auto refusal = [&](
                               byte_count bytes,
                               const journal_config& of,
                               runtime::file_position end) {
            const auto budget = storage::cut_budget(
              with.manager.acquire_workload(resource::workload_class::metadata),
              {1, bytes, 1});
            head.end = end;
            const auto made = journal::make(
              {.budget = budget.get(),
               .owner = with.owner,
               .latch = shard->latch,
               .commits = seastar::current_scheduling_group()},
              of,
              head,
              2);
            BOOST_REQUIRE(!made.has_value());
            BOOST_CHECK(head.file.state() == runtime::file_state::open);
            BOOST_CHECK_EQUAL(budget->snapshot().bytes, 0U);
            return made.error().code();
        };
        const runtime::file_position begin{4096};
        BOOST_CHECK(
          refusal(byte_count{need.bytes.value() - 1}, config, begin)
          == errc::out_of_range);
        BOOST_CHECK(
          refusal(need.bytes, config, runtime::file_position{})
          == errc::invalid_argument);
        auto other = config;
        other.ring_size = 3;
        BOOST_CHECK(
          refusal(need.bytes, other, begin) == errc::invalid_argument);
        other = config;
        other.cohort_bytes = byte_count{2_MiB};
        BOOST_CHECK(
          refusal(need.bytes, other, begin) == errc::invalid_argument);
        must(shard->done(head.file.close()));
    });
}
// One record takes the entries of several batches, up to the most it holds, and
// the next begins inside one of them.
SEASTAR_TEST_CASE(journal_records_shared_by_batches) {
    return simulate([](const simulated& with) {
        auto shard = with.journal();
        contract::twin log{*shard, 0};
        log.create_in({1});
        auto held = offered(*shard, log.group, 0);
        settle();
        const auto records = shard->log->statistics().records;
        std::vector<std::vector<stated_entry>> parts;
        proposals batches;
        for (std::uint64_t part = 0; part != 3; ++part) {
            auto& entries = parts.emplace_back();
            for (std::uint64_t i = 0; i != 600; ++i)
                entries.push_back(command(1, 1000 * part + i, 32));
            batches.push_back(std::make_unique<proposal>());
            batches.back()->batch.append(log.group, std::nullopt, entries);
            batches.back()->offer(*shard);
        }
        for (auto& batch : batches)
            must(report(*shard, *batch));
        must(report(*shard, *held));
        BOOST_CHECK_EQUAL(shard->log->statistics().records, records + 1 + 2);
        BOOST_CHECK_EQUAL(
          log.group->records().last()->from.value(), 2U + 1 + 1024);
        log.model.append(2, {command(1, 0)});
        for (std::uint64_t part = 0; part != 3; ++part)
            log.model.append(3 + 600 * part, parts[part]);
        log.check();
        // Between two batches, inside the record they share.
        log.append_in(603, {2});
        must(shard->close());
    });
}

namespace {
// Batches of any kind sent while others wait, fly and are reported, the device
// answering one step at a time, against the order in which they were accepted.
void random_flight(const simulated& with, std::uint64_t seed, unsigned steps) {
    auto draw = [state = seed](std::uint64_t below) mutable {
        state += 0x9E3779B97F4A7C15;
        auto z = state;
        z = (z ^ (z >> 30U)) * 0xBF58476D1CE4E5B9;
        z = (z ^ (z >> 27U)) * 0x94D049BB133111EB;
        return (z ^ (z >> 31U)) % below;
    };
    struct flying final {
        std::unique_ptr<proposal> batch;
        std::size_t group;
        // The model's log once this batch is durable, and where its entries
        // began to replace others.
        std::uint64_t last, from;
        bool replaces;
        // Every later one so far was accepted as it was sent.
        bool exact{true};
    };
    auto shard = with.journal(small_journal(), 2);
    std::vector<std::unique_ptr<contract::twin<fake_shard>>> logs;
    for (std::uint32_t number = 0; number != 3; ++number) {
        logs.push_back(
          std::make_unique<contract::twin<fake_shard>>(*shard, number));
        logs.back()->create(1'000'000, {configured(1, voters({7}))});
    }
    std::vector<flying> flights;
    std::uint64_t made = 0;
    const auto check_reports = [&] {
        while (!flights.empty() && flights.front().batch->is_reported()) {
            auto done = std::move(flights.front());
            flights.erase(flights.begin());
            must(report(*shard, *done.batch));
            // Of what it left durable, all that nothing accepted by then was to
            // replace.
            auto end = done.last;
            for (const auto& later : flights)
                if (later.group == done.group && later.replaces)
                    end = std::min(end, later.from - 1);
            const auto told
              = done.batch->batch.batch.changes()[0].durable.index.value();
            if (done.exact)
                BOOST_REQUIRE_EQUAL(told, end);
            else
                BOOST_REQUIRE(told >= end && told <= done.last);
        }
    };
    const auto send = [&](flying next) {
        next.batch->write(*shard);
        flights.push_back(std::move(next));
        if (flights.back().batch->is_waiting())
            for (auto& of : flights)
                of.exact = false;
    };
    for (unsigned step = 0; step != steps; ++step) {
        settle();
        check_reports();
        const auto which = draw(logs.size());
        auto& log = *logs[which];
        const auto first = log.model.first(), last = log.model.last();
        const auto kept = log.model.snapshot()
                            ? log.model.snapshot()->snapshot.last_index.value()
                            : 1;
        switch (draw(7)) {
        case 0:
        case 1: {
            // The device takes one step.
            if (with.drive.events.pending_events() != 0)
                simulation::testing::scheduler_driver_detail::run_next_batch(
                  with.drive.events, 1);
            break;
        }
        case 2: {
            // A snapshot and the compaction to it, of entries that are durable
            // and stay.
            const auto durable = log.group->durable().index.value();
            if (durable <= kept || durable < first) break;
            const auto index = kept + 1 + draw(durable - kept);
            flying next{std::make_unique<proposal>(), which, last, 0, false};
            const auto marker = log.model.taken(index);
            next.batch->batch.batch.mark_snapshot(log.group, marker);
            next.batch->batch.batch.compact(log.group, log_index{index});
            log.model.mark(marker);
            log.model.compact(index);
            send(std::move(next));
            break;
        }
        default: {
            const auto low = kept + 1;
            const auto kind = draw(3);
            const auto at = kind == 0 || low > last ? last + 1
                            : kind == 1             ? low + draw(last - low + 1)
                                                    : low + (last - low) / 2;
            auto term = *log.model.term(at - 1) + draw(2);
            std::vector<stated_entry> entries;
            for (auto count = 1 + draw(9); count != 0; --count) {
                entries.push_back(command(term, ++made, 32 + draw(64)));
                term += draw(4) == 0 ? 1 : 0;
            }
            flying next{
              std::make_unique<proposal>(),
              which,
              at + entries.size() - 1,
              at,
              at <= last};
            next.batch->batch.append(log.group, log_index{at}, entries);
            log.model.append(at, entries);
            send(std::move(next));
        }
        }
        // One that waits for a read is accepted before anything goes on from
        // it.
        for (std::size_t i = 0; i != flights.size(); ++i)
            while (flights[i].batch->is_waiting())
                fixture::one_event{&with.drive.events}(
                  *flights[i].batch->accepted)
                  .get();
    }
    for (auto& of : flights)
        must(report(*shard, *of.batch));
    for (auto& log : logs) {
        const auto found = difference(*shard, log->group, log->model);
        BOOST_REQUIRE_MESSAGE(
          found.empty(), "seed " << seed << ": they differ in the " << found);
    }
    must(shard->close());
}
} // namespace
SEASTAR_TEST_CASE(journal_random_batches_in_flight) {
    for (std::uint64_t seed = 1; seed != 9; ++seed)
        co_await simulate(
          [seed](const simulated& with) { random_flight(with, seed, 400); });
}

// A proposal of a term its group has left while it waited is refused, not
// taken for a defect.
SEASTAR_TEST_CASE(journal_refuses_a_proposal_of_an_older_term) {
    return simulate([](const simulated& with) {
        auto config = small_journal();
        config.pending_proposals = 1;
        config.pending_proposal_bytes = byte_count{1_MiB};
        auto shard = with.journal(config);
        const auto group = shard->create(0);
        auto taken = offered(*shard, group, 1);
        must(report(*shard, *taken));
        auto waits = offered(*shard, group, 2);
        settle();
        BOOST_CHECK(waits->is_waiting());
        staged_batch moved;
        moved.batch.put_hard_state(
          group, {log_term{2}, std::nullopt, log_index{2}, voter(7).replica});
        moved.append(group, log_index{3}, {command(2, 3)});
        must(shard->write(moved));
        taken->batch.batch.release_units();
        settle();
        BOOST_CHECK(waits->refusal() == errc::invalid_argument);
        // Its units came back.
        auto next = std::make_unique<proposal>();
        next->batch.append(group, std::nullopt, {command(2, 4)});
        next->offer(*shard);
        must(report(*shard, *next));
        BOOST_CHECK_EQUAL(group->last_index().value(), 4U);
        must(shard->close());
        next.reset();
    });
}

// The first change of a group in a life opens with its hard state, in the same
// write, whatever the change is; a group that changes nothing writes nothing.
SEASTAR_TEST_CASE(journal_opens_a_group_with_its_first_change) {
    return simulate([](const simulated& with) {
        auto shard = with.journal();
        const auto groups = create(*shard, 3);
        const hard_state opening{
          log_term{2}, voter(7), log_index{1}, voter(7).replica};
        for (const auto& group : groups)
            group->open_with(opening);
        auto first = std::make_unique<proposal>();
        // Alone it would fill a block to the last hundred bytes; the hard state
        // before it takes the write into another.
        first->batch.append(groups[0], std::nullopt, {command(2, 1, 3848)});
        first->offer(*shard);
        settle();
        auto second = std::make_unique<proposal>();
        second->batch.append(groups[0], std::nullopt, {command(2, 2)});
        second->offer(*shard);
        must(report(*shard, *first));
        must(report(*shard, *second));
        BOOST_CHECK(groups[0]->state() == opening);
        // A snapshot's marker opens too.
        staged_batch marker;
        marker.batch.mark_snapshot(
          groups[1],
          {vnode(1),
           snapshot_marker_kind::taken,
           reference(1, 1),
           groups[1]->encoded_chain(),
           voters({7})});
        marker.batch.compact(groups[1], log_index{1});
        must(shard->write(marker));
        BOOST_CHECK(groups[1]->state() == opening);
        BOOST_CHECK(groups[2]->state() != opening);
        must(shard->close());
        first.reset();
        second.reset();
        const auto writes = shard->scan();
        std::vector<std::uint32_t> opened;
        for (std::size_t i = 4; i != writes.size(); ++i) {
            // Before anything else of its group's.
            for (std::size_t at = 0; at != writes[i].size(); ++at) {
                const auto* state = std::get_if<hard_state_record>(
                  &writes[i][at].value);
                if (!state) continue;
                BOOST_CHECK_EQUAL(at, 0U);
                BOOST_CHECK(state->state == opening);
                opened.push_back(state->group.number);
            }
        }
        BOOST_CHECK((opened == std::vector<std::uint32_t>{0, 1}));
    });
}

// The first write that fails ends the journal: what was accepted is told so and
// written never, and what waited ends as if it was closed.
SEASTAR_TEST_CASE(journal_ends_at_its_first_failed_write) {
    // The writes before the one that fails: the file's zeros and its header,
    // and a group's creation.
    std::uint64_t before = 0;
    co_await simulate([&before](const simulated& with) {
        auto shard = with.journal();
        static_cast<void>(shard->create(0));
        before = with.submitted(fake_submission_kind::write);
        must(shard->close());
    });
    for (const auto action :
         {runtime::fault_action::file_failure_before_effect,
          runtime::fault_action::file_failure_after_prefix}) {
        fixture::environment_options options{.long_run = true};
        options.faults.push_back(
          fixture::fault_at(
            1,
            runtime::builtin_fault_point::file_write,
            std::nullopt,
            before + 1,
            action));
        co_await simulate(
          [](const simulated& with) {
              auto config = small_journal();
              config.pending_proposals = 4;
              config.pending_proposal_bytes = byte_count{1_MiB};
              auto shard = with.journal(config);
              const auto group = shard->create(0);
              auto flying = offered(*shard, group, 1);
              settle();
              auto behind = offered(*shard, group, 2);
              auto last = offered(*shard, group, 3);
              // The group's creation took no units; each of these a quarter.
              auto third = offered(*shard, group, 4);
              auto waits = offered(*shard, group, 5);
              settle();
              BOOST_CHECK(behind->is_accepted());
              BOOST_CHECK(waits->is_waiting());
              const auto writes = with.submitted(fake_submission_kind::write);
              for (auto* offer : {&flying, &behind, &last, &third}) {
                  const auto told = report(*shard, **offer);
                  BOOST_REQUIRE(!told.has_value());
                  BOOST_CHECK(told.error().code() == errc::io_failure);
              }
              settle();
              BOOST_CHECK(waits->refusal() == errc::closed);
              BOOST_CHECK_EQUAL(
                with.submitted(fake_submission_kind::write), writes);
              BOOST_CHECK(shard->log->failure().failed());
              // The device's other owners hear of it.
              BOOST_CHECK(shard->latch->failure().has_value());
              BOOST_CHECK_EQUAL(group->last_index().value(), 1U);
              auto late = offered(*shard, group, 6);
              settle();
              BOOST_CHECK(late->refusal() == errc::closed);
              const auto closed = shard->close();
              BOOST_REQUIRE(!closed.has_value());
              BOOST_CHECK(closed.error().code() == errc::io_failure);
          },
          std::move(options));
    }
}
// What another owner on the device met withholds a report as the journal's own
// failure does.
SEASTAR_TEST_CASE(journal_reports_nothing_after_its_device_failed) {
    return simulate([](const simulated& with) {
        auto shard = with.journal();
        const auto group = shard->create(0);
        auto flying = offered(*shard, group, 1);
        settle();
        shard->latch->observe(
          runtime::make_file_error(
            errc::io_failure, runtime::file_failure_detail::device_io));
        BOOST_CHECK(!report(*shard, *flying).has_value());
        BOOST_CHECK_EQUAL(group->last_index().value(), 1U);
        BOOST_CHECK(!shard->close().has_value());
    });
}

// Nothing is charged between a batch's acceptance and its report, and what its
// places took of the histories comes back when its entries leave.
SEASTAR_TEST_CASE(journal_accepted_batches_charge_nothing) {
    return simulate([](const simulated& with) {
        auto shard = with.journal();
        const auto config = small_journal();
        const auto standing = must(
          journal::standing_charge(*shard->budget, config));
        const auto made = shard->budget->snapshot();
        BOOST_CHECK_EQUAL(made.bytes, standing.bytes.value());
        BOOST_CHECK_EQUAL(made.tasks, standing.tasks);
        BOOST_CHECK_EQUAL(made.handles, standing.handles);
        const auto groups = create(*shard, 2);
        const auto rest = shard->log->history_held();
        proposals offers;
        for (std::uint64_t i = 0; i != 100; ++i)
            offers.push_back(offered(*shard, groups[i % 2], i));
        settle();
        const auto accepted = shard->budget->snapshot();
        BOOST_CHECK_EQUAL(accepted.bytes, made.bytes);
        for (auto& offer : offers)
            must(report(*shard, *offer));
        const auto after = shard->budget->snapshot();
        BOOST_CHECK_EQUAL(after.bytes, made.bytes);
        BOOST_CHECK_EQUAL(after.accepted, made.accepted);
        // One record of each of two writes for each group.
        BOOST_CHECK_LE(
          shard->log->history_held().value(),
          rest.value() + 2 * 2 * record_place_charge.value());
        for (const auto& group : groups) {
            staged_batch done;
            done.batch.mark_snapshot(
              group,
              {group->id(),
               snapshot_marker_kind::taken,
               reference(group->last_index().value(), 1),
               group->encoded_chain(),
               voters({7})});
            done.batch.compact(group, group->last_index());
            must(shard->write(done));
        }
        settle();
        // A configuration a group.
        BOOST_CHECK_EQUAL(
          shard->log->history_held().value(),
          2 * configuration_place_charge(voters({7})).value());
        must(shard->close());
        for (auto& offer : offers)
            offer->batch.batch.release_units();
    });
}

// A batch that no write could hold, one for a group of another shard's, and a
// proposal of anything but entries to go last.
SEASTAR_TEST_CASE(journal_refuses_what_it_cannot_hold) {
    return simulate([](const simulated& with) {
        auto shard = with.journal();
        const auto group = shard->create(0);
        proposal large;
        std::vector<stated_entry> entries;
        for (std::uint64_t i = 0; i != 16; ++i)
            entries.push_back(command(1, i, 65'536));
        large.batch.append(group, std::nullopt, entries);
        large.offer(*shard);
        settle();
        BOOST_CHECK(large.refusal() == errc::out_of_range);
        // Records that a write could hold, but not both.
        const auto other = shard->create(1);
        proposal both;
        entries.resize(9);
        both.batch.append(group, std::nullopt, entries);
        both.batch.append(other, std::nullopt, entries);
        both.offer(*shard);
        settle();
        BOOST_CHECK(both.refusal() == errc::out_of_range);
        proposal placed;
        placed.batch.append(group, log_index{2}, {command(1, 1)});
        placed.offer(*shard);
        settle();
        BOOST_CHECK(placed.refusal() == errc::invalid_argument);
        proposal nothing;
        nothing.offer(*shard);
        settle();
        BOOST_CHECK(nothing.refusal() == errc::invalid_argument);
        BOOST_CHECK(
          shard->log->group(vnode(256)).error().code()
          == errc::invalid_argument);
        BOOST_CHECK(
          shard->log->group({group_kind::shard_catalog, 1}).error().code()
          == errc::invalid_argument);
        BOOST_CHECK(
          shard->log->group({group_kind::shard_catalog, 0}).has_value());
        BOOST_CHECK_EQUAL(shard->log->groups().size(), 2U);
        must(shard->close());
    });
}

// Any one allocation may fail, from a proposal's preparation to its report:
// nobody is answered before the write is durable, and the journal and all it
// holds end closed.
#if defined(SEASTAR_ENABLE_ALLOC_FAILURE_INJECTION)
SEASTAR_TEST_CASE(journal_allocation_failures) {
    return seastar::async([] {
        using runtime::testing::allocation_window;
        const auto sample = std::getenv("KWAQUE_FULL_SWEEPS") != nullptr ? 0U
                                                                         : 40U;
        const auto swept = runtime::testing::sweep_allocation_failures(
          sample, [](allocation_window& window) {
              simulate([&window](const simulated& with) {
                  auto shard = with.journal();
                  contract::twin log{*shard, 0};
                  log.create_in({1, 1, 1});
                  const auto other = shard->create(1);
                  auto entries = std::make_unique<proposal>();
                  entries->batch.append(
                    log.group, std::nullopt, {command(1, 1), command(1, 2)});
                  entries->batch.append(
                    other, std::nullopt, {configured(1, voters({7, 8}))});
                  auto overwrite = std::make_unique<proposal>();
                  overwrite->batch.append(
                    log.group, log_index{2}, {command(1, 7, 3000)});
                  const auto offer = [&](proposal& of, bool own) {
                      try {
                          if (own)
                              of.write(*shard);
                          else
                              of.offer(*shard);
                          settle();
                          // No device has run: only a failure is told.
                          if (of.is_reported())
                              BOOST_CHECK(shard->log->failure().failed());
                      } catch (const std::bad_alloc&) {
                          // Its caller's own frame.
                          of.accepted.reset();
                      }
                  };
                  window.open();
                  offer(*entries, false);
                  offer(*overwrite, true);
                  runtime::result<void> last{};
                  for (auto* of : {&*entries, &*overwrite}) {
                      if (!of->accepted) continue;
                      // It waits for a read.
                      while (of->is_waiting())
                          fixture::one_event{&shard->drive.events}(
                            *of->accepted)
                            .get();
                      if (!of->is_accepted()) continue;
                      if (const auto told = report(*shard, *of); !told)
                          last = told;
                  }
                  window.close();
                  // A read that failed for it ends the journal too, with no
                  // batch accepted that could be told.
                  const bool failed = shard->log->failure().failed();
                  if (!last) BOOST_CHECK(failed);
                  if (!failed)
                      BOOST_CHECK_EQUAL(with.volatile_pages(*shard), 0U);
                  // The groups hold what was reported and nothing else.
                  const auto end = log.group->last_index().value();
                  BOOST_CHECK(end == 2 || end == 3 || end == 5);
                  const auto closed = shard->close();
                  BOOST_CHECK_EQUAL(closed.has_value(), !failed);
              }).get();
          });
        runtime::testing::print_sweep("a proposal and an overwrite", swept);
        BOOST_CHECK_GT(swept.points, 0U);
        BOOST_CHECK_GT(swept.failed, 0U);
        BOOST_CHECK_EQUAL(swept.leaks, 0U);
    });
}
#endif
