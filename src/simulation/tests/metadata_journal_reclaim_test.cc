#include "src/base/error.h"
#include "src/base/units.h"
#include "src/bytes/fragmented_buffer.h"
#include "src/raft/group_log.h"
#include "src/raft/group_snapshots.h"
#include "src/raft/journal.h"
#include "src/raft/journal_files.h"
#include "src/raft/journal_reclaim.h"
#include "src/raft/journal_recovery.h"
#include "src/raft/tests/journal_harness.h"
#include "src/raft/tests/journal_machine.h"
#include "src/runtime/first_failure.h"
#include "src/runtime/testing/allocation_failures.h"
#include "src/simulation/fake_file.h"
#include "src/simulation/fake_file_test_support.h"
#include "src/simulation/tests/journal_simulation.h"
#include "src/simulation/tests/journal_stage.h"
#include "src/simulation/tests/local_store_fixture.h"

#include <seastar/core/abort_source.hh>
#include <seastar/testing/test_case.hh>
#include <seastar/testing/thread_test_case.hh>

#include <boost/test/unit_test.hpp>

#include <algorithm>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <map>
#include <optional>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

// A journal that gives its room back while it runs: a set of files that never
// grows takes commands for ever, whatever its groups do, and no entry that was
// answered goes with a file.
namespace {
using namespace kwaque;
using namespace kwaque::raft;
using namespace kwaque::raft::testing;
using namespace kwaque::raft::testing::journal_simulation;
using namespace std::chrono_literals;
// The group's first entry lies in the present head from here on.
void begin_here(journal_stage& on, std::uint32_t group) {
    on.set(group, 1);
    BOOST_REQUIRE(
      on.shard->done(on.snapshots->write(on.group(group)))
      == snapshot_end::marked);
    on.set(group, 2);
}
// `count` commands of one group, some at a time.
void keep_busy(
  journal_stage& on,
  std::uint32_t group,
  std::uint64_t count,
  std::size_t bytes = 60'000) {
    answers told;
    for (std::uint64_t i = 0; i != count; ++i) {
        told.push_back(on.propose(group, i % 32, bytes));
        if (told.size() == 8) all_applied(on, std::exchange(told, {}));
    }
    all_applied(on, std::move(told));
}
// What a start has of every group is what they were.
void starts_again(journal_stage& on) {
    const auto before = on.state.tables;
    on.lose_power();
    must(on.start());
    BOOST_CHECK(on.state.tables == before);
}
} // namespace

// As many groups as the largest ring gives one shard: a file is begun with what
// each was, the file that they rest in is given back, and a start has them all.
SEASTAR_TEST_CASE(the_most_groups_go_on_and_start) {
    return simulate([](const simulated& with) {
        constexpr std::uint32_t rests = 2'048;
        auto config = small_journal();
        config.ring_size = model::ring_size_max;
        config.groups = rests + 1;
        config.file_bytes = byte_count{
          (journal::least_file_bytes(config).value() + 1_MiB - 1) / 1_MiB
          * 1_MiB};
        config.history_bytes = journal::least_history(config);
        journal_stage on{with, config, {.groups = 1, .reclaims = false}};
        std::vector<group_id> ids;
        for (std::uint32_t number = 1; number <= rests; ++number)
            ids.push_back(vnode(number));
        journal_groups groups{
          .ids = ids,
          .mint = []() noexcept { return voter(7).replica; },
          .first_command =
            [](group_id) {
                return runtime::result<bytes::fragmented_buffer>{
                  bytes_of(table_machine::setting(0, 0))};
            }};
        must(on.shard->done(
          begin_groups(*on.shard->log, voter(7).broker, groups)));
        on.fill_file(0);
        BOOST_REQUIRE_EQUAL(on.shard->log->files_in_use(), 2U);
        on.reclaim();
        on.rest();
        BOOST_CHECK_EQUAL(on.shard->log->files_in_use(), 1U);
        BOOST_CHECK_EQUAL(on.reclaimer->statistics().carried, rests);
        on.restart();
        BOOST_CHECK_EQUAL(on.shard->log->groups().size(), rests + 1);
        for (const auto id : ids)
            BOOST_REQUIRE_EQUAL(
              must(on.shard->log->group(id))->last_index().value(), 2U);
        must(on.close());
    });
}

// Groups that rest are carried from file to file and never snapshotted, however
// often the set turns over beside them.
SEASTAR_TEST_CASE(idle_groups_are_carried) {
    return simulate([](const simulated& with) {
        auto config = small_journal();
        config.ring_size = 512;
        config.file_bytes = byte_count{5_MiB};
        journal_stage on{with, config, {.groups = 257}};
        for (std::uint32_t group = 1; group != 257; ++group)
            on.set(group, group);
        const auto rests = on.state.tables;
        std::uint64_t carries = 0, turns = 0;
        for (; turns != 3; ++turns) {
            const auto before = on.reclaimer->statistics().carries;
            const auto marked = on.snapshots->statistics().marked;
            const auto cuts = on.shard->log->statistics().cuts;
            while (on.shard->log->statistics().cuts != cuts + config.files)
                keep_busy(on, 0, 8);
            carries = on.reclaimer->statistics().carries - before;
            // One group at most is snapshotted for a file, and the others are
            // in a write or two.
            BOOST_CHECK_LE(
              on.snapshots->statistics().marked - marked, config.files);
            BOOST_CHECK_LE(carries, 2U * config.files);
        }
        BOOST_CHECK_GT(on.reclaimer->statistics().carried, 2U * 256U);
        on.shard->log->each_group([&](const group_log_ptr& group) {
            BOOST_CHECK_EQUAL(
              group->snapshot().has_value(), group->id() == vnode(0));
        });
        for (std::uint32_t group = 1; group != 257; ++group)
            BOOST_REQUIRE(
              on.state.tables[vnode(group)] == rests.at(vnode(group)));
        starts_again(on);
        must(on.close());
    });
}

// Of the groups whose entries lie in the oldest file, those with many are
// snapshotted; one that has nothing there is left alone.
SEASTAR_TEST_CASE(a_stale_group_is_snapshotted) {
    return simulate([](const simulated& with) {
        journal_stage on{with, short_files(6), {.groups = 4}};
        // More than is carried, once, and then nothing.
        keep_busy(on, 1, 3);
        on.set(2, 1);
        while (on.snapshots->statistics().marked < 2)
            keep_busy(on, 0, 4);
        BOOST_CHECK(on.group(1)->snapshot());
        BOOST_CHECK(!on.group(2)->snapshot());
        BOOST_CHECK(!on.group(3)->snapshot());
        BOOST_CHECK(on.others() == on.named());
        starts_again(on);
        must(on.close());
    });
}

// The smallest set there may be, and commands of the largest size: none of them
// waits for ever.
SEASTAR_TEST_CASE(the_smallest_set_never_stops) {
    return simulate([](const simulated& with) {
        auto config = short_files();
        config.pending_proposal_bytes = config.cohort_bytes;
        journal_stage on{with, config, {.groups = 1}};
        BOOST_REQUIRE_EQUAL(config.files, journal_files_min);
        keep_busy(on, 0, 200, journal_command_bytes_max.value());
        BOOST_CHECK_GT(on.shard->log->statistics().zeroed, 8U);
        BOOST_CHECK_EQUAL(on.others().size(), 1U);
        starts_again(on);
        keep_busy(on, 0, 60, journal_command_bytes_max.value());
        must(on.close());
    });
}

// The power goes at any event while files are given back, with a snapshot's
// marker durable and its file not yet free, or a carry half written: nothing
// that was answered is lost, and the set goes on.
SEASTAR_THREAD_TEST_CASE(reclamation_cut_everywhere) {
    std::uint64_t carried = 0, snapshots = 0;
    for (std::uint64_t at = 1; at < 900; at += 23) {
        fixture::environment_options options{.long_run = true};
        options.crash = simulation::fake_crash_policy{
          .data_percent = static_cast<std::uint8_t>(at % 3 * 50)};
        simulate(
          [&](const simulated& with) {
              journal_stage on{with, short_files(), {.groups = 4}};
              for (std::uint32_t group = 1; group != 4; ++group)
                  for (std::uint64_t key = 0; key != 3; ++key)
                      on.set(group, key);
              // What was answered, beside what may have been accepted.
              std::map<group_id, std::uint64_t> answered;
              for (const auto& [id, held] : on.state.tables)
                  answered[id] = held.commands;
              keep_busy(on, 0, 24);
              with.drive.supply->events = at;
              answers told;
              while (!with.drive.supply->down) {
                  if (told.size() < 4) told.push_back(on.propose(0, 1, 60'000));
                  if (!with.drive.step().get()) break;
                  std::erase_if(told, [&](auto& one) {
                      if (!one.available()) return false;
                      if (const auto done = one.get(); done)
                          answered[vnode(0)] = done->first;
                      return true;
                  });
              }
              carried += on.reclaimer->statistics().carried;
              snapshots += on.snapshots->statistics().marked;
              on.crashed();
              for (auto& one : told)
                  if (const auto done = one.get(); done)
                      answered[vnode(0)] = done->first;
              must(on.start());
              for (const auto& [id, commands] : answered)
                  BOOST_CHECK_MESSAGE(
                    on.state.tables[id].commands >= commands,
                    "cut at " << at << ": group " << id.number);
              BOOST_CHECK(on.others() == on.named());
              keep_busy(on, 0, 24);
              must(on.close());
          },
          std::move(options))
          .get();
    }
    BOOST_CHECK_GT(carried, 30U);
    BOOST_CHECK_GT(snapshots, 30U);
}

// A command that comes between a carry's read and its write is behind the
// entries that were read: written all the same, the carry would undo it.
SEASTAR_TEST_CASE(a_carry_drops_nothing) {
    return simulate([](const simulated& with) {
        journal_stage on{with, short_files(), {.groups = 2}};
        for (std::uint64_t key = 0; key != 20; ++key)
            on.set(1, key);
        std::uint64_t key = 100;
        while (!on.group(1)->snapshot()) {
            answers told;
            told.push_back(on.propose(0, 1, 60'000));
            // One of the light group's at every event, while it is being read
            // too.
            while (!told.front().available()) {
                BOOST_REQUIRE(with.drive.step().get());
                if (told.size() < 32 && on.shard->log->needs().oldest_file)
                    told.push_back(on.propose(1, ++key));
            }
            all_applied(on, std::move(told));
        }
        // Too busy to be carried, it was snapshotted; once it rests, and what
        // was decided while it did not is done, it is carried again.
        BOOST_CHECK_GT(on.reclaimer->statistics().dropped, 1U);
        BOOST_CHECK_EQUAL(on.reclaimer->statistics().carried, 0U);
        on.rest();
        on.set(1, ++key);
        while (on.reclaimer->statistics().carried == 0)
            keep_busy(on, 0, 4);
        starts_again(on);
        must(on.close());
    });
}

// While a file is begun, while one given back is still to be zeroed and while
// what a snapshot gave up is still to be dropped, the journal needs nothing:
// the last free file holds the records of one reclaim only, and what is on its
// way out is not asked for twice.
SEASTAR_TEST_CASE(nothing_is_asked_while_something_is_on_its_way) {
    return simulate([](const simulated& with) {
        auto config = short_files();
        config.file_bytes = byte_count{8_MiB};
        journal_stage on{with, config, {.groups = 3, .reclaims = false}};
        auto& log = *on.shard->log;
        // Asked where the journal says that there is something to ask for.
        std::uint64_t asked = 0, dropping = 0;
        log.on_need([&]() noexcept {
            ++asked;
            log.each_group([&](const group_log_ptr& group) noexcept {
                dropping += group->trimming ? 1 : 0;
            });
        });
        // More places than are dropped between two writes.
        for (std::uint64_t key = 0; key != 1'100; ++key)
            on.set(1, key % 8);
        while (log.files_in_use() == 1)
            BOOST_REQUIRE(on.shard->done(on.propose(0, 1, 60'000)));
        BOOST_CHECK(log.needs().oldest_file);
        // What holds the second file once the first one is given back.
        begin_here(on, 2);
        // A command that begins the next file, at every event until it is
        // answered: the batches of that file wait for the seal of this one.
        std::uint64_t begun = 0;
        while (log.files_in_use() == 2) {
            auto told = on.propose(0, 1, 60'000, journal_lane::freeing);
            while (!told.available()) {
                BOOST_REQUIRE(with.drive.step().get());
                if (log.files_in_use() == 2 || told.available()) continue;
                ++begun;
                BOOST_REQUIRE(!log.needs().any());
            }
            BOOST_REQUIRE(told.get());
        }
        BOOST_CHECK_GT(begun, 1U);
        std::uint64_t zeroing = 0;
        const auto zeroes = [&] {
            return log.files_in_use() + log.files_free() != config.files;
        };
        for (const std::uint32_t group : {0U, 1U}) {
            auto written = on.snapshots->write(on.group(group));
            while (!written.available() || zeroes()) {
                BOOST_REQUIRE(with.drive.step().get());
                if (!zeroes()) continue;
                ++zeroing;
                BOOST_REQUIRE_EQUAL(log.files_in_use(), 2U);
                BOOST_REQUIRE(!log.needs().any());
            }
            BOOST_CHECK(written.get() == snapshot_end::marked);
        }
        BOOST_CHECK_GT(zeroing, 3U);
        BOOST_CHECK(log.needs().oldest_file);
        BOOST_CHECK_GT(asked, 3U);
        BOOST_CHECK_EQUAL(dropping, 0U);
        log.on_need({});
        starts_again(on);
        must(on.close());
    });
}

// Many files are given back one behind the other, with nobody there to write
// anything: each that is zeros again asks for the next.
SEASTAR_TEST_CASE(a_full_set_is_given_back_at_rest) {
    return simulate([](const simulated& with) {
        auto config = short_files(10);
        config.groups = 8;
        journal_stage on{with, config, {.groups = 8, .reclaims = false}};
        const auto& log = *on.shard->log;
        // Each file is held by an entry of a group of its own, which is carried
        // in less time than a file takes to be zeroed.
        for (std::uint32_t group = 1; group != 8; ++group) {
            begin_here(on, group);
            on.fill_file(0);
        }
        BOOST_REQUIRE(
          on.shard->done(on.snapshots->write(on.group(0)))
          == snapshot_end::marked);
        BOOST_REQUIRE_EQUAL(log.files_in_use(), 8U);
        const auto marked = on.snapshots->statistics().marked;
        on.reclaim();
        pass(with, 900ms);
        BOOST_CHECK(!log.needs().any());
        BOOST_CHECK_LT(log.files_in_use(), 5U);
        BOOST_CHECK_EQUAL(on.snapshots->statistics().marked, marked);
        BOOST_CHECK_GT(on.reclaimer->statistics().carries, 2U);
        starts_again(on);
        must(on.close());
    });
}

// The last command that waits for room leaves, and there is as little of it as
// before: that is told until a file was given back.
SEASTAR_TEST_CASE(a_full_journal_is_told_until_it_has_room) {
    return simulate([](const simulated& with) {
        journal_stage on{with, short_files(), {.groups = 1, .reclaims = false}};
        BOOST_CHECK(!on.shard->told_waiting);
        answers told;
        seastar::abort_source leaves;
        while (!on.shard->told_waiting) {
            told.push_back(on.now->propose(
              {on.group(0),
               bytes_of(table_machine::setting(1, told.size(), 60'000))},
              journal_lane::ordinary,
              &leaves));
            for (unsigned i = 0; i != 20 && !told.back().available(); ++i)
                with.drive.step().get();
        }
        leaves.request_abort();
        settle();
        for (auto& one : told)
            static_cast<void>(on.shard->done(std::move(one)));
        BOOST_CHECK(on.shard->told_waiting);
        // What fits the head makes no difference.
        on.set(0, 1);
        BOOST_CHECK(on.shard->told_waiting);
        on.reclaim();
        pass(with, 1s);
        BOOST_CHECK(!on.shard->told_waiting);
        must(on.close());
    });
}

// A group is judged by what it holds when it is read, not by what it held when
// its file was looked at: one that grew past what is carried is snapshotted,
// and nothing stops.
SEASTAR_TEST_CASE(a_group_that_grows_is_judged_again) {
    return simulate([](const simulated& with) {
        journal_stage on{with, short_files(), {.groups = 4}};
        for (std::uint32_t group = 1; group != 4; ++group)
            on.set(group, 1);
        while (!on.shard->log->needs().oldest_file)
            on.set(0, 1, 60'000);
        // While the first of them is carried, the others get more than fits a
        // write.
        answers told;
        for (std::uint64_t i = 0; i != 12; ++i)
            told.push_back(on.propose(1 + i % 3, i, 60'000));
        all_applied(on, std::move(told));
        keep_busy(on, 0, 60);
        BOOST_CHECK_GT(on.shard->log->statistics().zeroed, 3U);
        for (std::uint32_t group = 1; group != 4; ++group)
            BOOST_CHECK(on.group(group)->snapshot());
        starts_again(on);
        must(on.close());
    });
}

// The same while the entries of the one before it are written: a command of its
// own may be durable in that very write.
SEASTAR_THREAD_TEST_CASE(a_group_that_grows_beside_a_carry_is_judged_again) {
    std::uint64_t snapshots = 0, carried = 0;
    for (std::uint64_t at = 0; at != 24; ++at)
        simulate([&](const simulated& with) {
            journal_stage on{
              with, short_files(), {.groups = 3, .reclaims = false}};
            // Two that fit no write together.
            for (const std::uint32_t group : {1U, 2U})
                on.set(group, 1, 40'000);
            while (!on.shard->log->needs().oldest_file)
                on.set(0, 1, 60'000);
            on.reclaim();
            for (std::uint64_t i = 0; i != at; ++i)
                with.drive.step().get();
            BOOST_REQUIRE(on.shard->done(on.propose(2, 2, 60'000)));
            keep_busy(on, 0, 12);
            pass(with, 1s);
            BOOST_CHECK(!on.shard->log->needs().any());
            snapshots += on.group(2)->snapshot() ? 1 : 0;
            carried += on.group(2)->snapshot() ? 0 : 1;
            starts_again(on);
            must(on.close());
        }).get();
    BOOST_CHECK_GT(snapshots, 0U);
    BOOST_CHECK_GT(carried, 0U);
}

// Files that were made for a smaller size stay as they are while they are in
// use, and one reclaim has to fit them.
SEASTAR_TEST_CASE(a_smaller_file_bounds_what_is_carried) {
    return simulate([](const simulated& with) {
        auto config = small_journal();
        config.groups = 64;
        config.cohort_bytes = byte_count{256_KiB};
        config.file_bytes = journal::least_file_bytes(config);
        journal_stage on{with, config, {.groups = 64, .reclaims = false}};
        const auto most = on.shard->log->carried_most();
        BOOST_CHECK_LE(64 * 2 * most, config.file_bytes.value());
        while (on.shard->log->files_in_use() == 1)
            keep_busy(on, 0, 1);
        must(on.close());
        on.shard->log.reset();
        on.shard->configure(
          config.files, byte_count{4 * config.file_bytes.value()});
        must(on.start());
        BOOST_CHECK_EQUAL(on.shard->log->carried_most(), most);
        must(on.close());
    });
}

// Memory refused at any allocation while files are given back is asked for
// again, or ends the journal where a write was refused it: nothing that was
// answered is lost, and the set goes on.
SEASTAR_THREAD_TEST_CASE(reclamation_refused_memory) {
    if (!runtime::testing::allocation_failures_available) return;
    std::uint64_t points = 0, ended = 0, went_on = 0;
    constexpr auto none = runtime::testing::allocation_window::never;
    const auto run = [&](std::uint64_t at) {
        simulate([&](const simulated& with) {
            journal_stage on{with, short_files(), {.groups = 3}};
            on.set(1, 1);
            on.set(1, 2);
            keep_busy(on, 2, 3);
            while (!on.shard->log->needs().oldest_file)
                on.set(0, 1, 60'000);
            const auto before = on.state.tables;
            for (const auto group :
                 {seastar::current_scheduling_group(),
                  on.shard->budget->scheduling_group()})
                runtime::testing::grow_task_queue(group).get();
            runtime::testing::allocation_window window{at};
            window.open();
            // Until the oldest file is free, or a refusal is waited out.
            const auto zeroed = on.shard->log->statistics().zeroed;
            for (unsigned i = 0; i != 3000; ++i)
                if (
                  !with.drive.step().get()
                  || on.shard->log->statistics().zeroed != zeroed)
                    break;
            window.close();
            if (at == none) points = window.points();
            BOOST_CHECK_EQUAL(on.snapshot_failures, 0U);
            if (on.shard->log->failure().failed()) {
                ++ended;
                on.lose_power();
                must(on.start());
                BOOST_CHECK(on.state.tables == before);
            } else {
                ++went_on;
            }
            keep_busy(on, 0, 30);
            BOOST_CHECK(!on.shard->log->failure().failed());
            starts_again(on);
            must(on.close());
        }).get();
    };
    // The first run counts them, and refuses none.
    run(none);
    for (const auto at : runtime::testing::sampled_allocation_points(
           points,
           std::getenv("KWAQUE_FULL_SWEEPS") != nullptr ? 0 : 120,
           runtime::testing::sweep_offset())) {
        BOOST_TEST_CONTEXT("point " << at)
        run(at);
    }
    BOOST_CHECK_GT(ended, 0U);
    BOOST_CHECK_GT(went_on, 20U);
}

// A shard whose commands are small fills what the histories may hold long
// before it fills files, and gives that back too: for ever, where it would stop
// for ever without.
SEASTAR_THREAD_TEST_CASE(a_small_shard_reclaims_by_memory) {
    // Of its groups, as many as have a command in each write.
    for (const std::uint32_t busy : {64U, 16U}) {
        // A write is as long as many reads.
        constexpr runtime::monotonic_duration write{1'000};
        fixture::environment_options options{.long_run = true};
        options.write_latency = {write, write};
        simulate(
          [busy](const simulated& with) {
              // Twice as many files as all that is written fills.
              auto config = short_files(16);
              config.groups = 64;
              config.file_bytes = journal::least_file_bytes(config);
              config.pending_proposals = 64;
              config.history_bytes = journal::least_history(config);
              journal_stage on{with, config, {.groups = 64}};
              const auto at_most = config.history_bytes.value();
              std::uint64_t highest = 0;
              constexpr std::uint64_t commands = 200;
              std::uint32_t next = 0;
              for (std::uint64_t i = 0; i != commands * 64 / busy; ++i) {
                  answers told;
                  for (std::uint32_t one = 0; one != busy; ++one)
                      told.push_back(on.propose(next++ % 64, i, 32));
                  all_applied(on, std::move(told));
                  highest = std::max(
                    highest, on.shard->log->history_held().value());
              }
              BOOST_CHECK_GT(highest, at_most / 2);
              BOOST_CHECK_LE(highest, at_most);
              BOOST_CHECK(!on.shard->log->needs().oldest_file);
              const auto marked = on.snapshots->statistics().marked;
              const auto carried = on.reclaimer->statistics().carried;
              BOOST_TEST_MESSAGE(
                busy << " busy: " << carried << " carried, " << marked
                     << " snapshotted");
              // One whose commands never leave a moment for a carry is
              // snapshotted. Another one's records become one until its entries
              // are too many to be carried, which costs it one snapshot.
              if (busy == 64) {
                  BOOST_CHECK_GT(marked, 0U);
              } else {
                  BOOST_CHECK_LE(marked, 64U);
                  BOOST_CHECK_GT(carried, marked);
              }
              starts_again(on);
              must(on.close());
          },
          std::move(options))
          .get();
    }
}

// Where the group that holds the most of the histories can only be snapshotted
// and the device has no room for that, those that a carry helps are carried
// meanwhile: at once, and not when the journal next writes.
SEASTAR_TEST_CASE(a_refused_snapshot_leaves_the_carries) {
    fixture::environment_options options{.long_run = true};
    options.capacity = byte_count{34_MiB};
    return simulate(
      [](const simulated& with) {
          auto config = short_files();
          config.file_bytes = byte_count{8_MiB};
          config.pending_proposals = 64;
          config.history_bytes = journal::least_history(config);
          journal_stage on{with, config, {.groups = 4, .reclaims = false}};
          const auto& log = *on.shard->log;
          const auto half = config.history_bytes.value() / 2;
          // Each a record of its own: too much to be carried, in fewer places
          // than the histories may hold; then small ones.
          while (on.group(0)->retained(1_MiB) <= log.carried_most())
              on.set(0, 1, 80);
          BOOST_REQUIRE_LT(log.history_held().value(), half);
          ballast rest{with, 2 * unit};
          while (!log.needs().histories)
              on.set(1, 1, 40);
          BOOST_REQUIRE_GT(
            on.group(0)->histories().value(), on.group(1)->histories().value());
          // At rest, where no write tells the reclaimer anything.
          pass(with, 100ms);
          const auto then = with.deadlines.now();
          on.reclaim();
          while (on.reclaimer->statistics().carried == 0)
              BOOST_REQUIRE(with.drive.step().get());
          BOOST_CHECK_LT(
            with.deadlines.now().checked_elapsed_since(then)->nanoseconds(),
            10'000'000U);
          BOOST_CHECK_EQUAL(on.snapshots->statistics().refused, 1U);
          BOOST_CHECK_LE(log.history_held().value(), half);
          BOOST_CHECK(!on.group(1)->snapshot());
          rest.drop();
          starts_again(on);
          must(on.close());
      },
      std::move(options));
}

// The group that holds the most of the histories can only be snapshotted, and
// the device has no room for that: a file that others hold comes back all the
// same.
SEASTAR_TEST_CASE(a_refused_snapshot_hides_no_file) {
    fixture::environment_options options{.long_run = true};
    options.capacity = byte_count{34_MiB};
    return simulate(
      [](const simulated& with) {
          auto config = short_files();
          config.file_bytes = byte_count{8_MiB};
          config.pending_proposals = 64;
          config.history_bytes = journal::least_history(config);
          journal_stage on{with, config, {.groups = 2, .reclaims = false}};
          const auto& log = *on.shard->log;
          // One entry is all that lies in the oldest file.
          on.set(1, 1);
          while (log.files_in_use() == 1)
              on.set(0, 1, 60'000);
          BOOST_REQUIRE(
            on.shard->done(on.snapshots->write(on.group(0)))
            == snapshot_end::marked);
          ballast rest{with, 0};
          while (!log.needs().histories)
              on.set(0, 1, 80);
          keep_busy(on, 0, 16, 80);
          BOOST_REQUIRE(log.needs().oldest_file);
          on.reclaim();
          pass(with, 3s);
          BOOST_CHECK_GT(on.snapshots->statistics().refused, 1U);
          BOOST_CHECK_GT(on.reclaimer->statistics().carried, 0U);
          BOOST_CHECK(!on.group(1)->snapshot());
          BOOST_CHECK_EQUAL(log.files_in_use(), 1U);
          rest.drop();
          starts_again(on);
          must(on.close());
      },
      std::move(options));
}

// A change that waits for a write to go with has none while everything else
// waits for room: the group that it is on is snapshotted, whose marker is one.
SEASTAR_TEST_CASE(a_change_with_no_hurry_holds_nothing_up) {
    return simulate([](const simulated& with) {
        journal_stage on{with, short_files(), {.groups = 2, .reclaims = false}};
        const auto& log = *on.shard->log;
        on.set(1, 1);
        while (!log.needs().oldest_file)
            on.set(0, 1, 60'000);
        BOOST_REQUIRE(
          on.shard->done(on.snapshots->write(on.group(0)))
          == snapshot_end::marked);
        pass(with, 100ms);
        BOOST_REQUIRE(log.needs().oldest_file);
        const auto group = on.group(1);
        proposal waits{journal_durability::with_next_write};
        // No command, so that the group's machine is not asked for it.
        waits.batch.append(
          group,
          std::nullopt,
          {configured(on.now->term().value(), voters({7}))});
        waits.write(*on.shard);
        settle();
        BOOST_REQUIRE(!group->at_rest());
        on.reclaim();
        pass(with, 100ms);
        BOOST_CHECK(!log.needs().any());
        BOOST_CHECK(group->snapshot().has_value());
        BOOST_CHECK(group->at_rest());
        BOOST_CHECK(waits.is_reported());
        starts_again(on);
        must(on.close());
    });
}

// What nobody expects ends it, and is told: a journal that nothing is given
// back to only looks well until its files are used up.
SEASTAR_TEST_CASE(what_ends_the_reclaimer_is_told) {
    return simulate([](const simulated& with) {
        journal_stage on{with, short_files(), {.groups = 1, .reclaims = false}};
        std::uint64_t asked = 0, told = 0;
        journal_reclaimer other{
          *on.shard->log,
          {.budget = on.shard->budget.get(),
           .snapshot = [&](group_log_ptr) -> seastar::future<snapshot_end> {
               ++asked;
               throw std::runtime_error{"nobody's"};
           },
           .failed =
             [&](const runtime::first_failure& why) noexcept {
                 told += why.failed() ? 1 : 0;
             }}};
        other.start();
        for (unsigned i = 0; i != 30 && told == 0; ++i)
            on.set(0, i, 60'000);
        settle();
        BOOST_CHECK_EQUAL(asked, 1U);
        BOOST_CHECK_EQUAL(told, 1U);
        on.shard->done(other.stop());
        BOOST_CHECK(!on.shard->log->failure().failed());
        must(on.close());
    });
}

// Every group carried or snapshotted once, with as much as is carried at most,
// is less than one file: so the last free one always holds it.
SEASTAR_THREAD_TEST_CASE(a_whole_reclaim_fits_one_file) {
    struct set final {
        std::uint32_t groups;
        std::uint64_t alignment;
        // Whether each holds more than is carried, so that each is snapshotted.
        bool heavy;
    };
    for (const auto& [groups, alignment, heavy] :
         {set{1, 4_KiB, false},
          set{64, 4_KiB, false},
          set{257, 4_KiB, false},
          set{64, 4_KiB, true},
          set{64, 64_KiB, false},
          set{64, 64_KiB, true}})
        simulate(
          [groups, alignment, heavy](const simulated& with) {
              // And one that fills the file, with a snapshot of its own.
              auto config = small_journal();
              config.alignment = storage::storage_alignment::make(
                                   byte_count{alignment})
                                   .value();
              config.ring_size = 512;
              config.groups = groups + 1;
              config.cohort_bytes = byte_count{256_KiB};
              config.file_bytes = byte_count{
                (journal::least_file_bytes(config).value() + alignment - 1)
                / alignment * alignment};
              journal_stage on{
                with, config, {.groups = groups + 1, .reclaims = false}};
              const auto& log = *on.shard->log;
              const auto most = log.carried_most();
              BOOST_REQUIRE_GT(most, 2'000U);
              constexpr std::uint64_t bytes = 1000;
              const auto count = most / journal_entry_bytes(bytes)
                                 + (heavy ? 1 : 0);
              // All at once, so that they are in the first file.
              answers told;
              for (std::uint64_t i = 0; i != count; ++i)
                  for (std::uint32_t group = 0; group != groups; ++group) {
                      told.push_back(on.propose(group, i, bytes));
                      if (told.size() == 200)
                          all_applied(on, std::exchange(told, {}));
                  }
              all_applied(on, std::move(told));
              for (std::uint32_t group = 0; group != groups; ++group) {
                  BOOST_REQUIRE(
                    (on.group(group)->retained(1_MiB) > most) == heavy);
                  BOOST_REQUIRE(
                    on.shard->log->holds_oldest(*on.group(group))
                    || log.files_in_use() == 1);
              }
              const auto files = log.files_in_use();
              while (log.files_in_use() == files)
                  keep_busy(on, groups, 1);
              const auto before = log.statistics();
              on.reclaim();
              while (log.statistics().zeroed == before.zeroed)
                  BOOST_REQUIRE(with.drive.step().get());
              const auto written = log.statistics().written_bytes
                                   - before.written_bytes;
              BOOST_CHECK_EQUAL(
                on.reclaimer->statistics().carried, heavy ? 0U : groups);
              BOOST_CHECK_EQUAL(
                on.snapshots->statistics().marked, heavy ? groups + 1U : 1U);
              BOOST_CHECK_LT(
                written + journal_first_write_max(config.alignment, groups + 1),
                config.file_bytes.value());
              BOOST_TEST_MESSAGE(
                groups << " groups, " << (heavy ? "heavy" : "light") << ", "
                       << alignment << ": " << written << " bytes of "
                       << config.file_bytes.value());
              must(on.close());
          },
          {.long_run = true})
          .get();
}

// A device with no room for the snapshot that would give a file back: the
// commands that free space go on where the others wait, and once they have
// freed some the snapshot is written, its marker finds room, and the others go
// on. Nothing is restarted.
SEASTAR_THREAD_TEST_CASE(the_bound_moves) {
    for (const bool fill : {false, true}) {
        fixture::environment_options options{.long_run = true};
        options.capacity = byte_count{6_MiB};
        simulate(
          [fill](const simulated& with) {
              journal_stage on{with, short_files(), {.groups = 2}};
              const auto& log = *on.shard->log;
              ballast rest{with, 2 * unit};
              // The groups of commands that free space, and of the others.
              on.set(1, 1);
              answers others;
              while (!on.shard->told_waiting) {
                  others.push_back(on.propose(0, others.size() % 32, 60'000));
                  while (!others.back().available() && !on.shard->told_waiting)
                      BOOST_REQUIRE(with.drive.step().get());
              }
              BOOST_CHECK_LE(log.files_free(), 2U);
              pass(with, 3s);
              BOOST_CHECK(on.shard->told_waiting);
              BOOST_CHECK(!others.back().available());
              const auto refused = on.snapshots->statistics().refused;
              // Asked again each second, and nothing of it is left.
              BOOST_CHECK_GE(refused, 2U);
              BOOST_CHECK_LE(refused, 6U);
              BOOST_CHECK(on.others().empty());
              BOOST_CHECK_EQUAL(on.snapshot_failures, 0U);
              // Commands that free space, enough to fill their file.
              for (unsigned i = 0; i != (fill ? 15U : 3U); ++i)
                  BOOST_REQUIRE(on.shard->done(on.propose(
                    1, i, fill ? 60'000 : 40, journal_lane::freeing)));
              BOOST_CHECK(!others.back().available());
              rest.drop();
              const auto told = on.shard->done(std::move(others.back()));
              BOOST_CHECK(told.has_value());
              others.pop_back();
              all_applied(on, std::move(others));
              BOOST_CHECK(!on.shard->told_waiting);
              BOOST_CHECK_GT(on.snapshots->statistics().marked, 0U);
              keep_busy(on, 0, 40);
              starts_again(on);
              must(on.close());
          },
          std::move(options))
          .get();
    }
}

// A record that no longer reads back is still in its group's state: the group
// is snapshotted, and nothing of it is lost.
SEASTAR_TEST_CASE(a_record_that_does_not_read_is_snapshotted) {
    return simulate([](const simulated& with) {
        journal_stage on{with, short_files(), {.groups = 2}};
        on.set(1, 1);
        on.set(1, 2);
        const auto at = on.group(1)->first_record()->value.position.value();
        with.lay_readable(on.shard->path(0), at, std::string(512, '\x7f'));
        must(
          fake_file_test_access::flush(
            with.files,
            must(
              fake_file_test_access::resolve(
                with.files, on.shard->path(0).value()))));
        while (on.reclaimer->statistics().unread == 0)
            keep_busy(on, 0, 4);
        on.rest();
        BOOST_REQUIRE_EQUAL(
          on.unread.size(), on.reclaimer->statistics().unread);
        BOOST_CHECK(on.unread.front() == vnode(1));
        BOOST_CHECK(on.group(1)->snapshot());
        BOOST_CHECK(!on.shard->log->failure().failed());
        keep_busy(on, 0, 24);
        starts_again(on);
        must(on.close());
    });
}
