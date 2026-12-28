#include "src/base/error.h"
#include "src/base/units.h"
#include "src/bytes/allocation_profile.h"
#include "src/codec/cooperative.h"
#include "src/codec/limits.h"
#include "src/raft/group_log.h"
#include "src/raft/group_snapshots.h"
#include "src/raft/journal.h"
#include "src/raft/journal_files.h"
#include "src/raft/journal_recovery.h"
#include "src/raft/snapshot_format.h"
#include "src/raft/snapshot_source.h"
#include "src/raft/tests/journal_harness.h"
#include "src/raft/tests/journal_machine.h"
#include "src/runtime/file_position.h"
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
#include <array>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <map>
#include <new>
#include <optional>
#include <set>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

// The snapshots of a shard's groups: what is written of them, when it counts,
// what is left of the ones before, and what a start makes of their files.
namespace {
using namespace kwaque;
using namespace kwaque::raft;
using namespace kwaque::raft::testing;
using namespace kwaque::raft::testing::journal_simulation;
using tables = std::map<group_id, table>;

// Nothing is given back but where a case says so.
journal_stage::options by_hand(std::size_t objects_a_page = 4088) {
    return {.groups = 2, .reclaims = false, .objects_a_page = objects_a_page};
}
snapshot_end snapshot(journal_stage& on, std::uint32_t group = 0) {
    return on.shard->done(on.snapshots->write(on.group(group)));
}
void set_keys(journal_stage& on, std::uint64_t from, std::uint64_t count) {
    // Many at once, or a case of many files takes as many commits.
    answers told;
    for (std::uint64_t key = from; key != from + count; ++key) {
        told.push_back(on.propose(0, key));
        if (told.size() == 200 || key + 1 == from + count)
            all_applied(on, std::exchange(told, {}));
    }
}
runtime::file_path beside(const journal_stage& on, const std::string& name) {
    return runtime::file_path::make(
             on.shard->directory_path().value() + "/" + name)
      .value();
}
void make(journal_stage& on, const std::string& name) {
    auto file = must(on.shard->done(on.with.files.open(
      beside(on, name),
      {.access = runtime::file_access::read_write,
       .create = true,
       .exclusive = true})));
    must(on.shard->done(
      file.write(runtime::file_position{}, bytes_of(std::string(4096, 'j')))));
    must(on.shard->done(file.close()));
    must(
      on.shard->done(on.with.files.sync_directory(on.shard->directory_path())));
}
// A start's read that gives the snapshots back, with nothing changed.
journal_report told_by(journal_stage& on) {
    table_machine machine;
    auto replay = journal_stage::driver::replaying(machine, on.shard->opener());
    return judged(on.with, *on.shard, &replay);
}
} // namespace

SEASTAR_TEST_CASE(a_snapshot_holds_what_its_log_gives_up) {
    return simulate([](const simulated& with) {
        journal_stage on{with, short_files(), by_hand()};
        set_keys(on, 0, 30);
        on.set(1, 7);
        const auto last = on.group(0)->last_index();
        BOOST_CHECK(snapshot(on) == snapshot_end::marked);
        BOOST_CHECK_EQUAL(on.group(0)->first_index().value(), last.value() + 1);
        BOOST_CHECK(on.group(0)->last_index() == last);
        BOOST_CHECK_EQUAL(on.others().size(), 1U);
        BOOST_CHECK(on.others() == on.named());
        BOOST_CHECK_EQUAL(on.state.walks, 0U);
        // A command after it, and a start that has both.
        on.set(0, 1000);
        const auto before = on.state.tables;
        on.restart();
        BOOST_CHECK(on.state.tables == before);
        BOOST_CHECK_EQUAL(on.state.restored, 1U);
        BOOST_CHECK_EQUAL(on.state.applied, 3U);
        // None twice at one index, and none of what was not applied.
        BOOST_CHECK(snapshot(on) == snapshot_end::marked);
        const auto files = on.others();
        BOOST_CHECK(snapshot(on) == snapshot_end::unneeded);
        BOOST_CHECK(on.others() == files);
        BOOST_CHECK_EQUAL(files.size(), 1U);
        must(on.close());
    });
}

// It is taken where a record ends: asked for inside one, once the rest of its
// commands are applied.
SEASTAR_TEST_CASE(a_snapshot_is_taken_where_a_record_ends) {
    return simulate([](const simulated& with) {
        journal_stage on{with, short_files(), by_hand()};
        answers told;
        // The first is written alone, and those that come meanwhile are one
        // record.
        for (std::uint64_t key = 0; key != 40; ++key)
            told.push_back(on.propose(0, key));
        settle();
        auto written = on.snapshots->write(on.group(0));
        std::uint64_t applied_there = 0;
        while (!written.available()) {
            BOOST_REQUIRE(with.drive.step().get());
            if (on.state.walks != 0 && applied_there == 0)
                applied_there = on.group(0)->applied().value();
        }
        BOOST_CHECK(written.get() == snapshot_end::marked);
        // What the group began with, and one alone; or the whole second record.
        BOOST_CHECK(applied_there == 3 || applied_there == 42);
        all_applied(on, std::move(told));
        // While commands go on, those that come are in no snapshot.
        const auto before = on.state.tables;
        on.restart();
        BOOST_CHECK(on.state.tables == before);
        must(on.close());
    });
}

// A point above the last one is waited for until a command makes it, an abort
// ends the wait, or the driver closes.
SEASTAR_TEST_CASE(a_point_is_waited_for) {
    return simulate([](const simulated& with) {
        journal_stage on{with, short_files(), by_hand()};
        on.set(0, 1);
        const auto group = on.group(0);
        seastar::abort_source never, leaves;
        {
            auto now = on.shard->done(on.now->take(group, log_index{1}, never));
            BOOST_REQUIRE(now);
            BOOST_CHECK(now->at.last_index == group->last_index());
            BOOST_CHECK(now->at.chain == group->last_chain());
            BOOST_CHECK(now->configuration == voters({7}));
        }
        auto later = on.now->take(group, group->last_index(), never);
        settle();
        BOOST_CHECK(!later.available());
        // Another group's command does not make it.
        on.set(1, 1);
        BOOST_CHECK(!later.available());
        on.set(0, 2);
        settle();
        BOOST_REQUIRE(later.available());
        {
            const auto taken = later.get();
            BOOST_CHECK(taken.value().at.last_index == group->last_index());
        }
        auto left = on.now->take(group, group->last_index(), leaves);
        leaves.request_abort();
        settle();
        BOOST_CHECK(left.get().error().code() == errc::aborted);
        // Of one write that ends with another group's commands, the state is
        // walked over once.
        auto once = on.now->take(group, group->last_index(), never);
        const auto walked = on.state.walked;
        answers told;
        told.push_back(on.propose(0, 3));
        for (std::uint64_t key = 0; key != 6; ++key)
            told.push_back(on.propose(1, key));
        all_applied(on, std::move(told));
        {
            const auto taken = once.get();
            BOOST_CHECK(taken.has_value());
        }
        BOOST_CHECK_EQUAL(on.state.walked, walked + 1);
        auto closed = on.now->take(group, group->last_index(), never);
        must(on.close());
        BOOST_CHECK(closed.get().error().code() == errc::closed);
        BOOST_CHECK_EQUAL(on.state.walks, 0U);
    });
}

// The power goes at each event of the device from the first temporary of a
// group's second snapshot to the last file of the first one gone: a start has
// one of them whole, the same state, and no other file.
SEASTAR_THREAD_TEST_CASE(snapshot_cut_everywhere) {
    // With a file of each, and with three of the second.
    struct shape final {
        std::uint64_t keys;
        std::size_t objects_a_page;
        std::uint64_t stride;
    };
    for (const auto [keys, objects, stride] :
         {shape{30, 8, 1}, shape{600, 1, 61}})
        for (const std::uint8_t kept : {std::uint8_t{0}, std::uint8_t{50}}) {
            std::uint64_t events = stride, cuts = 0;
            std::set<std::uint64_t> served;
            for (std::uint64_t at = 1; at < events + stride; at += stride) {
                fixture::environment_options options{.long_run = true};
                options.crash = simulation::fake_crash_policy{
                  .data_percent = kept};
                simulate(
                  [&](const simulated& with) {
                      journal_stage on{with, short_files(), by_hand(objects)};
                      on.set(0, 5000);
                      BOOST_REQUIRE(snapshot(on) == snapshot_end::marked);
                      const auto first = on.group(0)->snapshot()->snapshot;
                      set_keys(on, 0, keys);
                      const auto before = on.state.tables;
                      with.drive.supply->events = at;
                      auto written = on.snapshots->write(on.group(0));
                      std::uint64_t passed = 0;
                      while (!written.available()) {
                          if (!with.drive.step().get()) break;
                          ++passed;
                      }
                      if (written.available()) {
                          const auto ended = written.get();
                          if (!with.drive.supply->down) {
                              BOOST_CHECK(ended == snapshot_end::marked);
                              events = passed;
                          }
                      } else {
                          BOOST_FAIL("a snapshot that never ends");
                      }
                      if (!with.drive.supply->down) {
                          with.drive.supply->events.reset();
                          on.lose_power();
                      } else {
                          ++cuts;
                          events = std::max(events, at + stride);
                          on.crashed();
                      }
                      must(on.start());
                      BOOST_CHECK_MESSAGE(
                        on.state.tables == before, "cut at " << at);
                      BOOST_CHECK_MESSAGE(
                        on.others() == on.named(), "cut at " << at);
                      const auto held = on.group(0)->snapshot()->snapshot;
                      served.insert(held.last_index.value());
                      if (held.last_index != first.last_index)
                          BOOST_CHECK_EQUAL(
                            held.file_count, objects == 1 ? 3U : 1U);
                      // And the next one is written over whatever was left.
                      on.set(0, 9000);
                      BOOST_CHECK(snapshot(on) == snapshot_end::marked);
                      must(on.close());
                  },
                  std::move(options))
                  .get();
            }
            BOOST_CHECK_GT(cuts, 10U);
            BOOST_CHECK_EQUAL(served.size(), 2U);
            BOOST_TEST_MESSAGE(cuts << " cuts, by events " << stride);
        }
}

// Refused for space at its third file, it leaves nothing, and is written at the
// same index once there is room.
SEASTAR_TEST_CASE(a_snapshot_refused_for_space_is_written_later) {
    fixture::environment_options options{.long_run = true};
    options.capacity = byte_count{8_MiB};
    return simulate(
      [](const simulated& with) {
          journal_stage on{with, short_files(), by_hand(1)};
          set_keys(on, 0, 600);
          const auto before = on.state.tables;
          // Room for two files of the three.
          ballast other{with, 2_MiB + 32 * unit};
          const auto last = on.group(0)->last_index();
          for (unsigned again = 0; again != 3; ++again) {
              BOOST_CHECK(snapshot(on) == snapshot_end::refused);
              BOOST_CHECK(on.others().empty());
              BOOST_CHECK(!on.group(0)->snapshot());
              BOOST_CHECK_EQUAL(on.state.walks, 0U);
          }
          BOOST_CHECK_EQUAL(on.snapshots->statistics().refused, 3U);
          BOOST_CHECK_EQUAL(on.snapshot_failures, 0U);
          BOOST_CHECK(!on.shard->latch->failure());
          other.drop();
          BOOST_CHECK(snapshot(on) == snapshot_end::marked);
          BOOST_CHECK(on.group(0)->snapshot()->snapshot.last_index == last);
          BOOST_CHECK_EQUAL(on.others().size(), 3U);
          on.restart();
          BOOST_CHECK(on.state.tables == before);
          must(on.close());
      },
      std::move(options));
}

// What a device gives back is what the next start will have. If that is not
// what was written, the marker is never written, and the log and the older
// snapshot still are.
SEASTAR_THREAD_TEST_CASE(a_file_that_reads_back_different_ends_it) {
    // Of the file of eight objects a page: its first page, a later one, the
    // root, and the zeros behind an object.
    for (const std::uint64_t at :
         {std::uint64_t{200}, unit + 300, 4 * unit + 40, unit + 4000})
        simulate([at](const simulated& with) {
            journal_stage on{with, short_files(), by_hand(8)};
            on.set(0, 5000);
            BOOST_REQUIRE(snapshot(on) == snapshot_end::marked);
            set_keys(on, 0, 24);
            const auto before = on.state.tables;
            const auto older = on.named();
            auto written = on.snapshots->write(on.group(0));
            const auto name = snapshot_file_name(
              {on.group(0)->replica(), on.group(0)->last_index(), 0});
            // Until its name is there: it is read only after that.
            while (!on.others().contains(name.value()))
                BOOST_REQUIRE(with.drive.step().get());
            flip(with, beside(on, name.value()), at);
            const auto ended = on.shard->done(std::move(written));
            BOOST_CHECK(ended == snapshot_end::stopped);
            BOOST_CHECK_EQUAL(on.snapshot_failures, 1U);
            BOOST_CHECK(on.named() == older);
            // Nothing more is written once that was told.
            BOOST_CHECK(snapshot(on) == snapshot_end::stopped);
            on.lose_power();
            must(on.start());
            BOOST_CHECK(on.state.tables == before);
            BOOST_CHECK(on.others() == older);
            must(on.close());
        }).get();
}

// One that is being read stays whole, whatever comes after it.
SEASTAR_TEST_CASE(a_held_snapshot_outlives_two_newer_ones) {
    return simulate([](const simulated& with) {
        journal_stage on{with, short_files(), by_hand(8)};
        BOOST_CHECK(!on.snapshots->newest(*on.group(0)));
        set_keys(on, 0, 20);
        BOOST_REQUIRE(snapshot(on) == snapshot_end::marked);
        const auto then = on.state.tables[vnode(0)];
        const auto name = *on.named().begin();
        {
            const auto held = on.snapshots->newest(*on.group(0));
            BOOST_REQUIRE(held);
            const auto also = on.snapshots->newest(*on.group(0));
            for (std::uint64_t round = 0; round != 2; ++round) {
                set_keys(on, 100 * round, 20);
                BOOST_REQUIRE(snapshot(on) == snapshot_end::marked);
            }
            on.rest();
            // The middle one is gone.
            BOOST_CHECK_EQUAL(on.others().size(), 2U);
            BOOST_CHECK(on.others().contains(name));
            seastar::abort_source never;
            codec::cooperative_work work{codec::limits::defaults(), never};
            auto pages = held->pages(*on.shard->budget, work);
            must(on.shard->done(pages->open(held->chain())));
            table_machine other;
            must(on.shard->done(other.restore(vnode(0), *pages)));
            BOOST_CHECK(other.tables[vnode(0)] == then);
            on.shard->done(pages->close());
        }
        on.rest();
        BOOST_CHECK(on.others() == on.named());
        BOOST_CHECK_EQUAL(on.snapshots->statistics().left, 0U);
        must(on.close());
    });
}

// Stopped at any event, it leaves nothing that a marker does not name.
SEASTAR_THREAD_TEST_CASE(a_snapshot_stops_between_two_pages) {
    std::uint64_t stopped = 0;
    for (std::uint64_t at = 0, more = 1; more != 0; ++at)
        simulate([&](const simulated& with) {
            journal_stage on{with, short_files(), by_hand(4)};
            set_keys(on, 0, 24);
            const auto before = on.state.tables;
            auto written = on.snapshots->write(on.group(0));
            for (std::uint64_t i = 0; i != at && !written.available(); ++i)
                with.drive.step().get();
            if (written.available()) more = 0;
            auto closing = on.close();
            must(std::move(closing));
            const auto ended = written.get();
            if (ended == snapshot_end::stopped) ++stopped;
            BOOST_CHECK(
              ended == snapshot_end::stopped || ended == snapshot_end::marked);
            BOOST_CHECK_EQUAL(on.snapshot_failures, 0U);
            BOOST_CHECK(!on.shard->latch->failure());
            on.shard->log.reset();
            BOOST_CHECK_EQUAL(
              on.others().size(), ended == snapshot_end::marked ? 1U : 0U);
            must(on.start());
            BOOST_CHECK(on.state.tables == before);
            must(on.close());
        }).get();
    BOOST_CHECK_GT(stopped, 5U);
}

// Of a large one, the stop waits for the page that is being written and no
// more.
SEASTAR_TEST_CASE(a_stop_waits_for_one_page) {
    return simulate([](const simulated& with) {
        journal_stage on{with, short_files(), by_hand()};
        on.set(0, 1);
        for (std::uint64_t key = 0; key != 65'536; ++key)
            on.state.tables[vnode(0)].values.insert_or_assign(key, key);
        auto written = on.snapshots->write(on.group(0));
        while (on.state.filled != 5)
            BOOST_REQUIRE(with.drive.step().get());
        must(on.close());
        BOOST_CHECK(written.get() == snapshot_end::stopped);
        BOOST_CHECK_LE(on.state.filled, 6U);
    });
}

// The device's failure while it is written is told as the journal's.
SEASTAR_THREAD_TEST_CASE(a_device_that_fails_under_a_snapshot_is_told) {
    simulate([](const simulated& with) {
        journal_stage on{with, short_files(), by_hand(4)};
        set_keys(on, 0, 24);
        const auto before = on.state.tables;
        // Another owner of the device's met it.
        auto written = on.snapshots->write(on.group(0));
        for (unsigned i = 0; i != 4; ++i)
            with.drive.step().get();
        with.drive.supply->down = true;
        must(with.drive.drive.lifecycle(with.files.crash()).get());
        const auto ended = on.shard->done(std::move(written));
        BOOST_CHECK(ended == snapshot_end::stopped);
        BOOST_CHECK_EQUAL(on.snapshot_failures, 1U);
        on.crashed();
        must(on.start());
        BOOST_CHECK(on.state.tables == before);
        BOOST_CHECK(on.others().empty());
        must(on.close());
    }).get();
}

// Whatever fails of its making but for want of room ends the journal, told
// once: nothing asks again for what the device may have forgotten. A start has
// the snapshot that was there before, or the new one whole.
SEASTAR_THREAD_TEST_CASE(a_snapshot_that_fails_anywhere_is_told) {
    using point = runtime::builtin_fault_point;
    struct place final {
        point at;
        std::uint64_t object, nth;
    };
    std::vector<place> places;
    const auto run = [&places](const simulated& with, const place* fails) {
        journal_stage on{with, short_files(), by_hand(8)};
        set_keys(on, 0, 24);
        BOOST_REQUIRE(snapshot(on) == snapshot_end::marked);
        const auto older = on.others();
        set_keys(on, 0, 24);
        const auto before = on.state.tables;
        const auto directory = on.shard->directory_path();
        constexpr std::array points{
          point::file_write,
          point::file_read,
          point::file_flush,
          point::file_rename,
          point::file_size,
          point::file_close,
          point::file_remove,
          point::directory_sync};
        const std::array known{directory, beside(on, *older.begin())};
        std::map<std::pair<point, std::uint64_t>, std::uint64_t> counts;
        for (const auto at : points)
            for (const auto& of : known)
                counts[{at, with.object_of(of).value()}] = with.occurrences(
                  at, of);
        const auto gone = with.object_of(known[1]);
        const auto ended = snapshot(on);
        if (!fails) {
            BOOST_REQUIRE(ended == snapshot_end::marked);
            std::vector<simulation::fake_object_id> objects{
              with.object_of(directory), gone};
            for (const auto& name : on.others())
                objects.push_back(with.object_of(beside(on, name)));
            for (const auto at : points)
                for (const auto object : objects)
                    for (auto nth = counts[{at, object.value()}];
                         nth
                         != fake_file_test_access::occurrences(
                           with.files, at, object);
                         ++nth)
                        places.push_back({at, object.value(), nth + 1});
        } else {
            BOOST_CHECK(ended == snapshot_end::stopped);
            BOOST_CHECK_EQUAL(on.snapshot_failures, 1U);
            BOOST_CHECK(snapshot(on) == snapshot_end::stopped);
            BOOST_CHECK_EQUAL(on.snapshot_failures, 1U);
        }
        on.lose_power();
        must(on.start());
        BOOST_CHECK(on.state.tables == before);
        BOOST_CHECK(on.others() == on.named());
        must(on.close());
    };
    simulate([&](const simulated& with) { run(with, nullptr); }).get();
    std::set<point> met;
    for (const auto& one : places) {
        met.insert(one.at);
        BOOST_TEST_CONTEXT(
          "point " << static_cast<int>(one.at) << " of object " << one.object
                   << ", " << one.nth) {
            simulate(
              [&](const simulated& with) { run(with, &one); },
              {.faults = {fixture::fault_at(
                 1,
                 one.at,
                 runtime::fault_object_key::from_u64(one.object),
                 one.nth,
                 runtime::fault_action::file_failure_before_effect)},
               .long_run = true})
              .get();
        }
    }
    BOOST_TEST_MESSAGE(places.size() << " places at " << met.size());
    BOOST_CHECK_GE(met.size(), 6U);
}

// One group at one index has one snapshot, byte for byte: its neighbours, the
// files of its journal and the time that went by say nothing in it.
SEASTAR_TEST_CASE(a_snapshot_is_the_same_wherever_it_is_made) {
    std::vector<std::string> made;
    for (const bool alone : {true, false})
        co_await simulate([&made, alone](const simulated& with) {
            journal_stage on{
              with,
              short_files(alone ? 4 : 6),
              {.groups = alone ? 1U : 4U,
               .reclaims = false,
               .objects_a_page = 8}};
            for (std::uint64_t key = 0; key != 40; ++key) {
                BOOST_REQUIRE(on.shard->done(on.now->propose(
                  {on.group(0),
                   bytes_of(table_machine::setting(key % 30, key, 200))},
                  journal_lane::ordinary)));
                if (alone) continue;
                on.set(1 + key % 3, key, 9'000);
                if (key % 10 == 0) pass(with, std::chrono::seconds{2});
            }
            BOOST_REQUIRE(snapshot(on) == snapshot_end::marked);
            std::string whole;
            for (const auto& name : on.others())
                whole += with.visible(beside(on, name));
            made.push_back(std::move(whole));
            must(on.close());
        });
    BOOST_REQUIRE(!made[0].empty());
    BOOST_CHECK(made[0] == made[1]);
}

// Memory refused at any allocation ends the attempt and nothing else.
SEASTAR_THREAD_TEST_CASE(a_snapshot_refused_memory_leaves_nothing) {
    if (!runtime::testing::allocation_failures_available) return;
    std::uint64_t refused = 0, points = 0, stayed = 0;
    constexpr auto none = runtime::testing::allocation_window::never;
    const auto run = [&](std::uint64_t at) {
        simulate([&](const simulated& with) {
            journal_stage on{with, short_files(), by_hand(8)};
            set_keys(on, 0, 16);
            BOOST_REQUIRE(snapshot(on) == snapshot_end::marked);
            const auto older = on.named();
            set_keys(on, 16, 8);
            const auto before = on.state.tables;
            for (const auto group :
                 {seastar::current_scheduling_group(),
                  on.shard->budget->scheduling_group()})
                runtime::testing::grow_task_queue(group).get();
            runtime::testing::allocation_window window{at};
            window.open();
            auto ended = std::optional<snapshot_end>{};
            try {
                ended = snapshot(on);
            } catch (const std::bad_alloc&) {
                // The call itself.
            }
            window.close();
            if (at == none) points = window.points();
            const auto left = on.snapshots->statistics().left;
            if (!ended || *ended == snapshot_end::refused) {
                ++refused;
                BOOST_CHECK(on.named() == older);
                BOOST_CHECK_EQUAL(on.others().size(), older.size() + left);
                // A file that stayed may have the name that this one wants, and
                // goes with the attempt that meets it.
                if (snapshot(on) != snapshot_end::marked)
                    BOOST_CHECK(snapshot(on) == snapshot_end::marked);
            } else if (*ended == snapshot_end::stopped) {
                // What the journal itself was refused ends it.
                BOOST_CHECK(on.shard->log->failure().failed());
                on.lose_power();
                must(on.start());
            }
            BOOST_CHECK_EQUAL(on.snapshot_failures, 0U);
            BOOST_CHECK(std::ranges::includes(on.others(), on.named()));
            if (ended && *ended != snapshot_end::stopped)
                BOOST_CHECK_EQUAL(
                  on.others().size(),
                  on.named().size() + on.snapshots->statistics().left);
            stayed += on.others() == on.named() ? 0 : 1;
            on.restart();
            BOOST_CHECK(on.others() == on.named());
            BOOST_CHECK(on.state.tables == before);
            must(on.close());
        }).get();
    };
    // The first run counts them, and refuses none.
    run(none);
    for (const auto at : runtime::testing::sampled_allocation_points(
           points,
           std::getenv("KWAQUE_FULL_SWEEPS") != nullptr ? 0 : 150,
           runtime::testing::sweep_offset())) {
        BOOST_TEST_CONTEXT("point " << at)
        run(at);
    }
    BOOST_CHECK_GT(refused, 20U);
    // One that the unlink of the older files was refused.
    BOOST_CHECK_GT(stayed, 0U);
}

// A file that an attempt before it could not unlink stands in the way of its
// name: it goes, and the next attempt has it.
SEASTAR_TEST_CASE(a_file_left_behind_is_no_failure) {
    return simulate([](const simulated& with) {
        journal_stage on{with, short_files(), by_hand(8)};
        set_keys(on, 0, 16);
        make(
          on,
          snapshot_file_name(
            {on.group(0)->replica(), on.group(0)->last_index(), 0})
            .value());
        BOOST_CHECK(snapshot(on) == snapshot_end::refused);
        BOOST_CHECK(on.others().empty());
        BOOST_CHECK_EQUAL(on.snapshot_failures, 0U);
        BOOST_CHECK(snapshot(on) == snapshot_end::marked);
        must(on.close());
    });
}

// One that the device has no room for is refused before anything is written: it
// would take the last of the room from everybody else, each time.
SEASTAR_TEST_CASE(a_snapshot_that_does_not_fit_is_not_begun) {
    fixture::environment_options options{.long_run = true};
    options.capacity = byte_count{5_MiB};
    return simulate(
      [](const simulated& with) {
          journal_stage on{with, short_files(), by_hand()};
          on.set(0, 1);
          for (std::uint64_t key = 0; key != 65'536; ++key)
              on.state.tables[vnode(0)].values.insert_or_assign(key, key);
          const auto files = with.submitted(fake_submission_kind::write);
          BOOST_CHECK(snapshot(on) == snapshot_end::refused);
          BOOST_CHECK_EQUAL(with.submitted(fake_submission_kind::write), files);
          BOOST_CHECK_EQUAL(on.state.filled, 0U);
          BOOST_CHECK_EQUAL(on.snapshots->statistics().refused, 1U);
          BOOST_CHECK_EQUAL(on.snapshot_failures, 0U);
          on.state.tables[vnode(0)].values.clear();
          must(on.close());
      },
      std::move(options));
}

// A group that left and came again as another replica: the files of the two
// have names of their own, though both were taken at one index, and letting go
// of the last reader of the one that left unlinks nothing of the other's.
SEASTAR_TEST_CASE(another_replica_has_files_of_its_own) {
    return simulate([](const simulated& with) {
        journal_stage on{with, short_files(), by_hand()};
        on.set(0, 1);
        BOOST_REQUIRE(snapshot(on) == snapshot_end::marked);
        const auto first = on.named();
        const auto at = on.group(0)->last_index();
        auto held = on.snapshots->newest(*on.group(0));
        BOOST_REQUIRE(held);
        on.set(0, 2);
        BOOST_REQUIRE(snapshot(on) == snapshot_end::marked);
        {
            staged_batch leaves;
            leaves.batch.clean(on.group(0));
            must(on.shard->write(leaves));
        }
        on.state.tables.erase(vnode(0));
        const auto again = on.begin(vnode(0), voter(8).replica);
        on.set(0, 3);
        BOOST_REQUIRE(again->last_index() == at);
        BOOST_REQUIRE(snapshot(on) == snapshot_end::marked);
        const auto second = on.named();
        BOOST_CHECK(first != second);
        BOOST_CHECK(
          std::ranges::includes(on.others(), first)
          && std::ranges::includes(on.others(), second));
        {
            auto newest = on.snapshots->newest(*again);
            BOOST_REQUIRE(newest);
            BOOST_CHECK(newest->reference() == again->snapshot()->snapshot);
            BOOST_CHECK(newest->reference() != held->reference());
        }
        held.reset();
        on.rest();
        BOOST_CHECK(!std::ranges::includes(on.others(), first));
        BOOST_CHECK(std::ranges::includes(on.others(), second));
        // What the replica that left has there still is a start's to remove.
        on.restart();
        BOOST_CHECK(on.others() == second);
        BOOST_CHECK_EQUAL(on.state.tables[vnode(0)].commands, 2U);
        must(on.close());
    });
}

// The device fails once a marker reached it, and still unlinks what it is asked
// to: nobody knows whether the marker is there, so its files stay.
SEASTAR_THREAD_TEST_CASE(a_marker_that_may_be_durable_keeps_its_files) {
    std::uint64_t writes = 0, object = 0;
    const auto to_the_marker = [](journal_stage& on) {
        set_keys(on, 0, 24);
        return on.shard->done(on.snapshots->write(on.group(0)));
    };
    simulate([&](const simulated& with) {
        journal_stage on{with, short_files(), by_hand(8)};
        object = with.object_of(on.shard->path()).value();
        BOOST_REQUIRE(to_the_marker(on) == snapshot_end::marked);
        writes = with.occurrences(
          runtime::builtin_fault_point::file_write, on.shard->path());
        must(on.close());
    }).get();
    for (const auto detail :
         {runtime::file_failure_detail::no_space,
          runtime::file_failure_detail::device_io}) {
        fixture::environment_options options{.long_run = true};
        options.faults.push_back(
          fixture::fault_at(
            1,
            runtime::builtin_fault_point::file_write,
            runtime::fault_object_key::from_u64(object),
            writes,
            runtime::fault_action::file_failure_after_effect,
            detail));
        simulate(
          [&](const simulated& with) {
              journal_stage on{with, short_files(), by_hand(8)};
              BOOST_CHECK(to_the_marker(on) == snapshot_end::stopped);
              BOOST_CHECK(on.shard->log->failure().failed());
              const auto before = on.state.tables;
              const auto files = on.others();
              BOOST_CHECK(!files.empty());
              static_cast<void>(on.close());
              on.shard->log.reset();
              BOOST_CHECK(on.others() == files);
              on.shard->end();
              must(on.start());
              BOOST_CHECK(on.state.tables == before);
              BOOST_CHECK(on.group(0)->snapshot().has_value());
              must(on.close());
          },
          std::move(options))
          .get();
    }
}

// Descriptors, or the budget's units, refused to one of its files.
SEASTAR_TEST_CASE(a_snapshot_refused_descriptors_is_written_later) {
    return simulate([](const simulated& with) {
        journal_stage on{with, short_files(), by_hand(8)};
        set_keys(on, 0, 16);
        {
            std::vector<runtime::file> open;
            for (;;) {
                auto file = on.shard->done(with.files.open(
                  on.shard->path(),
                  {.access = runtime::file_access::read_only}));
                if (!file) break;
                open.push_back(std::move(*file));
            }
            BOOST_TEST_MESSAGE(open.size() << " files open");
            BOOST_CHECK(snapshot(on) == snapshot_end::refused);
            for (auto& file : open)
                must(on.shard->done(file.close()));
        }
        {
            // Every reservation that a handle can still be had for.
            std::vector<storage::workload_reservation> all;
            for (;;) {
                auto one = on.shard->budget->try_reserve(byte_count{1});
                if (!one || !one->try_acquire_handles(1)) break;
                all.push_back(std::move(*one));
            }
            BOOST_CHECK_GT(all.size(), 1U);
            BOOST_CHECK(snapshot(on) == snapshot_end::refused);
        }
        BOOST_CHECK(on.others().empty());
        BOOST_CHECK(snapshot(on) == snapshot_end::marked);
        BOOST_CHECK_EQUAL(on.snapshot_failures, 0U);
        must(on.close());
    });
}

// Temporaries, older snapshots, files of an attempt that no marker names and of
// a group that is not there are gone after a start; a name of nobody's stops
// one.
SEASTAR_TEST_CASE(a_start_removes_what_no_marker_names) {
    return simulate([](const simulated& with) {
        journal_stage on{with, short_files(), by_hand(8)};
        set_keys(on, 0, 16);
        BOOST_REQUIRE(snapshot(on) == snapshot_end::marked);
        const auto kept = on.others();
        const auto last = on.group(0)->snapshot()->snapshot.last_index;
        must(on.close());
        on.shard->log.reset();
        const auto name =
          [](std::uint32_t group, std::uint64_t index, std::uint32_t file) {
              return snapshot_file_name({{vnode(group), voter(7).replica},
                                         log_index{index},
                                         file})
                .value();
          };
        const std::string temporary{".tmp-0000000000000001-00"};
        const auto others
          = snapshot_file_name({{vnode(0), voter(8).replica}, last, 0}).value();
        for (const auto& one :
             {others,
              name(0, last.value() - 1, 0),
              name(0, last.value() + 1, 0),
              // More files than its snapshot has.
              name(0, last.value(), 1),
              name(1, last.value(), 0),
              name(3, 5, 0),
              name(0, last.value(), 0) + temporary,
              name(0, last.value() + 1, 7) + temporary})
            make(on, one);
        must(on.start());
        BOOST_CHECK(on.others() == kept);
        BOOST_CHECK_EQUAL(on.shard->unswept, 0U);
        must(on.close());
        on.shard->log.reset();
        make(on, name(0, 5, 0) + ".old");
        const auto refused = on.start();
        BOOST_REQUIRE(!refused);
        BOOST_CHECK(refused.error().code() == errc::unsupported_format);
    });
}

// A marker may be read that is not durable yet: nothing is removed for its sake
// before the repair made it so.
SEASTAR_TEST_CASE(nothing_is_swept_before_the_repair) {
    return simulate([](const simulated& with) {
        journal_stage on{with, short_files(), by_hand(8)};
        set_keys(on, 0, 16);
        BOOST_REQUIRE(snapshot(on) == snapshot_end::marked);
        const auto last = on.group(0)->snapshot()->snapshot.last_index;
        must(on.close());
        on.shard->log.reset();
        make(
          on,
          snapshot_file_name(
            {{vnode(0), voter(7).replica}, log_index{last.value() - 1}, 0})
            .value());
        const auto there = on.others();
        BOOST_REQUIRE_EQUAL(there.size(), 2U);
        {
            seastar::abort_source never;
            codec::cooperative_work work{codec::limits::defaults(), never};
            auto from = on.shard->names();
            auto found = must(on.shard->read(from));
            const auto swept = on.shard->done(from.sweep(found->state(), work));
            BOOST_REQUIRE(!swept);
            BOOST_CHECK(swept.error().code() == errc::invalid_argument);
            BOOST_CHECK(on.others() == there);
            on.shard->done(found->close());
        }
        must(on.start());
        BOOST_CHECK_EQUAL(on.others().size(), 1U);
        must(on.close());
    });
}

// Entries that a snapshot holds are nowhere else: a start without its files, or
// with others in their place, is refused, and says where.
SEASTAR_TEST_CASE(a_start_refuses_a_snapshot_that_is_not_whole) {
    return simulate([](const simulated& with) {
        journal_stage on{with, short_files(), by_hand(1)};
        set_keys(on, 0, 300);
        BOOST_REQUIRE(snapshot(on) == snapshot_end::marked);
        on.set(0, 1);
        const auto name = [&](std::uint32_t file) {
            return beside(
              on,
              snapshot_file_name({on.group(0)->replica(),
                                  on.group(0)->snapshot()->snapshot.last_index,
                                  file})
                .value());
        };
        const std::array files{name(0), name(1)};
        const auto newest = *on.group(0)->snapshot();
        const auto root = newest.snapshot.root_position;
        const snapshot_identity at{
          vnode(0),
          newest.snapshot.last_index,
          newest.snapshot.last_term,
          newest.chain};
        must(on.close());
        on.shard->log.reset();
        BOOST_REQUIRE(told_by(on).verdict == journal_verdict::sound);
        const auto lost_at = [&](std::uint32_t file, std::uint64_t position) {
            const auto told = told_by(on);
            BOOST_CHECK(told.verdict == journal_verdict::lost);
            const auto* group = lost_group(told);
            BOOST_REQUIRE(group && group->snapshot);
            BOOST_CHECK_EQUAL(group->snapshot->file, file);
            BOOST_CHECK_EQUAL(group->snapshot->position.value(), position);
            BOOST_CHECK(!group->missing);
            // The log alone is as it was.
            BOOST_CHECK(
              judged(with, *on.shard).verdict == journal_verdict::sound);
        };
        // A bit of its first page, of another, of one in its second file, and
        // of the root.
        for (const auto& [file, page] :
             {std::pair{0U, 0U}, {0U, 255U}, {1U, 3U}}) {
            const auto at = page * unit + 150;
            flip(with, files[file], at);
            lost_at(file, page * unit);
            flip(with, files[file], at);
        }
        flip(with, files[1], root + 150);
        lost_at(1, root);
        flip(with, files[1], root + 150);
        BOOST_REQUIRE(told_by(on).verdict == journal_verdict::sound);
        // Two pages that changed places are each sound.
        const auto text = with.visible(files[0]);
        const auto put = [&](std::uint64_t at, std::uint64_t from) {
            with.lay_readable(
              files[0], at * unit, text.substr(from * unit, unit));
        };
        put(5, 6);
        put(6, 5);
        lost_at(0, 5 * unit);
        put(5, 5);
        put(6, 6);
        // One page twice: nothing but its place says so.
        put(9, 8);
        lost_at(0, 9 * unit);
        put(9, 9);
        // A sound page of this snapshot at this place that says something else:
        // nothing but its file's digest tells.
        {
            seastar::abort_source never;
            codec::cooperative_work work{codec::limits::defaults(), never};
            std::string object;
            put_number(object, 19);
            put_number(object, 19'000);
            const auto page = must(encode_snapshot_page(
                                     at,
                                     {.objects = snapshot_class::ranges,
                                      .place = {0, 20},
                                      .count = 1,
                                      .width = 16,
                                      .first = 19},
                                     bytes_of(object),
                                     work,
                                     byte_count{1_MiB},
                                     bytes::charge)
                                     .get());
            const auto other = text_of(page);
            BOOST_REQUIRE_EQUAL(other.size(), unit);
            BOOST_REQUIRE(other != text.substr(20 * unit, unit));
            with.lay_readable(files[0], 20 * unit, other);
            lost_at(0, 0);
            put(20, 20);
            // And a file that goes on past its last page.
            with.lay_readable(files[0], text.size(), std::string(unit, '\0'));
            lost_at(0, 0);
            must(
              fake_file_test_access::truncate(
                with.files,
                must(
                  fake_file_test_access::resolve(with.files, files[0].value())),
                text.size()));
        }
        BOOST_REQUIRE(told_by(on).verdict == journal_verdict::sound);
        // A file that is not there.
        const auto moved = beside(on, "moved");
        must(on.shard->done(with.files.rename(
          files[0], moved, runtime::file_rename_policy::no_replace)));
        // Its name is nobody's, so that the read is asked past the listing.
        must(on.shard->done(with.files.rename(
          moved,
          runtime::file_path::make(with.root.value() + "/moved").value(),
          runtime::file_rename_policy::no_replace)));
        lost_at(0, 0);
        // An older snapshot is no answer: the entries above it are gone.
        make(
          on,
          snapshot_file_name({{vnode(0), voter(7).replica}, log_index{2}, 0})
            .value());
        lost_at(0, 0);
        const auto refused = [&] {
            try {
                static_cast<void>(on.start());
            } catch (const std::runtime_error&) {
                return true;
            }
            return false;
        };
        BOOST_CHECK(refused());
    });
}

// While a large state is written, commands are applied beside it: none waits
// for a page to reach the device.
SEASTAR_TEST_CASE(a_snapshot_does_not_hold_commands_back) {
    fixture::environment_options options{.long_run = true};
    // Long beside anything that a command does.
    constexpr runtime::monotonic_duration held{1'000'000};
    options.write_latency = {held, held};
    return simulate(
      [](const simulated& with) {
          journal_stage on{with, short_files(), by_hand()};
          on.set(0, 1);
          auto& table = on.state.tables[vnode(0)];
          for (std::uint64_t key = 0; key != 65'536; ++key)
              table.values.insert_or_assign(key, key);
          auto written = on.snapshots->write(on.group(0));
          settle();
          BOOST_REQUIRE_EQUAL(on.state.walks, 1U);
          std::uint64_t beside = 0, most = 0;
          const auto begun = on.state.filled;
          while (on.state.walks != 0) {
              const auto from = with.deadlines.now();
              const auto before = on.state.filled;
              const auto told = on.shard->done(on.propose(0, 7));
              BOOST_REQUIRE(told);
              ++beside;
              most = std::max(
                most,
                with.deadlines.now()
                  .checked_elapsed_since(from)
                  ->nanoseconds());
              // No more than a page or two is filled in one commit's time.
              BOOST_CHECK_LE(on.state.filled - before, 3U);
          }
          BOOST_CHECK_GT(beside, 10U);
          BOOST_CHECK_GT(on.state.filled - begun, 16U);
          // Its own write, and one that it may find in flight.
          BOOST_CHECK_LE(most, 2'100'000U);
          const auto ended = on.shard->done(std::move(written));
          BOOST_CHECK(ended == snapshot_end::marked);
          const auto now = on.state.tables;
          on.restart();
          BOOST_CHECK(on.state.tables == now);
          must(on.close());
      },
      std::move(options));
}
