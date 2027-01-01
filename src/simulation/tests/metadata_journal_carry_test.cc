#include "src/base/error.h"
#include "src/base/units.h"
#include "src/codec/cooperative.h"
#include "src/codec/limits.h"
#include "src/raft/group_log.h"
#include "src/raft/journal.h"
#include "src/raft/journal_batch.h"
#include "src/raft/journal_files.h"
#include "src/raft/journal_format.h"
#include "src/raft/journal_recovery.h"
#include "src/raft/tests/journal_contract.h"
#include "src/raft/tests/journal_harness.h"
#include "src/raft/tests/log_model.h"
#include "src/simulation/fake_file.h"
#include "src/simulation/tests/journal_simulation.h"
#include "src/simulation/tests/local_store_fixture.h"

#include <seastar/core/abort_source.hh>
#include <seastar/testing/test_case.hh>
#include <seastar/testing/thread_test_case.hh>

#include <boost/test/unit_test.hpp>

#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <utility>
#include <vector>

// A group's retained log written once more, so that the file it lay in can go.
// It is the only change that restates what is durable: it has to be the log it
// was read from, and until it is reported the log is where it was.
namespace {
using namespace kwaque;
using namespace kwaque::raft;
using namespace kwaque::raft::testing;
using namespace kwaque::raft::testing::journal_simulation;

std::unique_ptr<proposal> carried(const twin& of) {
    auto made = std::make_unique<proposal>();
    made->batch.carry(
      of.group, log_index{of.model.first()}, of.model.entries());
    return made;
}
std::unique_ptr<proposal>
appended(const twin& of, std::uint64_t first, std::uint64_t term = 1) {
    auto made = std::make_unique<proposal>();
    made->batch.append(
      of.group, log_index{first}, {command(term, 100 + first)});
    return made;
}
} // namespace

SEASTAR_TEST_CASE(carried_logs_are_the_same_logs) {
    for (const bool restarts : {false, true})
        co_await simulate([restarts](const simulated& with) {
            auto shard = with.journal(
              small_journal(), {.free_files = 3, .restarts = restarts});
            journal_contract::carried_logs(*shard);
            must(shard->close());
        });
}

// While it is on its way the group is as it was: its durable end stands, its
// entries are read from where they lie, a snapshot of them is taken, and what
// is appended goes on behind it.
SEASTAR_TEST_CASE(a_carry_in_flight_changes_nothing) {
    return simulate([](const simulated& with) {
        auto shard = with.journal(short_files(), all_files());
        auto log = made(*shard, 0);
        log->append_in(2, {1, 1});
        log->append_in(4, {1});
        auto moves = carried(*log);
        moves->write(*shard);
        settle();
        BOOST_REQUIRE(moves->is_accepted());
        BOOST_CHECK_EQUAL(log->group->durable().index.value(), 4U);
        BOOST_CHECK_EQUAL(log->group->accepted_index().value(), 4U);
        BOOST_CHECK(
          log->group->chain_before(log_index{5}).known->chain
          == log->model.chain(4));
        // A read that is under way as it is reported is told of nothing.
        seastar::abort_source never;
        codec::cooperative_work work{codec::limits::defaults(), never};
        auto reading = shard->log->entries(
          log->group,
          log_index{1},
          log_index{5},
          byte_count{1_MiB},
          *shard->reads,
          work);
        proposal marks;
        marks.batch.mark(log->group, log->model.taken(3));
        marks.batch.batch.compact(log->group, log_index{3});
        marks.write(*shard);
        auto behind = appended(*log, 5);
        behind->write(*shard);
        settle();
        BOOST_CHECK(marks.is_accepted());
        BOOST_CHECK(behind->is_accepted());
        const auto read = must(shard->done(std::move(reading)));
        BOOST_CHECK(read.end == journal_read_end::read);
        for (auto* one : {moves.get(), &marks, behind.get()})
            must(report(*shard, *one));
        log->model.mark(log->model.taken(3));
        log->model.compact(3);
        log->model.append(5, {command(1, 105)});
        log->check();
        shard->restart();
        log->rejoin();
        log->check();
        must(shard->close());
    });
}

// One that was read before the group changed would undo the change. Whatever it
// was, the carry is refused, and one read since is taken.
SEASTAR_TEST_CASE(a_stale_carry_is_refused) {
    return simulate([](const simulated& with) {
        auto shard = with.journal(short_files(), all_files());
        auto log = made(*shard, 0);
        log->append_in(2, {1, 1, 1});
        const auto stale = [&](auto change) {
            auto moves = carried(*log);
            change();
            moves->write(*shard);
            settle();
            BOOST_CHECK(moves->refusal() == errc::invalid_argument);
            auto fresh = carried(*log);
            fresh->write(*shard);
            settle();
            BOOST_CHECK(fresh->is_accepted());
            must(report(*shard, *fresh));
            log->check();
        };
        // Appended and durable, or on its way.
        stale([&] { log->append_in(5, {1}); });
        {
            auto moves = carried(*log);
            auto next = appended(*log, 6);
            next->write(*shard);
            moves->write(*shard);
            settle();
            BOOST_CHECK(next->is_accepted());
            BOOST_CHECK(moves->refusal() == errc::invalid_argument);
            must(report(*shard, *next));
            log->model.append(6, {command(1, 106)});
        }
        // Replaced by as many: its last index is the same.
        const auto state = [&](std::uint64_t term) {
            log->put({log_term{term}, voter(7), log_index{}, voter(7).replica});
        };
        state(2);
        stale([&] { log->append_in(6, {2}); });
        // The same on its way: nothing that is durable says so yet.
        state(3);
        {
            auto moves = carried(*log);
            auto other = appended(*log, 6, 3);
            other->write(*shard);
            // Once a read has told the chain that it goes on from.
            while (!other->is_accepted())
                BOOST_REQUIRE(with.drive.step().get());
            BOOST_REQUIRE(!other->is_reported());
            moves->write(*shard);
            settle();
            BOOST_CHECK(moves->refusal() == errc::invalid_argument);
            must(report(*shard, *other));
            log->model.append(6, {command(3, 106)});
            log->check();
        }
        // Compacted, or about to be.
        log->snapshot(4);
        stale([&] { log->compact(4); });
        log->snapshot(5);
        {
            auto moves = carried(*log);
            proposal drops;
            drops.batch.batch.compact(log->group, log_index{5});
            drops.write(*shard);
            moves->write(*shard);
            settle();
            BOOST_CHECK(moves->refusal() == errc::invalid_argument);
            must(report(*shard, drops));
            log->model.compact(5);
        }
        log->check();
        must(shard->close());
    });
}

// Entries that come behind it are a record of their own, though one write takes
// both: where the carry ends is where the group's chain has to be met.
SEASTAR_TEST_CASE(a_carry_and_what_follows_it_in_one_write) {
    return simulate([](const simulated& with) {
        auto shard = with.journal(short_files(), all_files());
        auto log = made(*shard, 0);
        log->append_in(2, {1, 1});
        const auto writes = shard->log->statistics().writes;
        auto moves = carried(*log);
        moves->write(*shard);
        auto behind = appended(*log, 4);
        behind->write(*shard);
        for (auto* one : {moves.get(), behind.get()})
            must(report(*shard, *one));
        BOOST_CHECK_EQUAL(shard->log->statistics().writes, writes + 1);
        log->model.append(4, {command(1, 104)});
        log->check();
        shard->restart();
        log->rejoin();
        log->check();
        must(shard->close());
    });
}

// It is one write or none: a crash in it leaves the log where it was, whole.
SEASTAR_TEST_CASE(a_carry_is_one_batch) {
    for (const bool whole : {false, true}) {
        fixture::environment_options options{.long_run = true};
        // The power goes while it is being written.
        constexpr runtime::monotonic_duration held{1'000'000};
        options.write_latency = {held, held};
        options.crash = simulation::fake_crash_policy{
          .data_percent = whole ? std::uint8_t{100} : std::uint8_t{50}};
        co_await simulate(
          [whole](const simulated& with) {
              auto shard = with.journal(short_files(), all_files());
              auto log = made(*shard, 0);
              std::vector<stated_entry> small;
              for (std::uint64_t i = 0; i != 1'299; ++i)
                  small.push_back(command(1, i, 40));
              log->append(2, small);
              const auto before = shard->scan(0).size();
              auto moves = carried(*log);
              moves->write(*shard);
              settle();
              BOOST_REQUIRE(moves->is_accepted());
              lose_power(with, *shard);
              shard->open();
              BOOST_CHECK_EQUAL(
                shard->report.tail == journal_tail::torn, !whole);
              const auto writes = shard->scan(0);
              BOOST_CHECK_EQUAL(writes.size(), before + (whole ? 1 : 0));
              if (whole)
                  BOOST_CHECK_EQUAL(entry_records(writes.back()).size(), 2U);
              log->rejoin();
              log->check();
              BOOST_CHECK_EQUAL(log->group->records().size(), whole ? 2U : 3U);
              must(shard->close());
          },
          std::move(options));
    }
}

// Entries that went bad between their read and their write would replace the
// good ones: the journal ends instead, and nothing of them is on its device.
SEASTAR_TEST_CASE(a_carry_of_other_entries_is_never_written) {
    return simulate([](const simulated& with) {
        auto shard = with.journal(short_files(), all_files());
        auto log = made(*shard, 0);
        log->append_in(2, {1, 1});
        auto entries = log->model.entries();
        entries.back().data.back() ^= 1;
        proposal moves;
        moves.batch.carry(log->group, log_index{1}, entries);
        const auto writes = with.submitted(fake_submission_kind::write);
        moves.write(*shard);
        settle();
        BOOST_REQUIRE(moves.is_accepted());
        const auto told = report(*shard, moves);
        BOOST_CHECK(told.error().code() == errc::corrupt_data);
        BOOST_CHECK_EQUAL(with.submitted(fake_submission_kind::write), writes);
        BOOST_CHECK_EQUAL(shard->failures_told, 1U);
        BOOST_CHECK(!shard->latch->failure());
        shard->end();
        shard->open();
        log->rejoin();
        log->check();
        must(shard->close());
    });
}

// What a snapshot holds was committed: nothing but a carry says it again.
SEASTAR_TEST_CASE(entries_of_a_snapshot_are_not_replaced) {
    return simulate([](const simulated& with) {
        auto shard = with.journal(short_files(), all_files());
        auto log = made(*shard, 0);
        log->append_in(2, {1, 1, 1});
        log->snapshot(3);
        for (std::uint64_t at = 1; at != 4; ++at)
            log->refused([&](staged_batch& batch) {
                batch.append(log->group, log_index{at}, {command(1, at)});
            });
        log->append_in(4, {1});
        log->carry();
        must(shard->close());
    });
}
