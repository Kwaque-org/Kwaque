#include "src/base/error.h"
#include "src/base/units.h"
#include "src/bytes/fragmented_buffer.h"
#include "src/codec/limits.h"
#include "src/codec/tests/envelope_decode_test_support.h"
#include "src/raft/journal.h"
#include "src/raft/journal_files.h"
#include "src/raft/journal_format.h"
#include "src/raft/journal_recovery.h"
#include "src/raft/tests/journal_contract.h"
#include "src/raft/tests/journal_harness.h"
#include "src/runtime/fault.h"
#include "src/runtime/file_position.h"
#include "src/simulation/fake_file.h"
#include "src/simulation/fault_schedule.h"
#include "src/simulation/tests/journal_simulation.h"
#include "src/simulation/tests/local_store_fixture.h"

#include <seastar/core/coroutine.hh>
#include <seastar/core/thread.hh>
#include <seastar/testing/test_case.hh>
#include <seastar/testing/thread_test_case.hh>

#include <boost/test/unit_test.hpp>

#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <stdexcept>
#include <string>
#include <utility>
#include <variant>
#include <vector>

// What a start says of a journal whose bytes are not what was written: every
// group's log is there, or it refuses and tells what is not.
namespace {
using namespace kwaque;
using namespace kwaque::raft;
using namespace kwaque::raft::testing;
using namespace kwaque::raft::testing::journal_simulation;
namespace contract = kwaque::raft::testing::journal_contract;
using point = runtime::builtin_fault_point;
} // namespace

// One structure damaged at a time, in every way a sector goes bad: only what a
// group needs, or what the head was told is durable, refuses the start, which
// then says where.
SEASTAR_TEST_CASE(journal_damage_in_each_structure) {
    return simulate([](const simulated& with) {
        auto shard = with.journal(short_files(5), all_files(4));
        // Group 1 rests on the entries it wrote first; group 0 goes on, and a
        // snapshot holds all of it but the end.
        auto rests = made(*shard, 1);
        rests->append_in(2, {1, 1});
        rests->append_in(4, {1, 1});
        auto goes_on = made(*shard, 0);
        fill(*goes_on);
        fill_file(*shard, *goes_on);
        fill(*goes_on);
        goes_on->snapshot(goes_on->model.last() - 1);
        goes_on->compact(goes_on->model.last() - 1);
        fill_file(*shard, *goes_on);
        // Behind the head's first write.
        for (unsigned i = 0; i != 3; ++i)
            rests->append_in(rests->model.last() + 1, {1});
        cut_off(*shard);
        BOOST_REQUIRE(judged(with, *shard).verdict == journal_verdict::sound);
        BOOST_REQUIRE_EQUAL(judged(with, *shard).files.size(), 3U);
        const auto oldest = shard->scan(0), middle = shard->scan(1),
                   head = shard->scan(2);

        struct damage_case final {
            const char* name;
            std::uint32_t file;
            // From where, and how many bytes in is the byte flipped.
            std::uint64_t at, in;
            journal_verdict verdict;
            std::uint64_t damages;
            std::optional<missing_entries> missing{};
            journal_tail tail{journal_tail::unwritten};
        };
        const auto position = [](const written_record& of) {
            return of.position;
        };
        const auto needed = position(find(oldest, entries_of_group(1), 1));
        const auto last = head.back().front().position;
        const auto sound = journal_verdict::sound, lost = journal_verdict::lost;
        const std::array cases{
          damage_case{"the oldest file's header", 0, 0, 200, sound, 1},
          damage_case{
            "entries of the oldest file that a group needs",
            0,
            needed,
            150,
            lost,
            1,
            missing_entries{
              log_index{2}, log_index{3}, log_term{1}, log_term{1}}},
          damage_case{
            "entries of the oldest file that a snapshot holds",
            0,
            position(find(oldest, entries_of_group(0), 1)),
            20'000,
            sound,
            1},
          damage_case{
            "the padding behind them",
            0,
            position(find(oldest, entries_of_group(0), 1)),
            61'430,
            sound,
            1},
          damage_case{
            "the oldest file's seal",
            0,
            position(find(oldest, of_kind<journal_seal>())),
            120,
            sound,
            1},
          damage_case{"the middle file's header", 1, 0, 200, sound, 1},
          damage_case{
            "a summary of the middle file",
            1,
            position(find(middle, of_kind<group_summary>(), 1)),
            150,
            sound,
            1},
          damage_case{
            "a snapshot's marker",
            1,
            position(find(middle, of_kind<snapshot_marker>())),
            150,
            sound,
            1},
          damage_case{
            "a compaction",
            1,
            position(find(middle, of_kind<group_compaction>())),
            120,
            sound,
            1},
          // The head holds more than the batches beside it.
          damage_case{
            "the middle file's seal",
            1,
            position(find(middle, of_kind<journal_seal>())),
            120,
            sound,
            1},
          damage_case{
            "a group's hard state",
            0,
            position(find(oldest, of_kind<hard_state_record>(), 1)),
            100,
            sound,
            1},
          damage_case{"the head's header", 2, 0, 200, lost, 1},
          damage_case{
            "a summary of the head",
            2,
            position(find(head, of_kind<group_summary>(), 1)),
            150,
            lost,
            1},
          damage_case{
            "the head's first entries",
            2,
            head[1].front().position,
            150,
            lost,
            1},
          damage_case{
            "a write before the head's last one",
            2,
            head[head.size() - 2].front().position,
            150,
            lost,
            1},
          // It was reported, and nothing written since says so.
          damage_case{
            "the head's last write",
            2,
            last,
            150,
            sound,
            0,
            std::nullopt,
            journal_tail::damaged},
          damage_case{"a file that is free", 3, 0, 100, sound, 0}};
        enum class way { flipped, zeroed, foreign };
        for (const auto& one : cases)
            for (const auto how : {way::flipped, way::zeroed, way::foreign}) {
                const auto at = one.at + one.in;
                const auto begin = at / 512 * 512;
                const auto was = shard->bytes(one.file, at / unit * unit, unit);
                if (how == way::flipped)
                    shard->flip(one.file, at);
                else if (how == way::zeroed)
                    shard->put(one.file, begin, std::string(512, '\0'));
                else
                    shard->put(one.file, begin, shard->bytes(0, needed, 512));
                const auto now = shard->bytes(one.file, at / unit * unit, unit);
                const auto told = judged(with, *shard);
                const auto what = std::string{one.name} + ", "
                                  + std::to_string(static_cast<int>(how)) + ": "
                                  + rendered(told);
                if (now == was) {
                    // Zeros where there were zeros are no damage.
                    BOOST_CHECK_MESSAGE(told.damages == 0, what);
                } else {
                    BOOST_CHECK_MESSAGE(told.verdict == one.verdict, what);
                    if (one.verdict == sound)
                        BOOST_CHECK_MESSAGE(told.damages == one.damages, what);
                    else
                        BOOST_CHECK_MESSAGE(told.damages >= one.damages, what);
                    // The place, or the file that is not there without its
                    // header.
                    const auto missing = [&](const journal_damage& of) {
                        return of.kind == journal_damage_kind::missing_file
                               && of.sequence == one.file + 1;
                    };
                    const auto there = [&](const journal_damage& of) {
                        return of.file == one.file && of.position.value() <= at
                               && at < of.position.value() + of.bytes.value();
                    };
                    if (one.damages != 0 || one.verdict == lost)
                        BOOST_CHECK_MESSAGE(
                          one.at == 0 && one.verdict == lost
                            ? std::ranges::any_of(told.damage, missing)
                            : std::ranges::any_of(told.damage, there)
                                && !std::ranges::contains(
                                  told.damage,
                                  journal_damage_kind::missing_file,
                                  &journal_damage::kind),
                          what);
                    if (one.missing) {
                        const auto* group = lost_group(told);
                        BOOST_REQUIRE_MESSAGE(group, what);
                        BOOST_CHECK_EQUAL(group->id.number, 1U);
                        BOOST_CHECK_MESSAGE(
                          group->missing == one.missing, what);
                    }
                    if (one.tail == journal_tail::damaged)
                        // It is all in one sector.
                        BOOST_CHECK_MESSAGE(
                          told.tail
                            == (how == way::zeroed ? journal_tail::unwritten : journal_tail::damaged),
                          what);
                }
                shard->put(one.file, at / unit * unit, was);
            }
        // Whole files.
        for (const std::uint32_t file : {0U, 1U, 2U}) {
            const auto was = shard->bytes(file, 0, 1_MiB);
            must(shard->done(with.files.remove_file(shard->path(file))));
            const auto told = judged(with, *shard);
            BOOST_CHECK_MESSAGE(told.verdict == lost, rendered(told));
            BOOST_CHECK(
              !told.damage.empty()
              && told.damage.back().kind == journal_damage_kind::missing_file);
            auto again = must(shard->done(with.files.open(
              shard->path(file),
              {.access = runtime::file_access::read_write,
               .create = true,
               .exclusive = true})));
            must(shard->done(
              again.write(runtime::file_position{}, bytes_of(was))));
            must(shard->done(again.close()));
        }
        BOOST_CHECK(judged(with, *shard).verdict == sound);
        // Cut short, also where it holds nothing that a group needs: written
        // over as it is it would be shorter than any file may be.
        for (const std::uint32_t number : {1U, 2U})
            for (const auto size : {1_MiB - unit, 2 * unit, unit}) {
                const auto was = shard->bytes(number, 0, 1_MiB);
                auto file = must(shard->done(with.files.open(
                  shard->path(number),
                  {.access = runtime::file_access::read_write})));
                must(shard->done(file.truncate(size)));
                const auto told = judged(with, *shard);
                BOOST_CHECK_MESSAGE(told.verdict == lost, rendered(told));
                BOOST_REQUIRE_EQUAL(told.damage.size(), 1U);
                BOOST_CHECK(
                  told.damage[0].kind == journal_damage_kind::file_size);
                BOOST_CHECK(told.damage[0].file == number);
                must(shard->done(file.truncate(1_MiB)));
                must(shard->done(file.close()));
                shard->put(number, 0, was);
            }
    });
}

// A record that replaced the end of a group's log is damaged, and one that goes
// on from it is not: the indexes go on without a gap, and only the chain says
// that the entries are not the group's.
SEASTAR_TEST_CASE(journal_lost_overwrite) {
    return simulate([](const simulated& with) {
        auto shard = with.journal(short_files(), all_files());
        auto log = made(*shard, 1);
        log->append_in(2, {1, 1, 1, 1, 1, 1, 1, 1, 1});
        log->append_in(8, {1, 1});
        log->append_in(10, {1, 1, 1});
        auto other = made(*shard, 0);
        fill_file(*shard, *other);
        end(*shard);
        const auto oldest = shard->scan(0);
        const auto at = find(oldest, entries_of_group(1), 2).position;
        BOOST_CHECK(judged(with, *shard).verdict == journal_verdict::sound);
        shard->flip(0, at + 150);
        const auto told = judged(with, *shard);
        BOOST_CHECK(told.verdict == journal_verdict::lost);
        const auto* group = lost_group(told);
        BOOST_REQUIRE(group);
        BOOST_CHECK_EQUAL(group->id.number, 1U);
        // Which entry was replaced is not known; those behind it are the
        // group's.
        BOOST_REQUIRE(group->missing.has_value());
        BOOST_CHECK_EQUAL(group->missing->first.value(), 1U);
        BOOST_CHECK_EQUAL(group->missing->last.value(), 9U);
        BOOST_CHECK_EQUAL(group->missing->after.value(), 1U);
        BOOST_CHECK_EQUAL(group->end.index.value(), 12U);
        // The one behind it instead: which entries are missing is known.
        shard->flip(0, at + 150);
        shard->flip(0, find(oldest, entries_of_group(1), 3).position + 150);
        const auto next = judged(with, *shard);
        BOOST_CHECK(next.verdict == journal_verdict::lost);
        group = lost_group(next);
        BOOST_REQUIRE(group);
        BOOST_CHECK(
          group->missing
          == (missing_entries{log_index{10}, log_index{12}, log_term{1}, {}}));
    });
}

// A log's entries written once more into a later file, in as many records as it
// takes, are the same log and are applied once. A copy that differs is damage.
SEASTAR_TEST_CASE(journal_applies_an_entry_once) {
    return simulate([](const simulated& with) {
        auto shard = with.journal(short_files(), all_files());
        auto log = made(*shard, 1);
        std::vector<stated_entry> entries;
        for (std::uint64_t i = 0; i != 1300; ++i)
            entries.push_back(command(1, i, 32));
        log->append(2, entries);
        // At a snapshot inside a record: what it holds is not applied again.
        log->snapshot_laid(500);
        auto other = made(*shard, 0);
        fill_file(*shard, *other);
        log->carry();
        log->append(1302, {command(1, 9000), command(1, 9001)});
        end(*shard);

        std::vector<std::uint64_t> applied;
        std::string wrong;
        auto apply = shard->replaying(
          [&](const group_log& of, log_index from, journal_entries& held)
            -> seastar::future<runtime::result<void>> {
              if (of.id() != vnode(1)) co_return runtime::result<void>{};
              for (auto i = from.value(); i <= held.last_index().value(); ++i) {
                  const auto& entry
                    = held.entries()[i - held.first_index().value()];
                  const auto data = held.data(entry).value();
                  if (
                    text_of(data) != log->model.entry(i).data
                    || of.last_index() != held.last_index())
                      wrong = "entry " + std::to_string(i);
                  applied.push_back(i);
              }
              co_return runtime::result<void>{};
          });
        const auto told = judged(with, *shard, &apply);
        BOOST_CHECK_MESSAGE(
          told.verdict == journal_verdict::sound, rendered(told));
        BOOST_CHECK_EQUAL(wrong, "");
        std::vector<std::uint64_t> all;
        for (std::uint64_t i = 501; i != 1304; ++i)
            all.push_back(i);
        BOOST_CHECK(applied == all);

        // The same log again, but for one entry.
        shard->open();
        log->rejoin();
        std::vector<stated_entry> other_end;
        for (std::uint64_t i = 1300; i <= log->model.last(); ++i)
            other_end.push_back(command(1, 7'000 + i));
        log->append(1300, other_end);
        end(*shard);
        applied.clear();
        BOOST_CHECK(
          judged(with, *shard, &apply).verdict == journal_verdict::lost);
        // For whoever applies nothing before it is committed, it is a log like
        // any other.
        BOOST_CHECK(judged(with, *shard).verdict == journal_verdict::sound);
    });
}

// A marker names its snapshot by the root page's digest. What that page says of
// the group has to be what the log says too: its configuration, and the chain
// of the entries that it holds, whether the head has the marker or only a
// summary that says no chain.
SEASTAR_TEST_CASE(journal_of_another_logs_snapshot) {
    enum class other { nothing, configuration, chain };
    for (const auto wrong :
         {other::nothing, other::configuration, other::chain})
        for (const bool in_the_head : {true, false})
            co_await simulate([wrong, in_the_head](const simulated& with) {
                auto shard = with.journal(short_files(), all_files());
                auto log = made(*shard, 0);
                log->append_in(2, {1, 1, 1});
                const auto marker = log->model.taken(3);
                auto laid = marker;
                if (wrong == other::configuration)
                    laid.configuration = voters({9});
                if (wrong == other::chain) laid.chain = log->model.chain(4);
                auto named = marker;
                named.snapshot
                  = shard->laid(laid, std::string(64, 's')).snapshot;
                log->mark(named);
                if (!in_the_head) fill_file(*shard, *log);
                end(*shard);
                auto replay = shard->replaying([](
                                                 const group_log&,
                                                 log_index,
                                                 journal_entries&) {
                    return seastar::make_ready_future<runtime::result<void>>();
                });
                const auto told = judged(with, *shard, &replay);
                BOOST_CHECK_MESSAGE(
                  told.verdict
                    == (wrong == other::nothing ? journal_verdict::sound : journal_verdict::lost),
                  static_cast<int>(wrong) << ": " << rendered(told));
                // The log alone does not say so.
                BOOST_CHECK(
                  judged(with, *shard).verdict == journal_verdict::sound);
            });
}

// A group that left and came again as another replica: what it was before is
// not applied, although its entries are still in the files.
SEASTAR_TEST_CASE(journal_applies_one_replica) {
    return simulate([](const simulated& with) {
        auto shard = with.journal(short_files(), all_files());
        auto log = made(*shard, 1);
        log->append_in(2, {1, 1, 1});
        staged_batch gone;
        gone.batch.clean(log->group);
        must(shard->write(gone));
        const auto group = shard->create(1, 8);
        staged_batch other;
        other.append(group, log_index{2}, {command(1, 500)});
        must(shard->write(other));
        end(*shard);
        std::vector<std::uint64_t> applied;
        auto apply = shard->replaying(
          [&](const group_log&, log_index from, journal_entries& held)
            -> seastar::future<runtime::result<void>> {
              for (auto i = from.value(); i <= held.last_index().value(); ++i)
                  applied.push_back(i);
              co_return runtime::result<void>{};
          });
        const auto told = judged(with, *shard, &apply);
        BOOST_CHECK_MESSAGE(
          told.verdict == journal_verdict::sound, rendered(told));
        BOOST_CHECK((applied == std::vector<std::uint64_t>{1, 2}));
    });
}

// Entries written once more from before a log's first one on, and fewer of
// them: the ones behind them are gone, although nothing that is still needed
// says so but the end of the log.
SEASTAR_TEST_CASE(journal_overwritten_from_before_its_first_entry) {
    return simulate([](const simulated& with) {
        auto shard = with.journal(short_files(), all_files());
        auto log = made(*shard, 0);
        log->append_in(2, {1, 1, 1, 1, 1, 1});
        std::vector<stated_entry> again;
        for (std::uint64_t i = 2; i != 5; ++i)
            again.push_back(log->model.entry(i));
        log->append(2, again);
        log->snapshot(4);
        log->compact(4);
        end(*shard);
        const auto told = judged(with, *shard);
        BOOST_CHECK_MESSAGE(
          told.verdict == journal_verdict::sound, rendered(told));
        shard->open();
        log->rejoin();
        log->check();
        must(shard->close());
    });
}

// A file that no group needs any more, still there because the process died
// before it was given back: the pass goes over it, and damage in it is none.
SEASTAR_TEST_CASE(journal_damage_that_nobody_needs) {
    return simulate([](const simulated& with) {
        auto shard = with.journal(short_files(), all_files());
        auto log = std::make_unique<twin>(*shard, 1);
        log->reading(false);
        log->create(2, {configured(1, voters({7}))});
        log->append_in(2, {1, 1});
        log->append_in(4, {1, 1});
        auto other = made(*shard, 0);
        fill_file(*shard, *other);
        other->snapshot(other->model.last());
        other->compact(other->model.last());
        log->snapshot(3);
        log->compact(3);
        const auto oldest = shard->scan(0);
        const auto at = find(oldest, entries_of_group(1), 1).position;
        const auto was = shard->bytes(0, 0, 1_MiB);
        BOOST_REQUIRE_EQUAL(shard->log->files_in_use(), 2U);
        // Its log is all in the newer file now.
        log->append_in(4, {2});
        end(*shard);
        shard->put(0, 0, was);
        auto told = judged(with, *shard);
        BOOST_REQUIRE_MESSAGE(
          told.verdict == journal_verdict::sound, rendered(told));
        BOOST_REQUIRE_EQUAL(told.files.size(), 2U);
        BOOST_CHECK_EQUAL(told.damages, 0U);
        shard->flip(0, at + 150);
        told = judged(with, *shard);
        BOOST_CHECK_MESSAGE(
          told.verdict == journal_verdict::sound, rendered(told));
        BOOST_CHECK_MESSAGE(told.damages == 0, rendered(told));
        shard->open();
        log->rejoin();
        log->check();
        must(shard->close());
    });
}

// A file that a crash left with the sequence that the next one was given: the
// one whose header is named is the file before the head.
SEASTAR_TEST_CASE(journal_of_two_files_with_one_sequence) {
    return simulate([](const simulated& with) {
        auto shard = with.journal(short_files(), all_files());
        auto rests = made(*shard, 1);
        auto log = made(*shard, 0);
        fill_file(*shard, *log);
        fill_file(*shard, *log);
        end(*shard);
        BOOST_REQUIRE(shard->starts_free(3));
        const auto begun = shard->scan(1, 1);
        bytes::fragmented_buffer_builder left;
        must(append_journal_record(
          left,
          std::get<journal_file_header>(begun.front().front().value),
          {with.owner,
           numbered<journal_incarnation_id>(77),
           shard->config.alignment,
           shard->config.ring_size},
          runtime::file_position{},
          {.ends_write = false},
          codec::limits::defaults()));
        shard->put(3, 0, shard->bytes(1, 0, 1_MiB));
        auto header = text_of(left.finish().value());
        header.resize(1_MiB);
        shard->put(1, 0, header);
        const auto told = judged(with, *shard);
        BOOST_CHECK_MESSAGE(
          told.verdict == journal_verdict::sound, rendered(told));
        BOOST_REQUIRE_EQUAL(told.files.size(), 3U);
        BOOST_CHECK_EQUAL(told.files[1].number, 3U);
        shard->open();
        BOOST_CHECK(!shard->starts_free(1));
        log->rejoin();
        log->check();
        rests->rejoin();
        rests->check();
        must(shard->close());
    });
}

// What is behind the content says how it came to be: writes that are all there
// and do not read are damage, and one that lacks a part never ended.
SEASTAR_TEST_CASE(journal_shapes_of_a_tail) {
    return simulate([](const simulated& with) {
        auto shard = with.journal(short_files(), all_files());
        auto one = made(*shard, 0), other = made(*shard, 1);
        end(*shard);
        const auto before = shard->bytes(0, 0, 1_MiB);
        const auto at = shard->scan(0).back().front().position + unit;
        shard->open();
        one->rejoin();
        one->append_in(2, {1});
        one->append_in(3, {1});
        cut_off(*shard);
        // Two writes, each with zeros behind it that belong to it.
        shard->flip(0, at + 150);
        shard->flip(0, at + unit + 150);
        auto told = judged(with, *shard);
        BOOST_CHECK_MESSAGE(
          told.tail == journal_tail::damaged && told.tail_end.value() > at,
          rendered(told));

        shard->put(0, 0, before);
        shard->open();
        one->rejoin();
        other->rejoin();
        staged_batch both;
        both.append(one->group, log_index{2}, {command(1, 1)});
        both.append(other->group, log_index{2}, {command(1, 2)});
        must(shard->write(both));
        cut_off(*shard);
        const auto writes = shard->scan(0);
        const auto& write = writes.back();
        BOOST_REQUIRE_EQUAL(write.size(), 2U);
        // Of the second record nothing came.
        auto bytes = shard->bytes(0, at, unit);
        const auto second = write[1].position - at;
        bytes.replace(second, unit - second, unit - second, '\0');
        shard->put(0, at, bytes);
        told = judged(with, *shard);
        BOOST_CHECK_MESSAGE(told.tail == journal_tail::torn, rendered(told));
        BOOST_CHECK_EQUAL(told.files.back().content_end.value(), at);
        shard->open();
        other->rejoin();
        other->check();
        must(shard->close());
    });
}

// One read of a start comes back with a bit changed or fails, each in turn: the
// start serves the logs as they are, or none, and takes no read that failed for
// the end of a log. What was reported last is no exception, although nothing
// written since vouches for it.
SEASTAR_TEST_CASE(journal_reads_that_lie_or_fail) {
    for (const auto& [vouched, decision] :
         {std::pair{true, runtime::fault_decision::make_corrupt()},
          std::pair{false, runtime::fault_decision::make_corrupt()},
          std::pair{
            true,
            fixture::take(
              runtime::fault_decision::make_file_failure(
                runtime::fault_action::file_failure_before_effect,
                runtime::file_failure_detail::device_io,
                byte_count{}))}}) {
        struct one_read final {
            simulation::fake_object_id file;
            std::uint64_t nth;
        };
        std::vector<one_read> reads;
        const auto start_with =
          [&reads, vouched, &decision](std::optional<one_read> lie) {
              fixture::environment_options options{.long_run = true};
              if (lie) {
                  const auto at = fixture::take(
                    runtime::fault_occurrence::make(lie->nth));
                  options.faults.push_back(
                    fixture::take(
                      simulation::fault_rule::make(
                        fixture::take(simulation::fault_rule_id::make(1)),
                        point::file_read,
                        runtime::fault_object_key::from_u64(lie->file.value()),
                        at,
                        at,
                        simulation::fault_selector::once(),
                        decision)));
              }
              return simulate(
                [&reads, lie, vouched](const simulated& with) {
                    auto shard = with.journal(short_files(), all_files());
                    auto rests = made(*shard, 1);
                    auto log = made(*shard, 0);
                    rests->append_in(2, {1, 1});
                    fill_file(*shard, *log);
                    fill_file(*shard, *log);
                    // Its footers say that it is all durable.
                    if (vouched) shard->restart();
                    end(*shard);
                    const auto count = [&](std::uint32_t file) {
                        return with.occurrences(
                          point::file_read, shard->path(file));
                    };
                    const std::array before{count(0), count(1), count(2)};
                    auto read = shard->read();
                    if (!read) {
                        BOOST_CHECK(read.error().code() == errc::io_failure);
                        return;
                    }
                    const auto found = std::move(*read);
                    const bool sound = found->report().verdict
                                       == journal_verdict::sound;
                    if (!lie) {
                        BOOST_REQUIRE(sound);
                        for (std::uint32_t file = 0; file != 3; ++file)
                            for (auto nth = before[file]; nth != count(file);
                                 ++nth)
                                reads.push_back(
                                  {with.object_of(shard->path(file)), nth + 1});
                    }
                    if (sound)
                        for (const auto* one : {rests.get(), log.get()}) {
                            const auto held = found->state().groups.find(
                              one->group->id());
                            BOOST_REQUIRE(held != found->state().groups.end());
                            BOOST_CHECK_EQUAL(
                              held->second->last_index().value(),
                              one->model.last());
                            BOOST_CHECK(
                              held->second->last_chain()
                              == one->model.chain(one->model.last()));
                        }
                    shard->done(found->close());
                    found->release();
                },
                std::move(options));
          };
        co_await start_with(std::nullopt);
        BOOST_CHECK_GT(reads.size(), 20U);
        for (const auto lie : reads)
            co_await start_with(lie);
    }
}

// A file that does not read at all: one that is free is written over before it
// is used, and any other ends the start with the device's error, not with what
// the rest says.
SEASTAR_THREAD_TEST_CASE(journal_files_that_do_not_read) {
    std::array<std::uint64_t, 4> objects{}, before{};
    std::optional<errc> refused;
    const auto run = [&](const simulated& with, bool counts) {
        refused.reset();
        auto shard = with.journal(short_files(), all_files());
        auto rests = made(*shard, 1);
        auto log = made(*shard, 0);
        rests->append_in(2, {1, 1});
        fill_file(*shard, *log);
        fill_file(*shard, *log);
        end(*shard);
        if (counts) {
            for (std::uint32_t file = 0; file != 4; ++file) {
                const auto path = shard->path(file);
                objects[file] = with.object_of(path).value();
                before[file] = with.occurrences(point::file_read, path);
            }
            return;
        }
        const auto changes = device_changes(with.files);
        auto read = shard->read();
        BOOST_CHECK_EQUAL(device_changes(with.files), changes);
        if (!read) {
            refused = read.error().code();
            return;
        }
        const auto found = std::move(*read);
        BOOST_CHECK(found->report().verdict == journal_verdict::sound);
        BOOST_CHECK(
          std::ranges::equal(
            found->state().dirty, std::array{std::uint32_t{3}}));
        shard->done(found->close());
        found->release();
    };
    simulate([&](const simulated& with) { run(with, true); }).get();
    for (std::uint32_t file = 0; file != 4; ++file) {
        fixture::environment_options options{.long_run = true};
        options.faults.push_back(
          fixture::take(
            simulation::fault_rule::make(
              fixture::take(simulation::fault_rule_id::make(1)),
              point::file_read,
              runtime::fault_object_key::from_u64(objects[file]),
              fixture::take(runtime::fault_occurrence::make(before[file] + 1)),
              fixture::take(
                runtime::fault_occurrence::make(before[file] + 1'000'000)),
              simulation::fault_selector::bounded_range(),
              fixture::take(
                runtime::fault_decision::make_file_failure(
                  runtime::fault_action::file_failure_before_effect,
                  runtime::file_failure_detail::device_io,
                  byte_count{})))));
        simulate(
          [&](const simulated& with) { run(with, false); }, std::move(options))
          .get();
        BOOST_CHECK(
          refused
          == (file == 3 ? std::nullopt : std::optional{errc::io_failure}));
    }
}

// Two files of one incarnation: a file was copied beside the journal, and which
// of them it wrote last nothing says.
SEASTAR_TEST_CASE(journal_beside_a_copy_of_its_own_file) {
    return simulate([](const simulated& with) {
        auto shard = with.journal(short_files(), all_files());
        auto log = made(*shard, 0);
        fill(*log);
        const auto older = shard->bytes(0, 0, 1_MiB);
        fill(*log);
        end(*shard);
        shard->lay(2, older);
        const auto told = judged(with, *shard);
        BOOST_CHECK_MESSAGE(
          told.verdict == journal_verdict::lost, rendered(told));
        BOOST_REQUIRE_EQUAL(told.damage.size(), 1U);
        BOOST_CHECK(told.damage[0].kind == journal_damage_kind::copied_file);
        BOOST_CHECK(told.damage[0].file == 2U);
    });
}

// The header of one file over that of another, as a write leaves it that went
// to the wrong place, is damage to that other one alone: a start goes on with
// what it can do without, and refuses where it refuses a header that does not
// read.
SEASTAR_TEST_CASE(journal_with_a_header_over_another) {
    return simulate([](const simulated& with) {
        auto shard = with.journal(short_files(5), all_files(4));
        auto rests = made(*shard, 1);
        auto log = made(*shard, 0);
        for (int files = 0; files != 2; ++files) {
            fill(*log);
            fill_file(*shard, *log);
        }
        fill(*log);
        cut_off(*shard);
        BOOST_REQUIRE_EQUAL(judged(with, *shard).files.size(), 3U);
        const auto verdict = [&](
                               std::uint32_t file, const std::string& header) {
            const auto was = shard->bytes(file, 0, header.size());
            shard->put(file, 0, header);
            const auto told = judged(with, *shard);
            shard->put(file, 0, was);
            return std::pair{told.verdict, told.files.size()};
        };
        const auto torn = std::string(unit, 'x');
        std::uint32_t served = 0;
        for (std::uint32_t from = 0; from != 3; ++from)
            for (std::uint32_t to = 0; to != 5; ++to) {
                if (from == to) continue;
                const auto told = verdict(to, shard->bytes(from, 0, unit));
                BOOST_CHECK_MESSAGE(
                  told == verdict(to, torn), from << " over " << to);
                served += told.first == journal_verdict::sound ? 1 : 0;
            }
        // Over each file but the head.
        BOOST_CHECK_EQUAL(served, 10U);

        // Where nothing behind the file's own header reads either, nothing
        // says whose that is, and least of all a copy that is whole.
        const auto whole = shard->bytes(2, 0, 1_MiB);
        for (std::uint64_t at = unit; at != 1_MiB; at += unit)
            if (whole.find_first_not_of('\0', at) < at + unit)
                shard->put(2, at, torn);
        for (const auto& copy : {whole.substr(0, unit), whole}) {
            shard->put(3, 0, copy);
            const auto told = judged(with, *shard);
            BOOST_CHECK(told.verdict == journal_verdict::lost);
            BOOST_REQUIRE_EQUAL(told.damage.size(), 1U);
            BOOST_CHECK(
              told.damage[0].kind == journal_damage_kind::copied_file);
        }
    });
}

// More places are damaged than a report lists, in a file whose entries a
// snapshot holds: they are counted, and the journal is sound.
SEASTAR_TEST_CASE(journal_with_more_damage_than_is_listed) {
    return simulate([](const simulated& with) {
        auto config = short_files();
        config.file_bytes = byte_count{10_MiB};
        auto shard = with.journal(config, all_files());
        auto rests = made(*shard, 1);
        rests->append_in(2, {1});
        auto log = made(*shard, 0);
        std::vector<std::uint64_t> places;
        for (unsigned i = 0; i != 2200; ++i)
            fill(*log, 100);
        // One write in two, or they were one damaged place.
        for (const auto& write : shard->scan(0))
            if (
              entries_of_group(0)(write.front())
              && write.front().position / unit % 2 == 0)
                places.push_back(write.front().position);
        fill_file(*shard, *log);
        log->snapshot(log->model.last() - 1);
        log->compact(log->model.last() - 1);
        cut_off(*shard);
        BOOST_REQUIRE_GT(places.size(), 1050U);
        for (const auto at : places)
            flip(with, shard->path(0), at + 150);
        const auto told = judged(with, *shard);
        BOOST_CHECK_MESSAGE(
          told.verdict == journal_verdict::sound, rendered(told));
        BOOST_CHECK_EQUAL(told.damages, places.size());
        BOOST_CHECK(!told.damage.empty());
        BOOST_CHECK_LT(told.damage.size(), places.size());
    });
}

// What is no journal of this shard's, or not one that this build reads, is
// never written over.
SEASTAR_TEST_CASE(journal_of_another_kind) {
    return simulate([](const simulated& with) {
        auto shard = with.journal(short_files(6), all_files());
        twin log{*shard, 200};
        log.create_in({1, 1, 7});
        end(*shard);
        // One of another shard's among this shard's, in the place of a free
        // one: it is not this journal's to write over, nor to remove when it is
        // asked for fewer.
        {
            fake_shard other{
              with.files,
              with.root,
              with.owner_of(1),
              with.manager,
              with.deadlines,
              with.drive,
              short_files(),
              {.free_files = 1, .number = 1}};
            end(other);
            shard->lay(5, other.bytes(0, 0, 1_MiB));
            for (const std::uint32_t free : {3U, 5U}) {
                shard->options.free_files = free;
                const auto told = judged(with, *shard);
                BOOST_CHECK_MESSAGE(
                  told.verdict == journal_verdict::lost, rendered(told));
                BOOST_REQUIRE(!told.damage.empty());
                BOOST_CHECK(
                  told.damage[0].kind == journal_damage_kind::foreign_file);
                BOOST_CHECK(told.damage[0].file == 5U);
            }
            shard->options.free_files = 3;
            must(shard->done(with.files.remove_file(shard->path(5))));
        }
        // All of them.
        {
            auto from = shard->names();
            auto how = shard->reading();
            how.owner = with.owner_of(1);
            const auto found = must(shard->read_as(from, how));
            BOOST_CHECK(found->report().verdict == journal_verdict::lost);
            shard->done(found->close());
        }
        // A ring with no vnode 200.
        {
            auto from = shard->names();
            auto how = shard->reading();
            how.config.ring_size = 128;
            const auto found = must(shard->read_as(from, how));
            BOOST_CHECK(found->report().verdict == journal_verdict::other_ring);
            BOOST_CHECK(found->report().outside_ring == vnode(200));
            shard->done(found->close());
        }
        // Terms that are the numbers of starts: there was no seventh.
        {
            auto from = shard->names();
            auto how = shard->reading();
            how.terms_are_numbers = true;
            const auto found = must(shard->read_as(from, how));
            BOOST_CHECK(found->report().verdict == journal_verdict::lost);
            shard->done(found->close());
        }
        // A record of a newer build's, behind the last one.
        const auto at = shard->scan(0).back().front().position + unit;
        shard->put(
          0,
          at,
          codec::testing::envelope_fixture::make_envelope(
            std::string(unit - 32, 'x'), {}, 12, 2, 2));
        auto from = shard->names();
        const auto found = shard->read(from);
        BOOST_REQUIRE(!found.has_value());
        BOOST_CHECK(found.error().code() == errc::unsupported_format);
        from.release();
        shard->put(0, at, std::string(unit, '\0'));
        // No file was ever begun.
        shard->put(0, 0, std::string(unit, '\0'));
        BOOST_CHECK(judged(with, *shard).verdict == journal_verdict::unmade);
    });
}

// Records whose sums hold and that contradict what stands before them: no
// journal wrote them, and none goes on from them.
SEASTAR_TEST_CASE(journal_of_records_no_journal_writes) {
    return simulate([](const simulated& with) {
        auto shard = with.journal(short_files(), all_files());
        twin log{*shard, 1};
        log.create_in({1, 1, 1, 1, 1, 1});
        log.snapshot(3);
        log.compact(3);
        end(*shard);
        const auto writes = shard->scan(0);
        const auto at = writes.back().front().position + unit;
        const auto state = *log.model.state();
        const auto id = vnode(1);
        auto older = state;
        older.term = log_term{2};
        auto other = state;
        other.replica = voter(9).replica;
        other.vote.reset();
        auto beyond = state;
        beyond.commit = log_index{7};
        const auto marked = [&](std::uint64_t index, entry_chain chain) {
            return snapshot_marker{
              id,
              snapshot_marker_kind::taken,
              reference(index, 1),
              chain,
              voters({7})};
        };
        const entry_chain wrong{codec::content_digest{{1, 2, 3}}};
        const group_summary again{
          .group = vnode(2),
          .state = other,
          .first_index = log_index{1},
          .last_index = log_index{},
          .last_term = {},
          .last_chain = empty_chain,
          .prior_term = {},
          .prior_chain = empty_chain,
          .snapshot = std::nullopt,
          .configuration = std::nullopt};
        const auto lost = journal_verdict::lost;
        const auto sound = journal_verdict::sound;
        struct crafted final {
            const char* name;
            std::vector<journal_fixed_record> records;
            journal_verdict verdict;
        };
        std::vector<crafted> cases;
        const auto add = [&](
                           const char* name,
                           journal_fixed_record record,
                           journal_verdict verdict) {
            cases.push_back({name, {}, verdict});
            cases.back().records.push_back(std::move(record));
        };
        add("a hard state again", hard_state_record{id, state}, sound);
        add("a term that goes back", hard_state_record{id, older}, lost);
        add("another replica's hard state", hard_state_record{id, other}, lost);
        add("a commit past the log", hard_state_record{id, beyond}, lost);
        add(
          "a compaction past the log",
          group_compaction{id, log_index{7}, log_term{1}, wrong},
          lost);
        add(
          "a compaction below the first index",
          group_compaction{id, log_index{3}, log_term{1}, log.model.chain(3)},
          lost);
        add(
          "a compaction with another chain",
          group_compaction{id, log_index{5}, log_term{1}, wrong},
          lost);
        add(
          "a compaction to the end that is not the log's",
          group_compaction{id, log_index{6}, log_term{1}, wrong},
          lost);
        add("a snapshot", marked(5, log.model.chain(5)), sound);
        add("a snapshot no newer", marked(3, log.model.chain(3)), lost);
        add("a snapshot past the log", marked(7, wrong), lost);
        add("a snapshot of another log", marked(5, wrong), lost);
        add(
          "a snapshot at the last index of all",
          snapshot_marker{
            id,
            snapshot_marker_kind::installed,
            reference(~std::uint64_t{0}, 1),
            wrong,
            voters({7})},
          lost);
        add("a group that is not there", group_clean{vnode(3)}, lost);
        add("a group that leaves", group_clean{id}, sound);
        const auto was = shard->bytes(0, at, 4 * unit);
        for (const auto& one : cases) {
            shard->put_records(0, at, one.records, at);
            const auto told = judged(with, *shard);
            BOOST_CHECK_MESSAGE(
              told.verdict == one.verdict, one.name << ": " << rendered(told));
            shard->put(0, at, was);
        }
        // A summary outside a file's first write ends its content.
        BOOST_CHECK_THROW(
          shard->put_records(0, at, {again}, at), std::runtime_error);
        shard->put(0, at, was);
    });
}

// A bit in a summary of the oldest file loses nothing: what the group's entries
// go on from is told by the head, and the chain says whose they are.
SEASTAR_TEST_CASE(journal_loses_nothing_with_a_summary) {
    return simulate([](const simulated& with) {
        auto shard = with.journal(short_files(5), all_files(4));
        auto rests = made(*shard, 1), log = made(*shard, 0);
        const auto release = [&] {
            const auto last = log->model.last();
            log->snapshot_laid(last - 1);
            log->compact(last - 1);
        };
        fill_file(*shard, *log);
        rests->append_in(2, {1, 1});
        rests->append_in(4, {1});
        rests->snapshot_laid(1);
        rests->compact(1);
        release();
        fill_file(*shard, *log);
        release();
        rests->append_in(5, {1});
        end(*shard);
        const auto before = judged(with, *shard);
        BOOST_REQUIRE(before.verdict == journal_verdict::sound);
        BOOST_REQUIRE_EQUAL(before.files.size(), 2U);
        BOOST_REQUIRE_EQUAL(before.files.front().sequence, 2U);
        const auto oldest = shard->scan(1);
        std::uint64_t applied = 0;
        auto apply = shard->replaying(
          [&](const group_log& of, log_index from, journal_entries& held)
            -> seastar::future<runtime::result<void>> {
              if (of.id() == vnode(1))
                  applied += held.last_index().value() - from.value() + 1;
              co_return runtime::result<void>{};
          });
        const auto was = shard->bytes(1, 0, unit);
        for (const std::size_t nth : {0U, 1U})
            for (const bool zeroed : {false, true}) {
                const auto at
                  = find(oldest, of_kind<group_summary>(), nth).position + 150;
                // The first sector is the header's.
                if (zeroed && at < 512) continue;
                if (zeroed)
                    shard->put(1, at / 512 * 512, std::string(512, '\0'));
                else
                    shard->flip(1, at);
                applied = 0;
                for (auto* with_apply :
                     {static_cast<journal_replay*>(nullptr), &apply}) {
                    const auto told = judged(with, *shard, with_apply);
                    BOOST_CHECK_MESSAGE(
                      told.verdict == journal_verdict::sound, rendered(told));
                    BOOST_CHECK_GE(told.damages, 1U);
                }
                BOOST_CHECK_EQUAL(applied, 4U);
                shard->put(1, 0, was);
            }
        // Entries that it needs are another matter, and the damage is all there
        // is to tell: the file before this one was given back.
        const auto needed = find(oldest, entries_of_group(1)).position + 150;
        shard->flip(1, needed);
        const auto told = judged(with, *shard);
        BOOST_CHECK(told.verdict == journal_verdict::lost);
        BOOST_REQUIRE_EQUAL(told.damage.size(), 1U);
        BOOST_CHECK(told.damage[0].kind == journal_damage_kind::record);
        shard->flip(1, needed);
        shard->flip(
          1, find(oldest, of_kind<group_summary>(), 1).position + 150);
        shard->open();
        for (auto* one : {rests.get(), log.get()}) {
            one->rejoin();
            one->reading(true);
            one->check();
        }
        must(shard->close());
    });
}

// Damage that is counted and passed over: every entry is served, and the
// journal goes on.
SEASTAR_TEST_CASE(journal_serves_behind_counted_damage) {
    for (unsigned which = 0; which != 5; ++which)
        co_await simulate([which](const simulated& with) {
            auto shard = with.journal(short_files(5), all_files(4));
            auto rests = made(*shard, 1), goes_on = made(*shard, 0);
            rests->append_in(2, {1, 1});
            fill(*goes_on);
            fill_file(*shard, *goes_on);
            fill(*goes_on);
            goes_on->snapshot(goes_on->model.last() - 1);
            goes_on->compact(goes_on->model.last() - 1);
            fill_file(*shard, *goes_on);
            rests->append_in(4, {1});
            rests->append_in(5, {1});
            end(*shard);
            const auto oldest = shard->scan(0), middle = shard->scan(1);
            const std::array<std::pair<std::uint32_t, std::uint64_t>, 5> places{
              {{0, find(oldest, entries_of_group(0), 1).position + 20'000},
               {0, find(oldest, of_kind<journal_seal>()).position + 100},
               {1, find(middle, of_kind<group_summary>(), 1).position + 150},
               {1, find(middle, of_kind<snapshot_marker>()).position + 150},
               {1, find(middle, of_kind<journal_seal>()).position + 100}}};
            shard->flip(places[which].first, places[which].second);
            const auto told = judged(with, *shard);
            BOOST_REQUIRE_MESSAGE(
              told.verdict == journal_verdict::sound, rendered(told));
            BOOST_CHECK_EQUAL(told.damages, 1U);
            shard->open();
            for (auto* one : {rests.get(), goes_on.get()}) {
                one->rejoin();
                one->reading(true);
                one->check();
                one->append_in(one->model.last() + 1, {1});
            }
            end(*shard);
            const auto after = judged(with, *shard);
            BOOST_CHECK_MESSAGE(
              after.verdict == journal_verdict::sound, rendered(after));
            // The start wrote the last seal again.
            BOOST_CHECK_EQUAL(after.damages, which == 4 ? 0U : 1U);
        });
}

// What the records behind damage in the head prove of it, each a write that
// says how much was durable when it was made: damage below that was reported.
SEASTAR_TEST_CASE(journal_proves_its_head) {
    return simulate([](const simulated& with) {
        auto shard = with.journal(short_files(), all_files());
        auto log = made(*shard, 0);
        end(*shard);
        const auto writes = shard->scan(0);
        const auto& last = writes.back().front();
        const auto base = last.position + unit;
        const hard_state_record state{vnode(0), *log->model.state()};
        // A record at `at` behind the content, and what it certifies there.
        const auto record = [&](
                              std::uint64_t at,
                              std::uint64_t certified,
                              bool ends_write = true,
                              bool stale = false) {
            bytes::fragmented_buffer_builder out;
            must(append_journal_record(
              out,
              state,
              {with.owner,
               stale ? numbered<journal_incarnation_id>(77) : last.use,
               shard->config.alignment,
               shard->config.ring_size},
              runtime::file_position{base + at},
              {.ends_write = ends_write,
               .certified_end = runtime::file_position{base + certified}},
              codec::limits::defaults()));
            return text_of(out.finish().value());
        };
        const auto stale = [&](std::uint64_t at, std::uint64_t certified) {
            return record(at, certified, true, true);
        };
        const auto next = record(0, 0, false).size();
        const auto flipped = [](std::string of, std::size_t at = 100) {
            of[at] ^= 1;
            return of;
        };
        struct proof_case final {
            const char* name;
            std::string tail;
            std::uint64_t content_end;
            bool lost;
        };
        const std::array cases{
          proof_case{
            "one damaged record, nothing after it",
            flipped(record(0, 0)),
            0,
            false},
          proof_case{
            "damage that hides its own length",
            flipped(record(0, 0), 13),
            0,
            false},
          proof_case{
            "two damaged records",
            flipped(record(0, 0)) + flipped(record(unit, 0)),
            0,
            false},
          proof_case{
            "the stamp that would prove it is damaged too",
            flipped(record(0, 0)) + flipped(record(unit, unit)),
            0,
            false},
          proof_case{
            "a later write proves it",
            flipped(record(0, 0)) + record(unit, unit),
            0,
            true},
          proof_case{
            "the rest of its write, then a later one that proves it",
            flipped(record(0, 0, false)) + record(next, 0) + record(unit, unit),
            0,
            true},
          proof_case{
            "the rest of its write cannot prove it, and the next is damaged",
            flipped(record(0, 0, false)) + record(next, 0)
              + flipped(record(unit, unit)),
            0,
            false},
          proof_case{
            "proof after damage in its own block",
            flipped(record(0, 0)) + flipped(record(unit, unit, false))
              + record(unit + next, unit),
            0,
            true},
          proof_case{
            "proof two blocks on",
            flipped(record(0, 0)) + flipped(record(unit, unit, false))
              + flipped(record(unit + next, unit)) + record(2 * unit, 2 * unit),
            0,
            true},
          proof_case{
            "a stamp that reaches only where the damage begins",
            record(0, 0) + flipped(record(unit, unit)) + record(2 * unit, unit),
            unit,
            false},
          proof_case{
            "a record of another use in its place", stale(0, 0), 0, false},
          proof_case{
            "a record of another use, then proof",
            stale(0, 0) + record(unit, unit),
            0,
            true},
          proof_case{
            "another use's stamp proves nothing",
            stale(0, 0) + stale(unit, unit),
            0,
            false}};
        for (const auto& one : cases) {
            shard->put(0, base, one.tail);
            const auto told = judged(with, *shard);
            BOOST_CHECK_MESSAGE(
              told.verdict
                == (one.lost ? journal_verdict::lost : journal_verdict::sound),
              one.name << ": " << rendered(told));
            BOOST_CHECK_MESSAGE(
              told.files.back().content_end.value() == base + one.content_end,
              one.name << ": " << rendered(told));
            BOOST_CHECK_EQUAL(told.damages, one.lost ? 1U : 0U);
            shard->put(0, base, std::string(4 * unit, '\0'));
        }
    });
}

// Intact records of one group, or of two, each in the other's place.
SEASTAR_TEST_CASE(journal_of_records_that_changed_places) {
    return simulate([](const simulated& with) {
        auto shard = with.journal(short_files(), all_files());
        auto one = made(*shard, 1), other = made(*shard, 0);
        one->append_in(2, {1});
        one->append_in(3, {1});
        other->append_in(2, {1});
        fill_file(*shard, *other);
        end(*shard);
        const auto writes = shard->scan(0);
        const auto first = find(writes, entries_of_group(1), 1).position;
        for (const auto second :
             {find(writes, entries_of_group(1), 2).position,
              find(writes, entries_of_group(0), 1).position}) {
            const auto a = shard->bytes(0, first, unit),
                       b = shard->bytes(0, second, unit);
            shard->put(0, first, b);
            shard->put(0, second, a);
            const auto told = judged(with, *shard);
            BOOST_CHECK_MESSAGE(
              told.verdict == journal_verdict::lost, rendered(told));
            shard->put(0, first, a);
            shard->put(0, second, b);
        }
        BOOST_CHECK(judged(with, *shard).verdict == journal_verdict::sound);
    });
}

// The last record's sound head says that it is longer than its file.
SEASTAR_TEST_CASE(journal_of_a_length_past_its_file) {
    return simulate([](const simulated& with) {
        auto shard = with.journal(short_files(), all_files());
        auto log = made(*shard, 0);
        log->append_in(2, {1, 1});
        const auto before = log->model;
        log->append_in(4, {1});
        cut_off(*shard);
        const auto at = shard->scan(0).back().front().position;
        auto bytes = shard->bytes(0, at, unit);
        namespace envelope = codec::testing::envelope_fixture;
        envelope::put_u32(bytes, 12, 1U << 20U);
        envelope::repair_header_crc(bytes);
        shard->put(0, at, bytes);
        const auto told = judged(with, *shard);
        BOOST_CHECK_MESSAGE(
          told.verdict == journal_verdict::sound, rendered(told));
        BOOST_CHECK(told.tail == journal_tail::damaged);
        BOOST_CHECK_EQUAL(told.files.back().content_end.value(), at);
        shard->open();
        BOOST_CHECK_EQUAL(
          difference(*shard, must(shard->log->group(vnode(0))), before), "");
        must(shard->close());
    });
}

// A journal that was begun and whose head does not say so is damaged, and never
// one that was not made.
SEASTAR_TEST_CASE(journal_without_a_head) {
    return simulate([](const simulated& with) {
        auto shard = with.journal(short_files(), all_files());
        auto log = made(*shard, 0);
        fill_file(*shard, *log);
        const auto last = log->model.last();
        log->snapshot(last);
        log->compact(last);
        idle(with, *shard, 3);
        end(*shard);
        BOOST_REQUIRE_EQUAL(judged(with, *shard).files.size(), 1U);
        const auto head = shard->scan(1);
        // Its header, and what the rest of its first write says.
        for (const auto& [at, sequence] :
             {std::pair{std::uint64_t{200}, std::uint64_t{0}},
              std::pair{
                find(head, of_kind<group_summary>()).position + 150,
                std::uint64_t{2}}}) {
            shard->flip(1, at);
            const auto told = judged(with, *shard);
            BOOST_CHECK_MESSAGE(
              told.verdict == journal_verdict::lost, rendered(told));
            BOOST_REQUIRE_EQUAL(told.damage.size(), 1U);
            BOOST_CHECK(told.damage[0].kind == journal_damage_kind::file_begin);
            BOOST_CHECK(told.damage[0].file == 1U);
            BOOST_CHECK_EQUAL(told.damage[0].sequence, sequence);
            shard->flip(1, at);
        }
    });
}

// Entries met before the ones that replaced them, whose own base is in no file
// any more.
SEASTAR_TEST_CASE(journal_old_entries_before_their_base) {
    return simulate([](const simulated& with) {
        auto shard = with.journal(short_files(), all_files());
        auto log = std::make_unique<twin>(*shard, 1);
        log->reading(false);
        log->create(2, {configured(1, voters({7}))});
        auto other = made(*shard, 0);
        log->append_in(2, {1});
        fill_file(*shard, *other);
        log->append_in(3, {1});
        other->snapshot(other->model.last());
        other->compact(other->model.last());
        log->append_in(2, {2});
        log->append_in(3, {2, 2});
        log->snapshot(2);
        log->compact(2);
        idle(with, *shard, 3);
        end(*shard);
        const auto told = judged(with, *shard);
        BOOST_CHECK_MESSAGE(
          told.verdict == journal_verdict::sound, rendered(told));
        BOOST_REQUIRE_EQUAL(told.files.size(), 1U);
        shard->open();
        log->rejoin();
        log->reading(true);
        log->check();
        BOOST_CHECK(*log->group->term(log_index{2}) == log_term{2});
        must(shard->close());
    });
}

// A group that left and came again, three times over as many files.
SEASTAR_TEST_CASE(journal_group_that_comes_and_goes) {
    return simulate([](const simulated& with) {
        auto shard = with.journal(short_files(6), all_files(5));
        auto other = made(*shard, 0);
        group_log_ptr group;
        for (std::uint8_t round = 0; round != 3; ++round) {
            if (group) {
                // Its log once more from its first entry on, behind what the
                // file it is in says of it.
                staged_batch again;
                again.append(
                  group,
                  log_index{1},
                  {configured(
                    1, voters({static_cast<std::uint8_t>(7 + round)}))});
                must(shard->write(again));
                staged_batch gone;
                gone.batch.clean(group);
                must(shard->write(gone));
            }
            group = shard->create(1, 8 + round);
            staged_batch more;
            more.append(
              group,
              log_index{2},
              {command(1, round), command(1, 10U + round)});
            must(shard->write(more));
            fill_file(*shard, *other);
        }
        const auto chain = group->last_chain();
        group.release();
        end(*shard);
        std::vector<std::uint64_t> applied;
        auto apply = shard->replaying(
          [&](const group_log& of, log_index from, journal_entries& held)
            -> seastar::future<runtime::result<void>> {
              if (of.id() == vnode(1))
                  for (auto i = from.value(); i <= held.last_index().value();
                       ++i)
                      applied.push_back(i);
              co_return runtime::result<void>{};
          });
        const auto whole = judged(with, *shard, &apply);
        BOOST_CHECK_MESSAGE(
          whole.verdict == journal_verdict::sound, rendered(whole));
        BOOST_CHECK((applied == std::vector<std::uint64_t>{1, 2, 3}));
        // What says that it came again is damaged: its entries are its own.
        shard->flip(
          2, find(shard->scan(2), of_kind<hard_state_record>()).position + 100);
        applied.clear();
        const auto told = judged(with, *shard, &apply);
        BOOST_CHECK_MESSAGE(
          told.verdict == journal_verdict::sound, rendered(told));
        BOOST_CHECK_EQUAL(told.damages, 1U);
        BOOST_CHECK((applied == std::vector<std::uint64_t>{1, 2, 3}));
        shard->open();
        const auto found = must(shard->log->group(vnode(1)));
        BOOST_CHECK(found->last_chain() == chain);
        BOOST_CHECK(found->state()->replica == voter(10).replica);
        must(shard->close());
    });
}

// A log written again and shorter than what was applied of it.
SEASTAR_TEST_CASE(journal_ends_below_what_was_applied) {
    return simulate([](const simulated& with) {
        auto shard = with.journal(short_files(), all_files());
        auto log = made(*shard, 0);
        log->append_in(2, {1, 1, 1});
        const std::vector again{log->model.entry(2), log->model.entry(3)};
        log->append(2, again);
        end(*shard);
        auto apply = shard->replaying(
          [](const group_log&, log_index, journal_entries&)
            -> seastar::future<runtime::result<void>> {
              co_return runtime::result<void>{};
          });
        BOOST_CHECK(judged(with, *shard).verdict == journal_verdict::sound);
        BOOST_CHECK(
          judged(with, *shard, &apply).verdict == journal_verdict::lost);
    });
}

// Files that every group's log is past, still there because the process died
// before they were given back, are not read through.
SEASTAR_TEST_CASE(journal_reads_no_file_that_nobody_needs) {
    return simulate([](const simulated& with) {
        auto shard = with.journal(short_files(), all_files());
        auto log = made(*shard, 0);
        fill_file(*shard, *log);
        fill_file(*shard, *log);
        const std::array was{
          shard->bytes(0, 0, 1_MiB), shard->bytes(1, 0, 1_MiB)};
        log->snapshot(log->model.last());
        log->compact(log->model.last());
        end(*shard);
        shard->put(0, 0, was[0]);
        shard->put(1, 0, was[1]);
        const auto count = [&](std::uint32_t file) {
            return with.occurrences(point::file_read, shard->path(file));
        };
        const std::array before{count(0), count(1)};
        const auto told = judged(with, *shard);
        BOOST_CHECK_MESSAGE(
          told.verdict == journal_verdict::sound, rendered(told));
        BOOST_CHECK_EQUAL(told.files.size(), 3U);
        // Its first block, and the seal of the one before the head.
        BOOST_CHECK_LE(count(0) - before[0], 1U);
        BOOST_CHECK_LE(count(1) - before[1], 2U);
        shard->open();
        log->rejoin();
        log->check();
        must(shard->close());
    });
}

// A seal of the next file's sequence that names another header is not the one
// that was written.
SEASTAR_TEST_CASE(journal_seal_of_another_file) {
    return simulate([](const simulated& with) {
        auto shard = with.journal(short_files(), all_files());
        auto log = made(*shard, 0);
        fill_file(*shard, *log);
        fill(*log);
        end(*shard);
        const auto writes = shard->scan(0);
        const auto at = find(writes, of_kind<journal_seal>()).position;
        const journal_seal other{
          .successor_sequence = 2,
          .successor_header = codec::immutable_object_digest{
            codec::content_digest{{9}}}};
        static_cast<void>(shard->put_records(0, at, {other}, unit));
        const auto told = judged(with, *shard);
        BOOST_CHECK(told.verdict == journal_verdict::sound);
        BOOST_REQUIRE_EQUAL(told.damage.size(), 1U);
        BOOST_CHECK(told.damage[0].kind == journal_damage_kind::seal);
        BOOST_CHECK_EQUAL(told.damage[0].position.value(), at);
        shard->open();
        end(*shard);
        BOOST_CHECK_EQUAL(judged(with, *shard).damages, 0U);
    });
}

// Histories that do not fit what the budget holds for them are refused, and not
// taken for damage.
SEASTAR_TEST_CASE(journal_larger_than_its_budget) {
    return simulate([](const simulated& with) {
        auto shard = with.journal(short_files(), all_files());
        auto log = made(*shard, 0);
        for (std::uint64_t at = 2; at != 40; ++at)
            log->append_in(at, {1});
        end(*shard);
        auto from = shard->names();
        auto how = shard->reading();
        how.config.history_bytes = byte_count{2048};
        const auto found = shard->read_as(from, how);
        BOOST_REQUIRE(!found.has_value());
        BOOST_CHECK(found.error().code() == errc::resource_exhausted);
        // Refused for what it is given, not for an allocation that failed.
        BOOST_CHECK(
          found.error().operation() == runtime::operation_kind::resource);
    });
}

// A sound header that says that the file before it ended past where its records
// may: the read does not follow it there.
SEASTAR_TEST_CASE(journal_of_an_end_past_a_file) {
    return simulate([](const simulated& with) {
        auto shard = with.journal(short_files(), all_files());
        auto log = made(*shard, 0);
        fill_file(*shard, *log);
        end(*shard);
        const auto writes = shard->scan(1, 1);
        const auto& was = writes.front().front();
        auto header = std::get<journal_file_header>(was.value);
        header.predecessor->sealed_end = runtime::file_position{2_MiB};
        bytes::fragmented_buffer_builder out;
        must(append_journal_record(
          out,
          header,
          {with.owner,
           was.use,
           shard->config.alignment,
           shard->config.ring_size},
          runtime::file_position{},
          was.stamps,
          codec::limits::defaults()));
        shard->put(1, 0, text_of(out.finish().value()));
        const auto told = judged(with, *shard);
        BOOST_CHECK_MESSAGE(
          told.verdict == journal_verdict::lost, rendered(told));
    });
}
