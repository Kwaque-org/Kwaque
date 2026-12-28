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
#include "src/simulation/fake_file.h"
#include "src/simulation/fault_schedule.h"
#include "src/simulation/tests/journal_simulation.h"
#include "src/simulation/tests/local_store_fixture.h"

#include <seastar/core/coroutine.hh>
#include <seastar/core/thread.hh>
#include <seastar/testing/test_case.hh>

#include <boost/test/unit_test.hpp>

#include <algorithm>
#include <array>
#include <cstdint>
#include <map>
#include <memory>
#include <optional>
#include <string>
#include <utility>
#include <variant>
#include <vector>

// What a start leaves and what a crash in it does: everything that was reported
// is there, however often the power goes.
namespace {
using namespace kwaque;
using namespace kwaque::raft;
using namespace kwaque::raft::testing;
using namespace kwaque::raft::testing::journal_simulation;
namespace contract = kwaque::raft::testing::journal_contract;
using point = runtime::builtin_fault_point;
} // namespace

// The rest of a first write whose first block never came: the file is zeroed
// before it is used.
SEASTAR_TEST_CASE(journal_zeroes_what_a_first_write_left) {
    return simulate([](const simulated& with) {
        auto shard = with.journal(short_files(), all_files());
        auto log = made(*shard, 0);
        end(*shard);
        shard->put(2, unit, std::string(unit, 'x'));
        BOOST_CHECK(judged(with, *shard).verdict == journal_verdict::sound);
        shard->open();
        BOOST_CHECK(shard->starts_free(1));
        BOOST_CHECK(!shard->starts_free(2));
        while (shard->log->files_free() != 3)
            BOOST_REQUIRE(with.drive.step().get());
        BOOST_CHECK(
          shard->bytes(2, 0, 1_MiB).find_first_not_of('\0')
          == std::string::npos);
        must(shard->close());
    });
}

// A write that a crash cut short, in every part of its sectors: the start goes
// on, keeps every write before it, and tells it from a write that was whole.
SEASTAR_TEST_CASE(journal_torn_last_write) {
    return simulate([](const simulated& with) {
        auto shard = with.journal(short_files(), all_files());
        auto log = made(*shard, 0);
        log->append_in(2, {1, 1});
        const auto before = log->model;
        log->append(4, {command(1, 77, 3'800)});
        cut_off(*shard);
        const auto writes = shard->scan(0);
        const auto at = writes.back().front().position;
        const auto whole = shard->bytes(0, at, unit);
        for (unsigned kept = 0; kept != 256; ++kept) {
            auto torn = whole;
            for (unsigned sector = 0; sector != 8; ++sector)
                if ((kept & (1U << sector)) == 0)
                    torn.replace(sector * 512, 512, 512, '\0');
            shard->put(0, at, torn);
            const auto told = judged(with, *shard);
            BOOST_REQUIRE(told.verdict == journal_verdict::sound);
            BOOST_REQUIRE_EQUAL(told.damages, 0U);
            const auto expected = kept == 0     ? journal_tail::unwritten
                                  : kept == 255 ? journal_tail::unwritten
                                                : journal_tail::torn;
            BOOST_REQUIRE_MESSAGE(
              told.tail == expected,
              "sectors " << kept << ": " << rendered(told));
            BOOST_REQUIRE_EQUAL(
              told.files.back().content_end.value(),
              kept == 255 ? at + unit : at);
        }
        shard->put(0, at, whole.substr(0, 1024) + std::string(3072, '\0'));
        shard->open();
        const auto group = must(shard->log->group(vnode(0)));
        BOOST_CHECK_EQUAL(difference(*shard, group, before), "");
        // What was left of it is gone, for good.
        BOOST_CHECK(
          shard->bytes(0, at, unit).find_first_not_of('\0')
          == std::string::npos);
        must(shard->close());
    });
}

// A write of two groups whose second record never came is no write: the first
// group's entries in it are not there either.
SEASTAR_TEST_CASE(journal_takes_a_write_whole) {
    return simulate([](const simulated& with) {
        auto shard = with.journal(short_files(), all_files());
        auto one = made(*shard, 0), other = made(*shard, 1);
        staged_batch both;
        both.append(one->group, log_index{2}, {command(1, 1)});
        both.append(other->group, log_index{2}, {command(1, 2)});
        must(shard->write(both));
        cut_off(*shard);
        const auto writes = shard->scan(0);
        const auto& last = writes.back();
        BOOST_REQUIRE_EQUAL(last.size(), 2U);
        BOOST_REQUIRE_EQUAL(last[0].position / unit, last[1].position / unit);
        shard->flip(0, last[1].position + 150);
        const auto told = judged(with, *shard);
        BOOST_CHECK_MESSAGE(
          told.verdict == journal_verdict::sound, rendered(told));
        BOOST_CHECK_EQUAL(
          told.files.back().content_end.value(), last[0].position);
        shard->open();
        one->rejoin();
        one->check();
        other->rejoin();
        other->check();
        must(shard->close());
    });
}

// A write that a dead process left readable and not durable: a start that
// serves it has made it durable, or a later one refuses to go on without it.
SEASTAR_TEST_CASE(journal_reads_what_is_not_durable) {
    using simulation::fake_failed_flush;
    struct flush_case final {
        bool fails;
        fake_failed_flush after;
        // What a start says once the power went too, and whether it has the
        // entry.
        journal_verdict verdict;
        bool there;
    };
    for (const auto one :
         {flush_case{
            false, fake_failed_flush::retain, journal_verdict::sound, true},
          flush_case{
            true, fake_failed_flush::retain, journal_verdict::sound, true},
          // It read back as it was before: nobody was told of it.
          flush_case{
            true, fake_failed_flush::revert, journal_verdict::sound, false},
          flush_case{
            true, fake_failed_flush::forget_file, journal_verdict::lost, false},
          flush_case{
            true,
            fake_failed_flush::forget_device,
            journal_verdict::lost,
            false}}) {
        fixture::environment_options options{.long_run = true};
        options.failed_flush = one.after;
        // Of the file: its making's, then one a start.
        if (one.fails)
            options.faults.push_back(
              fixture::fault_at(
                1,
                point::file_flush,
                std::nullopt,
                4,
                runtime::fault_action::file_failure_before_effect));
        co_await simulate(
          [one](const simulated& with) {
              auto shard = with.journal(short_files(), all_files());
              auto log = made(*shard, 0);
              log->append_in(2, {1, 1});
              end(*shard);
              const auto before = log->model;
              shard->options.synchronous = false;
              shard->open();
              log->rejoin();
              log->append_in(4, {1});
              end(*shard);
              BOOST_REQUIRE_GT(with.volatile_pages(*shard), 0U);
              shard->options.synchronous = true;
              if (one.fails) {
                  shard->try_open();
                  shard->end();
              }
              shard->open();
              const auto served = must(shard->log->group(vnode(0)));
              const auto& expected = one.after == fake_failed_flush::revert
                                       ? before
                                       : log->model;
              BOOST_CHECK_EQUAL(difference(*shard, served, expected), "");
              end(*shard);
              lose_power(with, *shard);
              const auto told = judged(with, *shard);
              BOOST_CHECK_MESSAGE(told.verdict == one.verdict, rendered(told));
              if (one.verdict != journal_verdict::sound) {
                  BOOST_REQUIRE_EQUAL(told.damage.size(), 1U);
                  BOOST_CHECK_EQUAL(
                    told.damage[0].position.value(),
                    told.files.back().content_end.value());
                  return;
              }
              shard->open();
              const auto found = must(shard->log->group(vnode(0)));
              BOOST_CHECK_EQUAL(
                difference(*shard, found, one.there ? log->model : before), "");
              must(shard->close());
          },
          std::move(options));
    }
}

// What a crash left of a write is gone before anything is written there, and a
// second crash does not bring it back behind a shorter write. It is a whole
// record of this use of the file, in its own place, and the write it belonged
// to never was.
SEASTAR_TEST_CASE(journal_residue_never_returns) {
    for (std::uint64_t cut = 1; cut != 10; ++cut) {
        fixture::environment_options options{.long_run = true};
        options.crash = simulation::fake_crash_policy{.data_percent = 50};
        co_await simulate(
          [cut](const simulated& with) {
              auto shard = with.journal(short_files(), all_files());
              auto log = made(*shard, 0), other = made(*shard, 1);
              end(*shard);
              const auto before = shard->bytes(0, 0, 1_MiB);
              // A write of two records, and where the second one begins in it.
              const auto write = [&](std::size_t size) {
                  shard->open();
                  log->rejoin();
                  other->rejoin();
                  staged_batch both;
                  both.append(log->group, log_index{2}, {command(1, 1, size)});
                  both.append(other->group, log_index{2}, {command(1, 2)});
                  must(shard->write(both));
                  cut_off(*shard);
                  const auto writes = shard->scan(0);
                  const auto& last = writes.back();
                  BOOST_REQUIRE_EQUAL(last.size(), 2U);
                  return std::pair{
                    last[0].position, last[1].position - last[0].position};
              };
              const auto [at, length] = write(3000);
              shard->put(0, 0, before);
              BOOST_REQUIRE(
                write(3000 + unit - length) == (std::pair{at, unit}));
              // Its first block never came.
              shard->put(0, at, std::string(unit, '\0'));
              BOOST_REQUIRE(judged(with, *shard).tail == journal_tail::torn);
              with.drive.supply->cut = device_changes(with.files) + cut;
              shard->try_open();
              power_back(with, *shard);
              shard->open();
              log->rejoin();
              log->append_in(2, {1});
              end(*shard);
              lose_power(with, *shard);
              const auto told = judged(with, *shard);
              BOOST_CHECK(told.verdict == journal_verdict::sound);
              BOOST_CHECK(told.tail == journal_tail::unwritten);
              BOOST_CHECK_EQUAL(
                told.files.back().content_end.value(), at + unit);
              BOOST_CHECK(told.tail_end == told.files.back().content_end);
              shard->open();
              for (auto* one : {log.get(), other.get()}) {
                  one->rejoin();
                  one->check();
              }
              must(shard->close());
          },
          std::move(options));
    }
}

// A whole record of an earlier use of the file, at its own position: not of
// this log, whatever its sums say.
SEASTAR_TEST_CASE(journal_ignores_an_earlier_use_of_a_file) {
    return simulate([](const simulated& with) {
        auto shard = with.journal(short_files(), all_files());
        auto log = made(*shard, 0);
        // A record there, and later the file once more, begun and shorter.
        for (unsigned i = 0; i != 8; ++i)
            fill(*log);
        const auto first_use = shard->scan(0);
        const auto& old = first_use.back().front();
        const auto bytes = shard->bytes(0, old.position, old.bytes.value());
        const auto release = [&] {
            const auto last = log->model.last();
            log->snapshot(last - 1);
            log->compact(last - 1);
        };
        while (shard->log->statistics().cuts != 4) {
            const auto cuts = shard->log->statistics().cuts;
            fill(*log);
            if (shard->log->statistics().cuts != cuts) release();
        }
        end(*shard);
        BOOST_REQUIRE_EQUAL(shard->report.files.size(), 1U);
        const auto now = judged(with, *shard);
        BOOST_REQUIRE_EQUAL(now.files.back().number, 0U);
        BOOST_REQUIRE_LT(now.files.back().content_end.value(), old.position);
        shard->put(0, old.position, bytes);
        const auto told = judged(with, *shard);
        BOOST_CHECK(told.verdict == journal_verdict::sound);
        BOOST_CHECK(
          told.files.back().content_end == now.files.back().content_end);
        shard->open();
        log->rejoin();
        log->check();
        must(shard->close());
    });
}

// A cut whose first write was readable and not durable when the process died:
// were the older file's seal written before the new one was flushed, the power
// going between them would leave a sound journal that no start takes.
SEASTAR_TEST_CASE(journal_seals_a_file_once_its_successor_is_durable) {
    for (std::uint64_t cut = 1; cut != 9; ++cut)
        co_await simulate([cut](const simulated& with) {
            auto shard = with.journal(short_files(), all_files());
            auto log = made(*shard, 0);
            end(*shard);
            shard->options.synchronous = false;
            shard->open();
            log->rejoin();
            fill_file(*shard, *log);
            const auto before = log->model;
            cut_off(*shard);
            // Nothing but the first write of the new file was issued.
            const auto oldest = shard->scan(0), head = shard->scan(1);
            const auto& seal = find(oldest, of_kind<journal_seal>());
            shard->put(0, seal.position, std::string(unit, '\0'));
            shard->put(1, head[1].front().position, std::string(65'536, '\0'));
            shard->flush(0);
            shard->options.synchronous = true;
            const auto told = judged(with, *shard);
            BOOST_REQUIRE_MESSAGE(
              told.verdict == journal_verdict::sound, rendered(told));
            BOOST_REQUIRE_EQUAL(told.files.size(), 2U);
            with.drive.supply->cut = device_changes(with.files) + cut;
            shard->try_open();
            power_back(with, *shard);
            shard->open();
            const auto group = must(shard->log->group(vnode(0)));
            BOOST_CHECK_EQUAL(group->last_index().value(), before.last() - 1);
            end(*shard);
            // Entries are reported in the new file from here on, and the seal
            // is what says so when its first block is gone.
            shard->flip(1, 200);
            BOOST_CHECK(judged(with, *shard).verdict == journal_verdict::lost);
        });
}

// A cut that a dead process had written whole, and none of it durable: what a
// start serves of the older file is durable too, its seal with it.
SEASTAR_TEST_CASE(journal_makes_both_files_of_a_cut_durable) {
    return simulate([](const simulated& with) {
        auto shard = with.journal(short_files(), all_files());
        auto log = made(*shard, 0);
        end(*shard);
        shard->options.synchronous = false;
        shard->open();
        log->rejoin();
        fill_file(*shard, *log);
        end(*shard);
        shard->options.synchronous = true;
        shard->open();
        end(*shard);
        lose_power(with, *shard);
        const auto told = judged(with, *shard);
        BOOST_CHECK_MESSAGE(
          told.verdict == journal_verdict::sound, rendered(told));
        BOOST_CHECK_EQUAL(told.damages, 0U);
        find(shard->scan(0), of_kind<journal_seal>());
        shard->open();
        log->rejoin();
        log->check();
        must(shard->close());
    });
}

// Starts that never get to write anything take no block of the log, with no
// file free, and each has a number of its own once it serves.
SEASTAR_TEST_CASE(journal_starts_without_end) {
    fixture::environment_options options{.long_run = true};
    options.crash = simulation::fake_crash_policy{.data_percent = 50};
    return simulate(
      [](const simulated& with) {
          auto shard = with.journal(short_files(), all_files());
          auto log = made(*shard, 0);
          while (shard->log->files_free() != 0)
              fill(*log);
          end(*shard);
          const auto end_before = judged(with, *shard).files.back().content_end;
          std::uint64_t served = shard->report.start_number + 1;
          for (std::uint64_t i = 0; i != 100; ++i) {
              // The power goes in some write of the start, or after it.
              with.drive.supply->cut = device_changes(with.files) + 1 + i % 7;
              shard->try_open();
              if (!with.drive.supply->down) {
                  shard->end();
                  with.drive.supply->cut.reset();
                  lose_power(with, *shard);
              } else {
                  power_back(with, *shard);
              }
              if (i % 10 != 9) continue;
              shard->open();
              BOOST_REQUIRE_GT(shard->log->start_number(), served);
              served = shard->log->start_number();
              log->rejoin();
              log->check();
              BOOST_REQUIRE_EQUAL(shard->log->files_free(), 0U);
              end(*shard);
              lose_power(with, *shard);
              BOOST_REQUIRE(
                judged(with, *shard).files.back().content_end == end_before);
          }
          shard->open();
          must(shard->close());
      },
      std::move(options));
}

// A start's number and the end it proved are in three footers. A crash may
// take the one being written, and damage another; what they said is known.
SEASTAR_TEST_CASE(journal_footers_at_a_crash) {
    for (std::uint64_t cut = 1; cut != 5; ++cut)
        for (std::uint32_t damaged = 0; damaged != 3; ++damaged) {
            fixture::environment_options options{.long_run = true};
            options.crash = simulation::fake_crash_policy{
              .data_percent = 50, .corrupt_percent = 100};
            co_await simulate(
              [cut, damaged](const simulated& with) {
                  auto shard = with.journal(short_files(), all_files());
                  auto log = made(*shard, 0);
                  log->append_in(2, {1, 1});
                  shard->restart();
                  log->rejoin();
                  const auto served = shard->log->start_number();
                  end(*shard);
                  // The flush of the head, then its footers.
                  with.drive.supply->cut = device_changes(with.files) + cut;
                  shard->try_open();
                  power_back(with, *shard);
                  const auto footers = journal_records_end(
                    shard->config.file_bytes, byte_count{unit});
                  shard->flip(0, footers + damaged * unit + 100);
                  auto told = judged(with, *shard);
                  BOOST_CHECK_MESSAGE(
                    told.verdict == journal_verdict::sound, rendered(told));
                  BOOST_CHECK_GE(told.start_number, served);
                  // What a start proved is lost with no doubt about it.
                  const auto last = shard->scan(0).back().front().position;
                  shard->flip(0, last + 150);
                  told = judged(with, *shard);
                  BOOST_CHECK(told.verdict == journal_verdict::lost);
                  shard->flip(0, last + 150);
                  shard->open();
                  BOOST_CHECK_GT(shard->log->start_number(), served);
                  log->rejoin();
                  log->check();
                  must(shard->close());
              },
              std::move(options));
        }
}

// Of three that say different things, the one that says most is written over
// last: a crash in the first leaves what it said.
SEASTAR_TEST_CASE(journal_footers_oldest_first) {
    for (std::uint64_t cut = 1; cut != 5; ++cut)
        for (std::uint32_t newest = 0; newest != 3; ++newest) {
            fixture::environment_options options{.long_run = true};
            options.crash = simulation::fake_crash_policy{
              .data_percent = 50, .corrupt_percent = 100};
            co_await simulate(
              [cut, newest](const simulated& with) {
                  auto shard = with.journal(short_files(), all_files());
                  auto log = made(*shard, 0);
                  log->append_in(2, {1, 1});
                  end(*shard);
                  const auto content = shard->scan(0).back().front().position
                                       + unit;
                  const auto footers = journal_records_end(
                    shard->config.file_bytes, byte_count{unit});
                  shard->put_records(
                    0,
                    footers + newest * unit,
                    {journal_footer{.start_number = 9}},
                    content);
                  with.drive.supply->cut = device_changes(with.files) + cut;
                  shard->try_open();
                  power_back(with, *shard);
                  BOOST_CHECK_GE(judged(with, *shard).start_number, 9U);
                  shard->open();
                  BOOST_CHECK_GT(shard->log->start_number(), 9U);
                  log->rejoin();
                  log->check();
                  must(shard->close());
              },
              std::move(options));
        }
}

SEASTAR_TEST_CASE(journal_footers_that_do_not_read) {
    return simulate([](const simulated& with) {
        auto shard = with.journal(short_files(), all_files());
        auto log = made(*shard, 0);
        end(*shard);
        const auto footers = journal_records_end(
          shard->config.file_bytes, byte_count{unit});
        // One is what a crash leaves; two are damage, and the third still
        // tells.
        shard->flip(0, footers + 100);
        auto told = judged(with, *shard);
        BOOST_CHECK(told.verdict == journal_verdict::sound);
        BOOST_CHECK_EQUAL(told.damages, 0U);
        shard->flip(0, footers + unit + 100);
        told = judged(with, *shard);
        BOOST_CHECK(told.verdict == journal_verdict::sound);
        BOOST_CHECK_EQUAL(told.damages, 1U);
        BOOST_CHECK(told.damage[0].kind == journal_damage_kind::footers);
        BOOST_CHECK_EQUAL(told.start_number, 2U);
        // With none of them the number of the last start is not known, and the
        // next one would give it out again.
        shard->flip(0, footers + 2 * unit + 100);
        told = judged(with, *shard);
        BOOST_CHECK(told.verdict == journal_verdict::lost);
        BOOST_REQUIRE_EQUAL(told.damage.size(), 1U);
        BOOST_CHECK(told.damage[0].kind == journal_damage_kind::footers);
        shard->flip(0, footers + 2 * unit + 100);
        shard->open();
        BOOST_CHECK_EQUAL(shard->log->start_number(), 3U);
        must(shard->close());
    });
}

// Each file that a group needs is read once, and the head twice; an abort at
// any read ends the start with nothing written.
SEASTAR_TEST_CASE(journal_reads_each_file_once) {
    return simulate([](const simulated& with) {
        auto shard = with.journal(short_files(5), all_files(4));
        auto rests = made(*shard, 1);
        auto log = made(*shard, 0);
        fill_file(*shard, *log);
        fill_file(*shard, *log);
        end(*shard);
        std::array<std::uint64_t, 5> before{}, reads{};
        const auto count = [&](std::uint32_t file) {
            return with.occurrences(point::file_read, shard->path(file));
        };
        for (std::uint32_t file = 0; file != 5; ++file)
            before[file] = count(file);
        BOOST_CHECK(judged(with, *shard).verdict == journal_verdict::sound);
        for (std::uint32_t file = 0; file != 5; ++file)
            reads[file] = count(file) - before[file];
        const auto windows = 1_MiB / request_bytes;
        // A file is looked at first by its first
        // block, its first write tells whether the pass begins there, and the
        // block behind its records holds its seal.
        BOOST_CHECK_LE(reads[0], windows + 3);
        BOOST_CHECK_LE(reads[1], windows + 3);
        BOOST_CHECK_LE(reads[2], 2 * windows + 3);
        BOOST_CHECK_LE(reads[3], 2U);
        BOOST_CHECK_LE(reads[4], 2U);
        std::uint64_t all = 0;
        for (const auto of : reads)
            all += of;
        for (std::uint64_t at = 1; at < all; at += 2) {
            const auto changes = device_changes(with.files);
            seastar::abort_source stop;
            const auto reading = with.submitted(fake_submission_kind::read);
            auto from = shard->names();
            auto pending = shard->reading_with(from, stop);
            while (!pending.available()
                   && with.submitted(fake_submission_kind::read) < reading + at)
                BOOST_REQUIRE(with.drive.step().get());
            stop.request_abort();
            const auto stopped = shard->done(std::move(pending));
            if (stopped) {
                shard->done((*stopped)->close());
            } else {
                BOOST_CHECK(stopped.error().code() == errc::aborted);
            }
            from.release();
            BOOST_REQUIRE_EQUAL(device_changes(with.files), changes);
        }
        shard->open();
        must(shard->close());
    });
}

namespace {
// A cut that wrote its new file's first write and nothing else: the older file
// has no seal, and the first block of the batches beside it never came.
void cut_short(fake_shard& shard, twin& log) {
    fill_file(shard, log);
    cut_off(shard);
    const auto left = shard.scan(0), head = shard.scan(1);
    shard.put(
      0, find(left, of_kind<journal_seal>()).position, std::string(unit, '\0'));
    shard.put(1, head[1].front().position, std::string(unit, '\0'));
}
} // namespace

// The first write of a new file, in every part of its sectors.
SEASTAR_TEST_CASE(journal_torn_first_write) {
    co_await simulate([](const simulated& with) {
        auto shard = with.journal(short_files(), all_files());
        auto log = made(*shard, 0), other = made(*shard, 1);
        cut_short(*shard, *log);
        shard->put(1, unit, std::string(1_MiB - unit, '\0'));
        const auto whole = shard->bytes(1, 0, unit);
        for (unsigned kept = 0; kept != 256; ++kept) {
            auto torn = whole;
            for (unsigned sector = 0; sector != 8; ++sector)
                if ((kept & (1U << sector)) == 0)
                    torn.replace(sector * 512, 512, 512, '\0');
            shard->put(1, 0, torn);
            const auto told = judged(with, *shard);
            BOOST_REQUIRE_MESSAGE(
              told.verdict == journal_verdict::sound && told.damages == 0,
              "sectors " << kept << ": " << rendered(told));
            BOOST_REQUIRE_EQUAL(told.files.size(), torn == whole ? 2U : 1U);
        }
    });
    // Without its header, with it alone, and half of it.
    for (const unsigned kept : {0xfeU, 0x01U, 0x0fU})
        co_await simulate([kept](const simulated& with) {
            auto shard = with.journal(short_files(), all_files());
            auto log = made(*shard, 0), other = made(*shard, 1);
            cut_short(*shard, *log);
            shard->put(1, unit, std::string(1_MiB - unit, '\0'));
            for (unsigned sector = 0; sector != 8; ++sector)
                if ((kept & (1U << sector)) == 0)
                    shard->put(1, sector * 512, std::string(512, '\0'));
            const auto last = log->model.last();
            shard->open();
            BOOST_CHECK(!shard->starts_free(1));
            const auto group = must(shard->log->group(vnode(0)));
            BOOST_CHECK_EQUAL(group->last_index().value(), last - 1);
            other->rejoin();
            other->append_in(2, {1});
            while (shard->log->files_free() + shard->log->files_in_use() != 4)
                BOOST_REQUIRE(with.drive.step().get());
            must(shard->close());
        });
}

// The power goes in a start, and again in the next one: at every pair of the
// writes and flushes that they make, the one after them has every entry.
SEASTAR_TEST_CASE(journal_two_crashes_in_its_starts) {
    fixture::environment_options options{.long_run = true};
    options.crash = simulation::fake_crash_policy{.data_percent = 50};
    return simulate(
      [](const simulated& with) {
          auto shard = with.journal(short_files(), all_files());
          auto log = made(*shard, 0);
          cut_short(*shard, *log);
          const auto last = log->model.last() - 1;
          const std::array was{
            shard->bytes(0, 0, 1_MiB), shard->bytes(1, 0, 1_MiB)};
          const auto laid = [&] {
              shard->put(0, 0, was[0]);
              shard->put(1, 0, was[1]);
          };
          const auto before = device_changes(with.files);
          shard->try_open();
          const auto changes = device_changes(with.files) - before;
          shard->end();
          // The rest of the lost write, its flush, the seal, the flush of the
          // file it is in, and three footers.
          BOOST_REQUIRE_GE(changes, 7U);
          const auto crashed = [&](std::uint64_t cut) {
              with.drive.supply->cut = device_changes(with.files) + cut;
              shard->try_open();
              if (with.drive.supply->down) return power_back(with, *shard);
              shard->end();
              with.drive.supply->cut.reset();
              lose_power(with, *shard);
          };
          for (std::uint64_t first = 1; first <= changes; ++first)
              for (std::uint64_t second = 1; second <= changes; ++second) {
                  laid();
                  crashed(first);
                  crashed(second);
                  shard->open();
                  BOOST_REQUIRE_EQUAL(shard->report.damages, 0U);
                  BOOST_REQUIRE_EQUAL(shard->report.files.size(), 2U);
                  const auto group = must(shard->log->group(vnode(0)));
                  BOOST_REQUIRE_EQUAL(group->last_index().value(), last);
                  end(*shard);
              }
      },
      std::move(options));
}

// The number of the start that began a file stands in its header until the next
// start: the one after it takes a greater one.
SEASTAR_TEST_CASE(journal_number_of_a_new_file) {
    return simulate([](const simulated& with) {
        auto shard = with.journal(short_files(), all_files());
        auto log = made(*shard, 0);
        for (unsigned i = 0; i != 3; ++i)
            shard->restart();
        log->rejoin();
        const auto served = shard->log->start_number();
        fill_file(*shard, *log);
        end(*shard);
        BOOST_CHECK_EQUAL(judged(with, *shard).start_number, served);
        shard->open();
        BOOST_CHECK_GT(shard->log->start_number(), served);
        must(shard->close());
    });
}

// What a group's log is does not depend on the shard that keeps it, nor on what
// else that shard keeps.
SEASTAR_TEST_CASE(journal_chains_on_any_shards) {
    constexpr std::uint32_t groups = 8;
    std::array<std::map<std::uint32_t, entry_chain>, 2> found;
    for (std::size_t run = 0; run != 2; ++run)
        co_await simulate([&found, run](const simulated& with) {
            const std::uint32_t shards = run == 0 ? 1 : 4;
            auto config = short_files();
            config.groups = groups;
            for (std::uint32_t i = 0; i != shards; ++i) {
                fake_shard shard{
                  with.files,
                  with.root,
                  with.owner_of(i),
                  with.manager,
                  with.deadlines,
                  with.drive,
                  config,
                  {.free_files = 3, .number = i}};
                std::map<std::uint32_t, std::unique_ptr<twin>> logs;
                for (auto number = i; number < groups; number += shards)
                    logs.emplace(number, made(shard, number));
                for (std::uint64_t step = 0; step != 60; ++step) {
                    const auto log = logs.find(step * 5 % groups);
                    if (log == logs.end()) continue;
                    const auto last = log->second->model.last();
                    // Every seventh write takes the place of the last entry.
                    const auto at = step % 7 == 6 && last > 1 ? last : last + 1;
                    log->second->append(
                      at, {command(1, step, 100 + step * 300)});
                }
                shard.restart();
                for (const auto& [number, log] : logs)
                    found[run].emplace(
                      number,
                      must(shard.log->group(vnode(number)))->last_chain());
                logs.clear();
                must(shard.close());
            }
        });
    BOOST_CHECK(found[0] == found[1]);
    BOOST_CHECK_EQUAL(found[0].size(), groups);
}
