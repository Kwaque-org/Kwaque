#include "src/base/error.h"
#include "src/base/units.h"
#include "src/codec/cooperative.h"
#include "src/codec/limits.h"
#include "src/raft/journal.h"
#include "src/raft/journal_files.h"
#include "src/raft/journal_recovery.h"
#include "src/raft/tests/journal_contract.h"
#include "src/raft/tests/journal_harness.h"
#include "src/runtime/fault.h"
#include "src/runtime/testing/allocation_failures.h"
#include "src/runtime/time.h"
#include "src/simulation/fake_file.h"
#include "src/simulation/fake_file_test_support.h"
#include "src/simulation/fault_schedule.h"
#include "src/simulation/tests/journal_simulation.h"
#include "src/simulation/tests/local_store_fixture.h"

#include <seastar/core/abort_source.hh>
#include <seastar/core/coroutine.hh>
#include <seastar/core/thread.hh>
#include <seastar/testing/test_case.hh>

#include <boost/test/unit_test.hpp>

#include <array>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <memory>
#include <new>
#include <optional>
#include <string>
#include <utility>
#include <variant>
#include <vector>

// The journal's files: begun, left, given back and zeroed in place, at any
// crash and on a device with no room.
namespace {
using namespace kwaque;
using namespace kwaque::raft;
using namespace kwaque::raft::testing;
using namespace kwaque::raft::testing::journal_simulation;
namespace contract = kwaque::raft::testing::journal_contract;
using point = runtime::builtin_fault_point;

// A group that fills files: writes of 60 KB, and once a file is left behind a
// snapshot of all but the last entry, which gives it back.
class filler final {
public:
    filler(fake_shard& shard, std::uint32_t number)
      : shard_(shard)
      , log(shard, number) {
        log.reading(false);
        log.create(1, {configured(1, voters({7}))});
    }
    void write() {
        const auto at = log.model.last() + 1;
        log.append(at, {command(1, at, 60'000)});
    }
    void release() {
        const auto last = log.model.last();
        const auto marker = log.model.taken(last - 1);
        staged_batch batch;
        batch.mark(log.group, marker);
        batch.batch.compact(log.group, log_index{last - 1});
        must(shard_.write(batch));
        log.model.mark(marker);
        log.model.compact(last - 1);
        log.check();
    }
    void cut(std::uint64_t cuts) {
        const auto before = shard_.log->statistics().cuts;
        while (shard_.log->statistics().cuts - before != cuts) {
            const auto seen = shard_.log->statistics().cuts;
            write();
            if (shard_.log->statistics().cuts != seen) release();
        }
    }

private:
    fake_shard& shard_;

public:
    twin log;
};

bool zeros(fake_shard& shard, std::uint32_t number) {
    return shard.bytes(number, 0, shard.config.file_bytes.value())
             .find_first_not_of('\0')
           == std::string::npos;
}
} // namespace

// What the journal says its commits wrote is what is on the device, over cuts
// and snapshots: all but what a file begins with and its seal.
SEASTAR_TEST_CASE(journal_counts_what_it_wrote) {
    return simulate([](const simulated& with) {
        auto shard = with.journal(short_files(6), all_files(5));
        auto rests = made(*shard, 1);
        rests->append_in(2, {1, 1});
        auto log = made(*shard, 0);
        const auto on_device = [&] {
            journal_statistics found;
            for (std::uint32_t file = 0; file != 6; ++file)
                for (const auto& write : shard->scan(file)) {
                    if (
                      write.front().position == 0
                      || of_kind<journal_seal>()(write.front()))
                        continue;
                    ++found.writes;
                    for (const auto& record : write) {
                        ++found.records;
                        found.written_bytes += record.bytes.value();
                        if (
                          const auto* held = std::get_if<journal_entries>(
                            &record.value))
                            found.entries += held->last_index().value()
                                             - held->first_index().value() + 1;
                    }
                }
            return found;
        };
        const auto before = on_device();
        const auto start = shard->log->statistics();
        for (unsigned cut = 0; cut != 3; ++cut) {
            fill_file(*shard, *log);
            log->append(
              log->model.last() + 1, {command(1, cut), command(1, cut)});
            log->snapshot(log->model.last() - 1);
        }
        const auto end = shard->log->statistics();
        const auto after = on_device();
        BOOST_CHECK_EQUAL(end.cuts - start.cuts, 3U);
        BOOST_CHECK_EQUAL(
          end.writes - start.writes, after.writes - before.writes);
        BOOST_CHECK_EQUAL(
          end.entries - start.entries, after.entries - before.entries);
        BOOST_CHECK_EQUAL(
          end.records - start.records, after.records - before.records);
        BOOST_CHECK_EQUAL(
          end.written_bytes - start.written_bytes,
          after.written_bytes - before.written_bytes);
        must(shard->close());
    });
}

// Files are begun, left and zeroed a hundred times and no name, block or flush
// comes of it: a file takes one write more than the batches it holds, a seal,
// and the three that make it zeros again.
SEASTAR_TEST_CASE(journal_cuts_touch_no_name) {
    return simulate([](const simulated& with) {
        auto shard = with.journal(short_files(), all_files());
        filler one{*shard, 0};
        idle(with, *shard, 3);
        const std::array untouched{
          point::file_open,
          point::file_rename,
          point::file_remove,
          point::file_truncate,
          point::file_flush,
          point::directory_sync,
          point::directory_create};
        std::vector<std::uint64_t> before;
        for (const auto at : untouched)
            before.push_back(with.occurrences(at));
        const auto writes = with.submitted(fake_submission_kind::write);
        const auto start = shard->log->statistics();
        one.cut(100);
        idle(with, *shard, 3);
        const auto end = shard->log->statistics();
        BOOST_CHECK_EQUAL(end.cuts - start.cuts, 100U);
        BOOST_CHECK_EQUAL(end.zeroed - start.zeroed, 100U);
        for (std::size_t i = 0; i != untouched.size(); ++i)
            BOOST_CHECK_EQUAL(with.occurrences(untouched[i]), before[i]);
        // A file's body takes as many requests as the whole of it would, the
        // last a block short; the block before it is written over and zeroed
        // alone.
        const auto zeroing = 1 + 1_MiB / request_bytes + 1;
        BOOST_CHECK_EQUAL(
          with.submitted(fake_submission_kind::write) - writes,
          end.writes - start.writes + 100 * (2 + zeroing));
        BOOST_CHECK_EQUAL(shard->log->files_in_use(), 1U);
        must(shard->close());
        shard->log.reset();
        shard->open();
        one.log.rejoin();
        one.log.check();
        must(shard->close());
    });
}

// A device that has room for the files and nothing else never refuses one.
SEASTAR_TEST_CASE(journal_cuts_on_a_full_device) {
    fixture::environment_options options{.long_run = true};
    options.capacity = byte_count{4_MiB + 256_KiB};
    return simulate(
      [](const simulated& with) {
          auto shard = with.journal(short_files(), all_files());
          // What is left goes to a file that is not the journal's.
          const ballast other{with, 0};
          filler one{*shard, 0};
          one.cut(95);
          idle(with, *shard, 3);
          // A start needs none either, however often.
          for (unsigned i = 0; i != 5; ++i) {
              shard->restart();
              one.log.rejoin();
              one.log.check();
              one.cut(1);
          }
          must(shard->close());
      },
      std::move(options));
}

// The groups are written into every file that is begun, as they are then, in as
// many parts as the journal's buffers make of them.
SEASTAR_TEST_CASE(journal_begins_a_file_with_every_group) {
    return simulate([](const simulated& with) {
        auto config = small_journal();
        config.cohort_bytes = byte_count{128_KiB};
        config.pending_proposal_bytes = byte_count{1_MiB};
        config.groups = 257;
        config.file_bytes = byte_count{5_MiB};
        auto shard = with.journal(config, all_files());
        std::vector<std::unique_ptr<twin>> logs;
        // With configurations of many members, the summaries take more than one
        // write's buffers.
        const auto many = voters(
          {1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14});
        for (std::uint32_t number = 1; number != 256; ++number) {
            logs.push_back(std::make_unique<twin>(*shard, number));
            auto& log = *logs.back();
            log.reading(false);
            log.create(1, {configured(1, many), command(1, number)});
            log.snapshot(number % 2 + 1);
            if (number % 3 == 0) log.compact(number % 2 + 1);
        }
        filler one{*shard, 0};
        one.cut(2);
        const auto writes = shard->scan(
          shard->report.files.size() == 1 ? 1 : 0);
        BOOST_REQUIRE_GT(writes.size(), 0U);
        BOOST_CHECK_EQUAL(writes.front().size(), 257U);
        const auto bytes = writes.front().back().position
                           + writes.front().back().bytes.value();
        BOOST_CHECK_GT(bytes, 128_KiB);
        BOOST_CHECK_LE(
          bytes, journal_first_write_max(config.alignment, config.groups));
        shard->restart();
        for (auto& log : logs) {
            log->rejoin();
            log->check();
        }
        must(shard->close());
    });
}

// Nothing in a file begun is reported before the seal that names it is durable:
// losing the file is then never taken for a cut that a crash ended.
SEASTAR_TEST_CASE(journal_refuses_a_lost_head) {
    enum class loss { flipped, zeroed, removed };
    for (const auto how : {loss::flipped, loss::zeroed, loss::removed})
        co_await simulate([how](const simulated& with) {
            auto shard = with.journal(short_files(), all_files());
            filler one{*shard, 0};
            while (shard->log->files_in_use() == 1)
                one.write();
            must(shard->close());
            shard->log.reset();
            // The files are begun in the order of their numbers.
            if (how == loss::flipped) {
                shard->flip(1, 200);
            } else if (how == loss::zeroed) {
                shard->put(1, 0, std::string(4096, '\0'));
            } else {
                must(shard->done(with.files.remove_file(shard->path(1))));
                must(shard->done(
                  with.files.sync_directory(shard->directory_path())));
            }
            const auto before = shard->bytes(0, 0, 1_MiB);
            const auto found = must(shard->read());
            BOOST_CHECK(found->report().verdict == journal_verdict::lost);
            BOOST_REQUIRE(!found->report().damage.empty());
            BOOST_CHECK(
              found->report().damage.back().kind
              == journal_damage_kind::missing_file);
            BOOST_CHECK_EQUAL(found->report().damage.back().sequence, 2U);
            shard->done(found->close());
            BOOST_CHECK(shard->bytes(0, 0, 1_MiB) == before);
        });
}

// A compaction that is not durable gives no file back, and neither does one
// while a read of the file is in flight.
SEASTAR_TEST_CASE(journal_gives_a_file_back_when_nothing_needs_it) {
    return simulate([](const simulated& with) {
        auto shard = with.journal(short_files(), all_files());
        filler one{*shard, 0};
        while (shard->log->files_in_use() == 1)
            one.write();
        idle(with, *shard, 2);
        const auto last = one.log.model.last();
        proposal release;
        const auto marker = one.log.model.taken(last - 1);
        release.batch.mark(one.log.group, marker);
        release.batch.batch.compact(one.log.group, log_index{last - 1});
        release.write(*shard);
        settle();
        BOOST_CHECK(release.is_accepted());
        BOOST_CHECK_EQUAL(shard->log->files_in_use(), 2U);
        // Of the oldest file, and behind that write.
        seastar::abort_source never;
        codec::cooperative_work work{codec::limits::defaults(), never};
        auto reading = shard->log->entries(
          one.log.group,
          log_index{2},
          log_index{3},
          byte_count{1},
          *shard->reads,
          work);
        // The compaction is durable first, and the read still holds the file.
        bool held = false;
        while (!release.is_reported() || !reading.available()) {
            BOOST_REQUIRE_EQUAL(shard->log->files_in_use(), 2U);
            held = held || release.is_reported();
            BOOST_REQUIRE(with.drive.step().get());
        }
        BOOST_CHECK(held);
        const auto read = must(shard->done(std::move(reading)));
        BOOST_CHECK_EQUAL(read.entries.size(), 1U);
        must(report(*shard, release));
        settle();
        BOOST_CHECK_EQUAL(shard->log->files_in_use(), 1U);
        idle(with, *shard, 3);
        BOOST_CHECK(zeros(*shard, 0));
        must(shard->close());
    });
}

namespace {
// Everything the shard was told is durable is there after the power went at the
// `cut`-th change of the device from `first` on, and what was being written is
// there whole or not at all. Says whether the power went at all.
struct crash_plan final {
    simulation::fake_crash_policy policy;
    std::uint64_t cut;
    // The next start's own change at which the power goes again.
    std::optional<std::uint64_t> again;
};
bool crash_and_start(const simulated& with, const crash_plan& plan) {
    auto shard = with.journal(short_files(), all_files());
    filler one{*shard, 0};
    twin two{*shard, 1};
    two.create(1, {configured(1, voters({7})), command(1, 5)});
    // At rest it needs no file.
    two.snapshot(2);
    two.compact(2);
    // What was answered, and what the change in flight would leave.
    auto answered = one.log.model;
    auto next = answered;
    with.drive.supply->cut = device_changes(with.files) + plan.cut;
    const auto step = [&](auto change, auto effect) {
        if (with.drive.supply->down) return false;
        next = answered;
        effect(next);
        staged_batch batch;
        change(batch);
        const auto accepted = shard->done(shard->log->write(batch.batch));
        if (!accepted) return false;
        if (!shard->done(batch.batch.reported())) return false;
        answered = next;
        return true;
    };
    bool alive = true;
    for (unsigned files = 0; alive && files != 3; ++files) {
        const auto cuts = shard->log->statistics().cuts;
        while (alive && shard->log->statistics().cuts == cuts) {
            const auto at = answered.last() + 1;
            const std::vector entries{command(1, at, 60'000)};
            alive = step(
              [&](staged_batch& batch) {
                  batch.append(one.log.group, log_index{at}, entries);
              },
              [&](log_model& model) { model.append(at, entries); });
        }
        if (!alive) break;
        const auto last = answered.last();
        const auto marker = answered.taken(last - 1);
        alive = step(
          [&](staged_batch& batch) {
              batch.mark(one.log.group, marker);
              batch.batch.compact(one.log.group, log_index{last - 1});
          },
          [&](log_model& model) {
              model.mark(marker);
              model.compact(last - 1);
          });
    }
    // The zeroing that is left ends too, or the power goes in it.
    while (alive && !with.drive.supply->down && shard->log->files_free() != 3)
        BOOST_REQUIRE(with.drive.step().get());
    const bool went = with.drive.supply->down;
    shard->end();
    with.drive.supply->cut.reset();
    with.drive.supply->down = false;
    with.files.power_on();
    if (plan.again) {
        with.drive.supply->cut = device_changes(with.files) + *plan.again;
        shard->try_open();
        shard->end();
        with.drive.supply->cut.reset();
        with.drive.supply->down = false;
        with.files.power_on();
    }
    shard->open();
    // Whatever a cut may take is zeros.
    for (std::uint32_t number = 0; number != 4; ++number)
        if (shard->starts_free(number))
            BOOST_REQUIRE_MESSAGE(
              zeros(*shard, number), "a free file is not zeros");
    const auto group = must(shard->log->group(vnode(0)));
    const auto old = difference(*shard, group, answered);
    const auto fresh = difference(*shard, group, next);
    BOOST_REQUIRE_MESSAGE(
      old.empty() || fresh.empty(),
      "cut " << plan.cut << " leaves neither what was answered, which differs "
             << old << ", nor what was written, which differs " << fresh);
    two.rejoin();
    two.check();
    BOOST_CHECK(shard->report.damages == 0);
    must(shard->close());
    return went;
}
template<typename Done>
seastar::future<> at_every_cut(
  simulation::fake_crash_policy policy,
  std::uint64_t step,
  std::optional<std::uint64_t> again,
  Done done) {
    bool went = true;
    std::uint64_t cut = 1;
    for (; went; cut += step) {
        fixture::environment_options options{.long_run = true};
        options.crash = policy;
        co_await simulate(
          [&went, &policy, cut, again](const simulated& with) {
              went = crash_and_start(with, {policy, cut, again});
          },
          std::move(options));
    }
    done(cut);
}
} // namespace

// The power goes in any write of a journal that fills, leaves and gives back
// its files, and keeps none, some or all of what was in flight, in sectors.
SEASTAR_TEST_CASE(journal_crash_at_every_change_lost) {
    return at_every_cut({}, 1, std::nullopt, [](std::uint64_t cuts) {
        BOOST_TEST_MESSAGE("the power went at " << cuts << " changes");
        BOOST_CHECK_GT(cuts, 60U);
    });
}
SEASTAR_TEST_CASE(journal_crash_at_every_change_torn) {
    return at_every_cut(
      {.data_percent = 50}, 1, std::nullopt, [](std::uint64_t cuts) {
          BOOST_CHECK_GT(cuts, 60U);
      });
}
SEASTAR_TEST_CASE(journal_crash_at_every_change_kept) {
    return at_every_cut(
      {.data_percent = 100}, 1, std::nullopt, [](std::uint64_t cuts) {
          BOOST_CHECK_GT(cuts, 60U);
      });
}
// And again in any write of the start that follows.
SEASTAR_TEST_CASE(journal_crash_in_a_start_after_a_crash) {
    for (std::uint64_t again = 1; again != 9; ++again)
        co_await at_every_cut(
          {.data_percent = 50}, 7, again, [](std::uint64_t) {});
}

// A file given back is no file of the log from its first write on: were its
// header the last to go, a start that finds the head damaged would take it for
// the head, and serve what the group was then.
SEASTAR_TEST_CASE(journal_never_takes_a_freed_file_for_the_head) {
    bool went = true;
    for (std::uint64_t cut = 1; went; ++cut)
        co_await simulate([&went, cut](const simulated& with) {
            auto shard = with.journal(short_files(), all_files());
            filler one{*shard, 0};
            while (shard->log->files_in_use() == 1)
                one.write();
            one.release();
            // The first file is being zeroed; the power goes in one of the
            // writes that do it.
            with.drive.supply->cut = device_changes(with.files) + cut - 1;
            while (!with.drive.supply->down && shard->log->files_free() != 3)
                BOOST_REQUIRE(with.drive.step().get());
            went = with.drive.supply->down;
            shard->end();
            with.drive.supply->cut.reset();
            with.drive.supply->down = false;
            with.files.power_on();
            shard->flip(1, 200);
            const auto found = must(shard->read());
            BOOST_CHECK(found->report().verdict != journal_verdict::sound);
            shard->done(found->close());
        });
}

// A start makes the set what is asked for, over as many starts as it takes, and
// never takes a file from the log.
SEASTAR_TEST_CASE(journal_files_follow_their_keys) {
    return simulate([](const simulated& with) {
        const auto counted = [&](fake_shard& shard) {
            std::vector<std::uint64_t> sizes;
            for (std::uint32_t number = 0; number != 64; ++number) {
                const auto size = shard.done(
                  with.files.stat(shard.path(number)));
                if (size) sizes.push_back(size->size.value());
            }
            return sizes;
        };
        using sizes = std::vector<std::uint64_t>;
        auto config = short_files();
        auto shard = with.journal(config, all_files());
        filler one{*shard, 0};
        while (shard->log->files_in_use() == 1)
            one.write();
        const auto start = [&](std::uint32_t files, byte_count bytes) {
            must(shard->close());
            shard->log.reset();
            shard->configure(files, bytes);
            shard->open();
            one.log.rejoin();
            one.log.check();
        };
        start(6, byte_count{1_MiB});
        BOOST_CHECK(counted(*shard) == sizes(6, 1_MiB));
        // Their names outlive a power loss once the start is done.
        shard->end();
        with.drive.supply->down = true;
        must(with.drive.drive.lifecycle(with.files.crash()).get());
        with.drive.supply->down = false;
        with.files.power_on();
        BOOST_CHECK(counted(*shard) == sizes(6, 1_MiB));
        shard->open();
        one.log.rejoin();
        one.log.check();
        BOOST_CHECK_EQUAL(shard->log->files_free(), 4U);
        // The two in use stay what they are.
        start(6, byte_count{2_MiB});
        BOOST_CHECK(
          counted(*shard) == (sizes{1_MiB, 1_MiB, 2_MiB, 2_MiB, 2_MiB, 2_MiB}));
        one.release();
        one.cut(3);
        start(6, byte_count{2_MiB});
        idle(with, *shard, 5);
        start(6, byte_count{2_MiB});
        BOOST_CHECK(counted(*shard) == sizes(6, 2_MiB));
        start(4, byte_count{1_MiB});
        idle(with, *shard, 3);
        BOOST_CHECK_EQUAL(counted(*shard).size(), 4U);
        one.cut(5);
        must(shard->close());
    });
}
// With no room for more files, or larger ones, it goes on with those it has.
SEASTAR_TEST_CASE(journal_files_that_cannot_be_made) {
    fixture::environment_options options{.long_run = true};
    options.capacity = byte_count{5_MiB + 256_KiB};
    return simulate(
      [](const simulated& with) {
          auto shard = with.journal(short_files(), all_files());
          filler one{*shard, 0};
          one.cut(1);
          const auto start = [&](std::uint32_t files, byte_count bytes) {
              must(shard->close());
              shard->log.reset();
              shard->configure(files, bytes);
              shard->open();
              one.log.rejoin();
              one.log.check();
              one.cut(1);
          };
          start(8, byte_count{1_MiB});
          BOOST_CHECK_GT(shard->unmade, 0U);
          start(8, byte_count{2_MiB});
          BOOST_CHECK_GT(shard->unmade, 0U);
          // Nothing half made is left behind.
          const auto listed = must(
            shard->done(with.files.list(shard->directory_path(), {})));
          for (const auto& entry : listed.entries())
              BOOST_CHECK(!parse_journal_name(entry.name.value())->temporary);
          must(shard->close());
      },
      std::move(options));
}
// Fewer files than its log lies in, with the two it must keep free, is refused,
// and told how many would do.
SEASTAR_TEST_CASE(journal_refuses_fewer_files_than_it_needs) {
    return simulate([](const simulated& with) {
        auto shard = with.journal(short_files(8), all_files(7));
        filler one{*shard, 0};
        while (shard->log->files_in_use() != 4)
            one.write();
        must(shard->close());
        shard->log.reset();
        shard->options.free_files = 4;
        auto from = shard->names();
        const auto found = shard->read(from);
        BOOST_REQUIRE(!found.has_value());
        BOOST_CHECK(found.error().code() == errc::out_of_range);
        BOOST_CHECK_EQUAL(from.least_files(), 6U);
        shard->options.free_files = 5;
        shard->open();
        one.log.rejoin();
        one.log.check();
        one.release();
        one.cut(3);
        must(shard->close());
    });
}
// A name in the directory that is not the journal's is refused and told; what
// an interrupted making left is removed.
SEASTAR_TEST_CASE(journal_names_in_its_directory) {
    return simulate([](const simulated& with) {
        auto shard = with.journal(short_files(), all_files());
        must(shard->close());
        shard->log.reset();
        const auto make = [&](const std::string& name) {
            const auto path = runtime::file_path::make(
                                shard->directory_path().value() + "/" + name)
                                .value();
            auto file = must(shard->done(with.files.open(
              path,
              {.access = runtime::file_access::read_write,
               .create = true,
               .exclusive = true})));
            must(shard->done(file.close()));
            return path;
        };
        const auto half = make(journal_temporary_name(2).value());
        shard->open();
        BOOST_CHECK(!shard->done(with.files.stat(half)).has_value());
        must(shard->close());
        shard->log.reset();
        for (const std::string name :
             {"journal-40",
              "journal-0A",
              "journal-1",
              "journal-001",
              "other"}) {
            const auto path = make(name);
            auto from = shard->names();
            const auto found = shard->read(from);
            BOOST_REQUIRE(!found.has_value());
            BOOST_CHECK(found.error().code() == errc::unsupported_format);
            BOOST_REQUIRE(from.unknown().has_value());
            BOOST_CHECK_EQUAL(from.unknown()->value(), name);
            must(shard->done(with.files.remove_file(path)));
        }
        shard->open();
        must(shard->close());
    });
}

// Groups whose own batches take every file, and give none back, end the journal
// once the last is full: nothing that is accepted ever waits for ever.
SEASTAR_TEST_CASE(journal_ends_with_no_file_left) {
    return simulate([](const simulated& with) {
        auto shard = with.journal(short_files(), all_files());
        filler one{*shard, 0};
        std::uint64_t at = 2;
        for (;; ++at) {
            BOOST_REQUIRE_LT(at, 100U);
            staged_batch batch;
            batch.append(
              one.log.group, log_index{at}, {command(1, at, 60'000)});
            const auto taken = shard->done(shard->log->write(batch.batch));
            if (!taken) break;
            const auto told = shard->done(batch.batch.reported());
            if (told) continue;
            BOOST_CHECK(told.error().code() == errc::resource_exhausted);
            break;
        }
        BOOST_CHECK_EQUAL(shard->log->files_free(), 0U);
        BOOST_CHECK(!shard->close().has_value());
        // Everything that was reported is there.
        shard->log.reset();
        shard->open();
        const auto group = must(shard->log->group(vnode(0)));
        BOOST_CHECK_EQUAL(group->last_index().value(), at - 1);
        must(shard->close());
    });
}

// A seal that fails takes the batches beside it with it: they are durable, and
// nobody is told so.
SEASTAR_TEST_CASE(journal_ends_at_a_failed_seal) {
    std::uint64_t before = 0;
    const auto fill = [](fake_shard& shard, filler& one) {
        while (shard.log->statistics().cuts == 0) {
            const auto at = one.log.model.last() + 1;
            staged_batch batch;
            batch.append(
              one.log.group, log_index{at}, {command(1, at, 60'000)});
            must(shard.done(shard.log->write(batch.batch)));
            const auto told = shard.done(batch.batch.reported());
            if (!told) return told.error().code();
            one.log.model.append(at, {command(1, at, 60'000)});
        }
        return errc::success;
    };
    co_await simulate([&](const simulated& with) {
        auto shard = with.journal(short_files(), all_files());
        filler one{*shard, 0};
        BOOST_REQUIRE(fill(*shard, one) == errc::success);
        // The seal is the file's last write.
        before = with.occurrences(point::file_write, shard->path());
        must(shard->close());
    });
    fixture::environment_options options{.long_run = true};
    options.faults.push_back(
      fixture::fault_at(
        1,
        point::file_write,
        std::nullopt,
        before,
        runtime::fault_action::file_failure_before_effect));
    co_await simulate(
      [&](const simulated& with) {
          auto shard = with.journal(short_files(), all_files());
          filler one{*shard, 0};
          BOOST_CHECK(fill(*shard, one) == errc::io_failure);
          const auto answered = one.log.model;
          shard->end();
          // The new file is whole, and the next start seals the old one.
          shard->open();
          BOOST_CHECK_EQUAL(shard->report.files.size(), 2U);
          BOOST_CHECK(of_kind<journal_seal>()(shard->scan(0).back().front()));
          const auto group = must(shard->log->group(vnode(0)));
          BOOST_CHECK_GE(group->last_index().value(), answered.last());
          must(shard->close());
      },
      std::move(options));
}

// A file is left when the next batch does not fit, and not before.
SEASTAR_TEST_CASE(journal_fills_a_file_before_it_leaves_it) {
    return simulate([](const simulated& with) {
        auto shard = with.journal(short_files(), all_files());
        filler one{*shard, 0};
        std::uint64_t writes = 0;
        for (; shard->log->statistics().cuts == 0; ++writes)
            one.write();
        // Of 256 blocks three are the footers', one is the seal's, one the
        // header's and one the group's; each write takes 15, and the last one
        // counted lies in the next file.
        BOOST_CHECK_EQUAL(writes - 1, (256U - 6) / 15);
        must(shard->close());
    });
}

// The file that a cut leaves is held until its seal is durable, although no
// group needs it: nothing proves the next one before that.
SEASTAR_TEST_CASE(journal_holds_a_file_until_it_is_sealed) {
    return simulate([](const simulated& with) {
        auto shard = with.journal(short_files(), all_files());
        filler one{*shard, 0};
        for (unsigned i = 0; i != 16; ++i)
            one.write();
        BOOST_REQUIRE_EQUAL(shard->log->statistics().cuts, 0U);
        // Its log ends here, and the next write needs another file.
        const auto last = one.log.model.last();
        const auto marker = one.log.model.taken(last);
        proposal release, next;
        release.batch.mark(one.log.group, marker);
        release.batch.batch.compact(one.log.group, log_index{last});
        release.write(*shard);
        next.batch.append(
          one.log.group, log_index{last + 1}, {command(1, 1, 60'000)});
        next.write(*shard);
        settle();
        // Reads one after another, so that one ends at every step of the cut.
        seastar::abort_source never;
        codec::cooperative_work work{codec::limits::defaults(), never};
        std::vector<seastar::future<runtime::result<journal_read>>> reads;
        for (std::uint64_t index = 2; index != 10; ++index)
            reads.push_back(shard->log->entries(
              one.log.group,
              log_index{index},
              log_index{index + 1},
              byte_count{1},
              *shard->reads,
              work));
        bool during = false;
        while (!next.is_reported()) {
            if (shard->log->files_free() == 2) {
                during = true;
                BOOST_REQUIRE_EQUAL(shard->log->files_in_use(), 2U);
            }
            BOOST_REQUIRE(with.drive.step().get());
        }
        BOOST_CHECK(during);
        for (auto& read : reads)
            static_cast<void>(shard->done(std::move(read)));
        must(report(*shard, release));
        must(report(*shard, next));
        settle();
        BOOST_CHECK_EQUAL(shard->log->files_in_use(), 1U);
        idle(with, *shard, 3);
        must(shard->close());
        shard->log.reset();
        shard->open();
        BOOST_CHECK_EQUAL(shard->report.damages, 0U);
        must(shard->close());
    });
}

// With every file in use and the oldest ones given back, a batch that needs one
// waits until it is zeros again.
SEASTAR_TEST_CASE(journal_waits_for_a_file_that_is_being_zeroed) {
    return simulate([](const simulated& with) {
        auto shard = with.journal(short_files(), all_files());
        filler one{*shard, 0};
        while (shard->log->files_free() != 0)
            one.write();
        // Until the head takes the release and nothing after it.
        for (unsigned i = 0; i != 15; ++i)
            one.write();
        const auto last = one.log.model.last();
        proposal release, next;
        const auto marker = one.log.model.taken(last);
        release.batch.mark(one.log.group, marker);
        release.batch.batch.compact(one.log.group, log_index{last});
        release.write(*shard);
        next.batch.append(
          one.log.group, log_index{last + 1}, {command(1, 1, 60'000)});
        next.write(*shard);
        must(report(*shard, release));
        BOOST_CHECK(!next.is_reported());
        BOOST_CHECK_EQUAL(shard->log->files_free(), 0U);
        must(report(*shard, next));
        BOOST_CHECK_GE(shard->log->statistics().zeroed, 1U);
        must(shard->close());
    });
}

namespace {
// Ordinary proposals until one waits, all at once: what is accepted is written
// and the two files that they leave alone are still free.
void leaves_two_files(fake_shard& shard, const group_log_ptr& group) {
    proposals offers;
    do {
        BOOST_REQUIRE_LT(offers.size(), 400U);
        offers.push_back(offered(shard, group, offers.size(), 65'000));
        settle();
    } while (offers.back()->is_accepted());
    BOOST_REQUIRE_GT(offers.size(), 1U);
    for (std::size_t i = 0; i + 1 != offers.size(); ++i)
        must(report(shard, *offers[i]));
    settle();
    BOOST_CHECK_GE(shard.log->files_free(), 2U);
    must(shard.close());
    BOOST_CHECK(offers.back()->is_accepted() || offers.back()->refusal());
    if (offers.back()->is_accepted()) must(report(shard, *offers.back()));
}
} // namespace

// The room of a file still to be begun is what the groups' summaries leave.
SEASTAR_TEST_CASE(journal_counts_room_behind_the_summaries) {
    return simulate([](const simulated& with) {
        auto config = small_journal();
        config.pending_proposal_bytes = byte_count{8_MiB};
        config.pending_proposals = 2048;
        config.file_bytes = journal::least_file_bytes(config);
        auto shard = with.journal(config, all_files());
        const auto many = voters(
          {1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14});
        for (std::uint32_t number = 1; number != 256; ++number) {
            twin log{*shard, number};
            log.reading(false);
            log.create(1, {configured(1, many)});
            log.snapshot(1);
            log.compact(1);
        }
        const auto group = shard->create(0);
        leaves_two_files(*shard, group);
    });
}
// And ends where the smallest file does, whatever size is asked for.
SEASTAR_TEST_CASE(journal_counts_room_by_its_smallest_file) {
    fixture::environment_options options{.long_run = true};
    options.capacity = byte_count{4_MiB + 256_KiB};
    return simulate(
      [](const simulated& with) {
          auto config = short_files();
          config.pending_proposal_bytes = byte_count{8_MiB};
          auto shard = with.journal(config, all_files());
          const auto group = shard->create(0);
          must(shard->close());
          shard->log.reset();
          shard->configure(4, byte_count{4_MiB});
          shard->open();
          BOOST_REQUIRE_EQUAL(shard->unmade, 3U);
          leaves_two_files(*shard, must(shard->log->group(group->id())));
      },
      std::move(options));
}

// The last file is taken while a read holds the oldest one back, which a group
// needs all the same: the journal ends when the read does, and so does a close
// that was asked for before.
SEASTAR_TEST_CASE(journal_ends_behind_a_read_with_no_file_left) {
    for (const bool closing : {false, true})
        co_await simulate([closing](const simulated& with) {
            auto shard = with.journal(short_files(), all_files());
            filler one{*shard, 0};
            while (shard->log->files_free() != 0)
                one.write();
            // Until the head takes no more of them.
            for (unsigned i = 0; i != 15; ++i)
                one.write();
            const auto last = one.log.model.last();
            seastar::abort_source never;
            codec::cooperative_work work{codec::limits::defaults(), never};
            auto reading = shard->log->entries(
              one.log.group,
              log_index{2},
              log_index{3},
              byte_count{1},
              *shard->reads,
              work);
            proposal next;
            next.batch.append(
              one.log.group, log_index{last + 1}, {command(1, 1, 60'000)});
            next.write(*shard);
            std::optional<seastar::future<runtime::result<void>>> closed;
            if (closing) closed.emplace(shard->closing());
            settle();
            BOOST_CHECK(next.is_accepted() && !next.is_reported());
            while (!next.is_reported() || (closed && !closed->available()))
                BOOST_REQUIRE(with.drive.step().get());
            BOOST_CHECK(!report(*shard, next).has_value());
            must(shard->done(std::move(reading)));
            const auto ended = closed ? closed->get() : shard->close();
            BOOST_CHECK(!ended.has_value());
            shard->log.reset();
            shard->open();
            one.log.rejoin();
            one.log.check();
            must(shard->close());
        });
}

// Every file that a compaction leaves behind is given back, and none before the
// oldest entry that is needed.
SEASTAR_TEST_CASE(journal_gives_back_what_a_compaction_leaves) {
    return simulate([](const simulated& with) {
        auto shard = with.journal(short_files(6), all_files(5));
        filler one{*shard, 0};
        while (shard->log->files_in_use() != 4)
            one.write();
        std::uint64_t in_second = 0;
        const auto second = shard->scan(1);
        for (const auto& write : second)
            for (const auto* held : entry_records(write))
                if (in_second == 0) in_second = held->last_index().value();
        // The next entry lies in the second file too.
        one.log.snapshot(in_second);
        one.log.compact(in_second);
        idle(with, *shard, 3);
        BOOST_CHECK_EQUAL(shard->log->files_in_use(), 3U);
        one.log.check();
        one.log.snapshot(one.log.model.last());
        one.log.compact(one.log.model.last());
        idle(with, *shard, 5);
        BOOST_CHECK_EQUAL(shard->log->files_in_use(), 1U);
        shard->restart();
        one.log.rejoin();
        one.write();
        must(shard->close());
    });
}

// A start on a file with no room for another write goes on in the next one.
SEASTAR_TEST_CASE(journal_starts_on_a_full_file) {
    return simulate([](const simulated& with) {
        auto shard = with.journal(short_files(), all_files());
        filler one{*shard, 0};
        for (unsigned i = 0; i != 16; ++i)
            one.write();
        shard->restart();
        one.log.rejoin();
        one.log.check();
        one.write();
        BOOST_CHECK_EQUAL(shard->log->statistics().cuts, 1U);
        shard->restart();
        one.log.rejoin();
        one.log.reading(true);
        one.log.check();
        must(shard->close());
    });
}

// Names that a start made and did not live to make durable: the next one does,
// although it finds nothing to make.
SEASTAR_TEST_CASE(journal_names_that_a_dead_start_left) {
    std::optional<std::pair<std::uint64_t, std::uint64_t>> sync;
    for (const bool fails : {false, true}) {
        fixture::environment_options options{.long_run = true};
        if (fails)
            options.faults.push_back(
              fixture::fault_at(
                1,
                point::directory_sync,
                runtime::fault_object_key::from_u64(sync->first),
                sync->second,
                runtime::fault_action::file_failure_before_effect));
        co_await simulate(
          [&sync, fails](const simulated& with) {
              auto shard = with.journal(short_files(), all_files());
              filler one{*shard, 0};
              for (unsigned i = 0; i != 3; ++i)
                  one.write();
              must(shard->close());
              shard->log.reset();
              shard->configure(6, byte_count{2_MiB});
              if (!fails)
                  sync.emplace(
                    with.object_of(shard->directory_path()).value(),
                    with.occurrences(
                      point::directory_sync, shard->directory_path())
                      + 1);
              const auto started = shard->start();
              BOOST_CHECK_EQUAL(started.has_value(), !fails);
              shard->end();
              shard->open();
              one.log.rejoin();
              one.cut(1);
              must(shard->close());
              shard->log.reset();
              lose_power(with, *shard);
              shard->open();
              one.log.rejoin();
              one.log.check();
              must(shard->close());
          },
          std::move(options));
    }
}

// The power goes while a start makes files, more of them and larger ones.
SEASTAR_TEST_CASE(journal_crash_while_its_files_change) {
    bool went = true;
    for (std::uint64_t cut = 1; went; cut += 3)
        co_await simulate([&went, cut](const simulated& with) {
            auto shard = with.journal(short_files(), all_files());
            filler one{*shard, 0};
            while (shard->log->files_in_use() == 1)
                one.write();
            must(shard->close());
            shard->log.reset();
            shard->configure(5, byte_count{1_MiB + 64_KiB});
            with.drive.supply->cut = device_changes(with.files) + cut;
            static_cast<void>(shard->start().has_value());
            went = with.drive.supply->down;
            power_back(with, *shard);
            shard->open();
            BOOST_CHECK_EQUAL(shard->unmade, 0U);
            BOOST_CHECK_EQUAL(shard->report.damages, 0U);
            one.log.rejoin();
            one.log.check();
            one.release();
            one.cut(2);
            idle(with, *shard, 4);
            must(shard->close());
        });
}

// What was accepted waits for the first write of the file it goes in: a device
// that is slow with that one is told of, and its time is the commit's.
SEASTAR_TEST_CASE(journal_slow_cut_is_told) {
    std::optional<std::pair<std::uint64_t, std::uint64_t>> first;
    for (const bool slow : {false, true}) {
        fixture::environment_options options{.long_run = true};
        if (slow)
            options.faults.push_back(must(
              simulation::fault_rule::make(
                must(simulation::fault_rule_id::make(1)),
                point::file_write,
                runtime::fault_object_key::from_u64(first->first),
                must(runtime::fault_occurrence::make(first->second)),
                must(runtime::fault_occurrence::make(first->second)),
                simulation::fault_selector::once(),
                runtime::fault_decision::make_delay(
                  runtime::monotonic_duration{2'000'000'000}))));
        co_await simulate(
          [&first, slow](const simulated& with) {
              auto shard = with.journal(short_files(), all_files());
              if (!slow)
                  first.emplace(
                    with.object_of(shard->path(1)).value(),
                    with.occurrences(point::file_write, shard->path(1)) + 1);
              filler one{*shard, 0};
              while (shard->log->files_in_use() == 1)
                  one.write();
              BOOST_REQUIRE_EQUAL(shard->slow.size(), slow ? 1U : 0U);
              const auto spent = shard->log->statistics().write_nanoseconds;
              if (slow) {
                  BOOST_CHECK_GE(shard->slow[0].nanoseconds(), 2'000'000'000U);
                  BOOST_CHECK_GE(spent, 2'000'000'000U);
              } else {
                  BOOST_CHECK_LT(spent, 1'000'000'000U);
              }
              must(shard->close());
          },
          std::move(options));
    }
}

// Any one allocation may fail in a start, in the cut behind it and while the
// file that leaves is zeroed: whoever waits is told, nothing stays open, and
// the next start has everything that was reported.
#if defined(SEASTAR_ENABLE_ALLOC_FAILURE_INJECTION)
SEASTAR_TEST_CASE(journal_allocation_failures_over_its_files) {
    return seastar::async([] {
        using runtime::testing::allocation_window;
        const auto sample = std::getenv("KWAQUE_FULL_SWEEPS") != nullptr ? 0U
                                                                         : 40U;
        const auto swept = runtime::testing::sweep_allocation_failures(
          sample, [](allocation_window& window) {
              simulate([&window](const simulated& with) {
                  auto shard = with.journal(short_files(), all_files());
                  filler one{*shard, 0};
                  for (unsigned i = 0; i != 16; ++i)
                      one.write();
                  one.release();
                  const auto held = one.log.model.last();
                  must(shard->close());
                  shard->log.reset();
                  // What a crash left of a write, for the start to zero.
                  const auto end = shard->scan(0).back().front().position;
                  shard->put(0, end + 3 * unit, std::string(unit, 'x'));

                  auto reported = held;
                  window.open();
                  bool started = false;
                  try {
                      started = shard->start().has_value();
                  } catch (const std::bad_alloc&) {
                      // The names that the start is given.
                  }
                  window.divide();
                  if (started) {
                      // A write that takes the next file, and one that lets the
                      // oldest one go.
                      const auto group = must(
                        shard->log->group(one.log.group->id()));
                      const auto wrote = [&](auto stage) {
                          staged_batch batch;
                          try {
                              stage(batch);
                          } catch (const std::bad_alloc&) {
                              return false;
                          }
                          return shard->write(batch).has_value();
                      };
                      const bool cut = wrote([&](staged_batch& batch) {
                          batch.append(
                            group,
                            log_index{held + 1},
                            {command(1, 1, 60'000)});
                      });
                      if (cut) reported = held + 1;
                      const bool released
                        = cut && wrote([&](staged_batch& batch) {
                              batch.mark(group, one.log.model.taken(held));
                              batch.batch.compact(group, log_index{held});
                          });
                      while (released && !shard->log->failure().failed()
                             && shard->log->files_free() != 3)
                          BOOST_REQUIRE(with.drive.step().get());
                  }
                  window.close();
                  BOOST_CHECK_EQUAL(
                    fake_file_test_access::open_handles(with.files),
                    started ? 4U : 0U);
                  shard->end();
                  shard->open();
                  const auto group = must(
                    shard->log->group(one.log.group->id()));
                  BOOST_CHECK_GE(group->last_index().value(), reported);
                  BOOST_CHECK_LE(group->last_index().value(), held + 1);
                  BOOST_CHECK_EQUAL(shard->report.damages, 0U);
                  must(shard->close());
              }).get();
          });
        runtime::testing::print_sweep("a start, a cut and a zeroing", swept);
        BOOST_CHECK_GT(swept.points, 0U);
        BOOST_CHECK_GT(swept.failed, 0U);
        BOOST_CHECK_EQUAL(swept.leaks, 0U);
    });
}
// The same for a start that makes one file more and the others again.
SEASTAR_TEST_CASE(journal_allocation_failures_while_files_are_made) {
    return seastar::async([] {
        using runtime::testing::allocation_window;
        const auto sample = std::getenv("KWAQUE_FULL_SWEEPS") != nullptr ? 0U
                                                                         : 60U;
        const auto swept = runtime::testing::sweep_allocation_failures(
          sample, [](allocation_window& window) {
              simulate([&window](const simulated& with) {
                  auto shard = with.journal(short_files(), all_files());
                  filler one{*shard, 0};
                  one.write();
                  must(shard->close());
                  shard->log.reset();
                  shard->configure(5, byte_count{1_MiB + 64_KiB});
                  bool started = false;
                  window.open();
                  try {
                      started = shard->start().has_value();
                  } catch (const std::bad_alloc&) {
                      // The names that the start is given.
                  }
                  window.close();
                  BOOST_CHECK_EQUAL(
                    fake_file_test_access::open_handles(with.files),
                    started ? 5U - shard->unmade : 0U);
                  shard->end();
                  shard->open();
                  BOOST_CHECK_EQUAL(shard->unmade, 0U);
                  one.log.rejoin();
                  one.log.check();
                  one.cut(1);
                  must(shard->close());
              }).get();
          });
        runtime::testing::print_sweep("a start that makes files", swept);
        BOOST_CHECK_GT(swept.points, 0U);
        BOOST_CHECK_GT(swept.failed, 0U);
        BOOST_CHECK_EQUAL(swept.leaks, 0U);
    });
}
#endif
