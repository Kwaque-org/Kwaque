#include "src/base/error.h"
#include "src/base/units.h"
#include "src/raft/group_log.h"
#include "src/raft/journal.h"
#include "src/raft/journal_files.h"
#include "src/raft/journal_format.h"
#include "src/raft/journal_recovery.h"
#include "src/raft/tests/journal_harness.h"
#include "src/runtime/fault.h"
#include "src/runtime/file_error.h"
#include "src/simulation/fake_file.h"
#include "src/simulation/tests/journal_simulation.h"
#include "src/simulation/tests/local_store_fixture.h"

#include <seastar/testing/test_case.hh>
#include <seastar/testing/thread_test_case.hh>

#include <boost/test/unit_test.hpp>

#include <algorithm>
#include <array>
#include <chrono>
#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <utility>
#include <variant>
#include <vector>

// The last write of a journal that falls quiet is certified by a footer, so
// that damage to it is never read as what a crash leaves.
namespace {
using namespace kwaque;
using namespace kwaque::raft;
using namespace kwaque::raft::testing;
using namespace kwaque::raft::testing::journal_simulation;
using namespace std::chrono_literals;

// The device's writes.
std::uint64_t writes(const simulated& with) {
    return with.submitted(fake_submission_kind::write);
}
struct footer_seen final {
    // None of one that says nothing.
    std::optional<std::uint64_t> end;
    std::uint64_t start_number{0};
    bool operator==(const footer_seen&) const = default;
};
using footers_seen = std::array<footer_seen, journal_footers>;
footers_seen footers_of(fake_shard& shard, std::uint32_t file) {
    const auto begin = journal_records_end(
      shard.config.file_bytes, byte_count{unit});
    const auto use = shard.scan(file, 1).front().front().use;
    footers_seen seen;
    for (std::uint32_t place = 0; place != journal_footers; ++place) {
        const auto at = begin + place * unit;
        auto text = shard.bytes(file, at, unit);
        if (text.find_first_not_of('\0') == std::string::npos) continue;
        const auto held = shard.decoded(bytes_of(text), at, use);
        const auto& record = held.front();
        seen[place] = {
          record.stamps.certified_end.value(),
          std::get<journal_footer>(record.value).start_number};
    }
    return seen;
}
std::uint64_t last_write(fake_shard& shard, std::uint32_t file = 0) {
    return shard.scan(file).back().front().position;
}
std::uint64_t content_end(fake_shard& shard, std::uint32_t file) {
    const auto held = shard.scan(file);
    const auto& last = held.back();
    return last.back().position + last.back().bytes.value();
}
} // namespace

// Damage to the last write that was answered: a second later a start refuses
// it, and before that nothing tells it from a write that a crash cut short.
SEASTAR_TEST_CASE(quiet_write_certified) {
    for (const auto spent : {999ms, 1001ms})
        co_await simulate([spent](const simulated& with) {
            auto shard = with.journal(short_files(), all_files());
            const auto group = shard->create(0);
            auto last = offered(*shard, group, 1);
            must(report(*shard, *last));
            last->batch.batch.release_units();
            const auto before = writes(with);
            const auto bytes = shard->log->statistics().written_bytes;
            pass(with, spent);
            const bool certified = spent > 1s;
            BOOST_CHECK_EQUAL(writes(with) - before, certified ? 1U : 0U);
            // It is no part of the log.
            BOOST_CHECK_EQUAL(shard->log->statistics().written_bytes, bytes);
            BOOST_CHECK_EQUAL(
              shard->log->statistics().certified, certified ? 1U : 0U);
            lose_power(with, *shard);
            shard->flip(0, last_write(*shard) + 150);
            const auto told = judged(with, *shard);
            if (certified) {
                BOOST_CHECK(told.verdict == journal_verdict::lost);
                BOOST_REQUIRE_EQUAL(told.damage.size(), 1U);
                BOOST_CHECK(
                  told.damage.front().kind == journal_damage_kind::record);
            } else {
                BOOST_CHECK(told.verdict == journal_verdict::sound);
                BOOST_CHECK(told.tail == journal_tail::damaged);
                shard->open();
                BOOST_CHECK_EQUAL(
                  must(shard->log->group(vnode(0)))->last_index().value(), 1U);
                must(shard->close());
            }
        });
}

// A close certifies the last write whenever it comes, once.
SEASTAR_TEST_CASE(a_close_certifies_the_last_write) {
    for (const bool quiet : {false, true})
        co_await simulate([quiet](const simulated& with) {
            auto shard = with.journal(short_files(), all_files());
            shard->create(0);
            if (quiet) pass(with, 2s);
            const auto before = writes(with);
            must(shard->close());
            BOOST_CHECK_EQUAL(writes(with) - before, quiet ? 0U : 1U);
            BOOST_CHECK_EQUAL(shard->log->statistics().certified, 1U);
            shard->end();
            shard->flip(0, last_write(*shard) + 150);
            BOOST_CHECK(judged(with, *shard).verdict == journal_verdict::lost);
        });
}
// A start's own footers say it of what the start found, and nothing more is
// written until something is.
SEASTAR_TEST_CASE(a_journal_that_rests_writes_nothing) {
    return simulate([](const simulated& with) {
        auto shard = with.journal(short_files(), all_files());
        shard->create(0);
        shard->restart();
        const auto before = writes(with);
        pass(with, 60s);
        must(shard->close());
        BOOST_CHECK_EQUAL(writes(with), before);
    });
}

// A second is counted from the last report, and only one follows it.
SEASTAR_TEST_CASE(a_busy_journal_certifies_nothing) {
    return simulate([](const simulated& with) {
        auto shard = with.journal(short_files(), all_files());
        auto log = made(*shard, 0);
        for (unsigned half = 0; half != 120; ++half) {
            log->append_in(log->model.last() + 1, {1});
            pass(with, 500ms);
            BOOST_REQUIRE_EQUAL(shard->log->statistics().certified, 0U);
        }
        pass(with, 501ms);
        BOOST_CHECK_EQUAL(shard->log->statistics().certified, 1U);
        // No footer follows a footer.
        const auto before = writes(with);
        pass(with, 60s);
        BOOST_CHECK_EQUAL(writes(with), before);
        // The other two say what the start did.
        const auto footers = footers_of(*shard, 0);
        BOOST_CHECK_EQUAL(*footers[0].end, last_write(*shard) + unit);
        BOOST_CHECK_EQUAL(*footers[1].end, unit);
        BOOST_CHECK(footers[1] == footers[2]);
        must(shard->close());
    });
}

// Each goes over the one that says least, in a file begun and in one that a
// start went on in, so that what the others say outlives a crash in it.
SEASTAR_TEST_CASE(footers_are_written_in_turn) {
    return simulate([](const simulated& with) {
        auto shard = with.journal(short_files(), all_files());
        auto log = made(*shard, 0);
        const auto rounds = [&](std::uint32_t file, unsigned first) {
            std::vector<std::uint64_t> ends;
            for (unsigned round = 0; round != 5; ++round) {
                log->append_in(log->model.last() + 1, {1});
                pass(with, 2s);
                ends.push_back(last_write(*shard, file) + unit);
                const auto seen = footers_of(*shard, file);
                for (unsigned back = 0; back <= std::min(round, 2U); ++back) {
                    const auto& one
                      = seen[(first + round - back) % journal_footers];
                    BOOST_REQUIRE(one.end);
                    BOOST_REQUIRE_EQUAL(*one.end, ends[round - back]);
                    BOOST_REQUIRE_EQUAL(
                      one.start_number, shard->log->start_number());
                }
            }
        };
        // The first one certified the group's making.
        pass(with, 2s);
        rounds(0, 1);
        // A start goes on after the last of them, which says most.
        shard->restart();
        log->rejoin();
        rounds(0, 0);
        fill_file(*shard, *log);
        rounds(1, 0);
        must(shard->close());
    });
}

// Neither a head without room nor a journal without a free file is left out,
// and a hundred quiet spells take no block of the log.
SEASTAR_TEST_CASE(a_certificate_takes_no_room) {
    co_await simulate([](const simulated& with) {
        auto shard = with.journal(short_files(), all_files());
        auto log = made(*shard, 0);
        const auto records_end = journal_records_end(
          shard->config.file_bytes, byte_count{unit});
        while (shard->log->files_free() != 0)
            fill(*log);
        // Up to the block that the file's seal takes.
        const auto left = [&] { return records_end - content_end(*shard, 3); };
        while (left() > 64_KiB + unit)
            fill(*log);
        while (left() != unit)
            log->append_in(log->model.last() + 1, {1});
        const auto before = shard->log->statistics();
        pass(with, 2s);
        BOOST_CHECK_EQUAL(
          shard->log->statistics().certified, before.certified + 1);
        BOOST_CHECK_EQUAL(*footers_of(*shard, 3)[0].end, records_end - unit);
        must(shard->close());
    });
    co_await simulate([](const simulated& with) {
        auto shard = with.journal(short_files(), all_files());
        auto log = made(*shard, 0);
        const auto from = last_write(*shard);
        for (unsigned spell = 1; spell <= 100; ++spell) {
            log->append_in(log->model.last() + 1, {1});
            pass(with, 2s);
            BOOST_REQUIRE_EQUAL(shard->log->statistics().certified, spell);
        }
        BOOST_CHECK_EQUAL(last_write(*shard), from + 100 * unit);
        BOOST_CHECK_EQUAL(shard->log->statistics().cuts, 0U);
        must(shard->close());
    });
}

// A proposal that comes while a footer is being written is accepted at once and
// waits for that write alone.
SEASTAR_TEST_CASE(a_proposal_waits_for_one_certificate_at_most) {
    return simulate([](const simulated& with) {
        auto shard = with.journal(short_files(), all_files());
        const auto group = shard->create(0);
        const auto before = writes(with);
        while (writes(with) == before)
            BOOST_REQUIRE(with.drive.step().get());
        BOOST_REQUIRE_EQUAL(shard->log->statistics().certified, 0U);
        auto next = offered(*shard, group, 1);
        settle();
        BOOST_CHECK(next->is_accepted());
        BOOST_CHECK_EQUAL(writes(with), before + 1);
        while (shard->log->statistics().certified == 0)
            BOOST_REQUIRE(with.drive.step().get());
        settle();
        BOOST_CHECK_EQUAL(writes(with), before + 2);
        must(report(*shard, *next));
        BOOST_CHECK_EQUAL(writes(with), before + 2);
        next->batch.batch.release_units();
        must(shard->close());
    });
}

// Nor does a batch that waits for another write hold the certificate back.
SEASTAR_TEST_CASE(a_batch_with_no_hurry_leaves_the_last_write_certified) {
    return simulate([](const simulated& with) {
        auto shard = with.journal(short_files(), all_files());
        const auto group = shard->create(0);
        proposal waits{journal_durability::with_next_write};
        waits.batch.batch.put_hard_state(
          group, {log_term{1}, voter(7), log_index{1}, voter(7).replica});
        // It comes while the last write is in flight, and is behind it when
        // that is reported.
        auto last = offered(*shard, group, 1);
        settle();
        BOOST_REQUIRE(!last->is_reported());
        waits.write(*shard);
        settle();
        BOOST_REQUIRE(waits.is_accepted());
        must(report(*shard, *last));
        last->batch.batch.release_units();
        pass(with, 2s);
        BOOST_CHECK(!waits.is_reported());
        BOOST_CHECK_EQUAL(shard->log->statistics().certified, 1U);
        must(shard->close());
        BOOST_CHECK(waits.is_reported());
        BOOST_CHECK_EQUAL(shard->log->statistics().certified, 2U);
        must(waits.reported->get());
    });
}

// The device's failure there is the journal's as anywhere else: told once, with
// nobody waiting, and nothing is accepted after it.
SEASTAR_THREAD_TEST_CASE(a_failed_certificate_ends_the_journal) {
    using runtime::builtin_fault_point;
    std::uint64_t file = 0, nth = 0;
    const auto run = [&](const simulated& with, bool fails) {
        auto shard = with.journal(short_files(), all_files());
        const auto group = shard->create(0);
        pass(with, 2s);
        if (!fails) {
            file = with.object_of(shard->path()).value();
            nth = with.occurrences(
              builtin_fault_point::file_write, shard->path());
            return must(shard->close());
        }
        const auto asked = writes(with);
        BOOST_CHECK_EQUAL(shard->failures_told, 1U);
        BOOST_CHECK_EQUAL(shard->log->statistics().certified, 0U);
        auto late = offered(*shard, group, 1);
        settle();
        BOOST_CHECK(late->refusal() == errc::closed);
        BOOST_CHECK(!shard->close());
        BOOST_CHECK_EQUAL(shard->failures_told, 1U);
        BOOST_CHECK_EQUAL(writes(with), asked);
    };
    simulate([&](const simulated& with) { run(with, false); }).get();
    fixture::environment_options options{.long_run = true};
    options.faults.push_back(
      fixture::fault_at(
        1,
        builtin_fault_point::file_write,
        runtime::fault_object_key::from_u64(file),
        nth,
        runtime::fault_action::file_failure_before_effect,
        runtime::file_failure_detail::device_io));
    simulate(
      [&](const simulated& with) { run(with, true); }, std::move(options))
      .get();
}
