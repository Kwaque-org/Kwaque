#include "src/base/units.h"
#include "src/raft/group_log.h"
#include "src/raft/journal.h"
#include "src/raft/journal_batch.h"
#include "src/raft/tests/journal_contract.h"
#include "src/raft/tests/journal_harness.h"
#include "src/runtime/error.h"
#include "src/runtime/fault.h"
#include "src/runtime/testing/allocation_failures.h"
#include "src/simulation/fake_file.h"
#include "src/simulation/tests/journal_simulation.h"
#include "src/simulation/tests/local_store_fixture.h"
#include "src/storage/device_placement.h"

#include <seastar/testing/thread_test_case.hh>

#include <boost/test/unit_test.hpp>

#include <algorithm>
#include <array>
#include <cstdint>
#include <memory>
#include <optional>
#include <utility>
#include <vector>

// How a journal ends when its device or its memory fails under it: its owner is
// told once, before anybody else, nothing more is written, and a start goes on
// from the last whole write.
namespace {
using namespace kwaque;
using namespace kwaque::raft;
using namespace kwaque::raft::testing;
using namespace kwaque::raft::testing::journal_simulation;
using runtime::builtin_fault_point;
using runtime::fault_action;
using runtime::file_failure_detail;

struct failure_kind final {
    fault_action action;
    file_failure_detail detail;
};
constexpr std::array kinds{
  failure_kind{
    fault_action::file_failure_before_effect, file_failure_detail::device_io},
  failure_kind{
    fault_action::file_failure_after_prefix, file_failure_detail::device_io},
  failure_kind{
    fault_action::file_failure_after_effect, file_failure_detail::device_io},
  failure_kind{
    fault_action::file_failure_before_effect, file_failure_detail::read_only},
  failure_kind{
    fault_action::file_failure_before_effect, file_failure_detail::device_gone},
  failure_kind{
    fault_action::file_failure_before_effect, file_failure_detail::no_space}};

fixture::environment_options failing(
  const failure_kind& kind,
  std::uint64_t nth,
  std::optional<std::uint64_t> object = std::nullopt) {
    fixture::environment_options options{.long_run = true};
    options.faults.push_back(
      fixture::fault_at(
        1,
        builtin_fault_point::file_write,
        object ? std::optional{runtime::fault_object_key::from_u64(*object)}
               : std::nullopt,
        nth,
        kind.action,
        kind.detail));
    return options;
}

// One write in flight and two whole ones behind it, of 60 KB an entry.
constexpr std::uint64_t in_a_write = 4;
proposals three_writes(fake_shard& shard, const group_log_ptr& group) {
    proposals offers;
    offers.push_back(offered(shard, group, 1, 60'000));
    settle();
    for (std::uint64_t i = 0; i != 2 * in_a_write; ++i)
        offers.push_back(offered(shard, group, i + 2, 60'000));
    settle();
    return offers;
}
// Writes that take no two times alike, so that any of them ends first.
fixture::environment_options uneven(fixture::environment_options options) {
    options.write_latency = {{}, runtime::monotonic_duration{1000}};
    return options;
}
void release(proposals& offers) {
    for (auto& offer : offers)
        offer->batch.batch.release_units();
}
} // namespace

SEASTAR_THREAD_TEST_CASE(a_failed_write_is_told_before_any_answer) {
    std::uint64_t before = 0;
    simulate([&before](const simulated& with) {
        auto shard = with.journal(short_files(), all_files());
        const auto group = shard->create(0);
        before = with.occurrences(
          builtin_fault_point::file_write, shard->path());
        auto offers = three_writes(*shard, group);
        const auto writes = shard->log->statistics().writes;
        for (auto& offer : offers)
            must(report(*shard, *offer));
        // The case is what it says.
        BOOST_REQUIRE_EQUAL(shard->log->statistics().writes, writes + 3);
        release(offers);
    }).get();
    // The requests that each of the large ones goes to the device as.
    constexpr auto parts = 256_KiB / request_bytes;
    for (std::uint64_t nth = 1; nth != 2 + 2 * parts; ++nth)
        for (const auto& kind : kinds)
            simulate(
              [&](const simulated& with) {
                  auto shard = with.journal(short_files(), all_files());
                  const auto group = shard->create(0);
                  auto offers = three_writes(*shard, group);
                  const std::uint64_t durable
                    = nth == 1 ? 0 : 1 + (nth - 2) / parts * in_a_write;
                  // A device with no room is not one that failed.
                  const bool of_the_device = kind.detail
                                             != file_failure_detail::no_space;
                  std::uint64_t writes = 0, answered = 0;
                  shard->on_failure =
                    [&](const runtime::first_failure& why) noexcept {
                        BOOST_CHECK(
                          why.error()
                          && storage::fails_device(*why.error())
                               == of_the_device);
                        writes = with.submitted(fake_submission_kind::write);
                        for (auto i = durable; i != offers.size(); ++i)
                            answered += offers[i]->is_reported() ? 1 : 0;
                    };
                  for (std::uint64_t i = 0; i != offers.size(); ++i) {
                      const auto told = report(*shard, *offers[i]);
                      BOOST_CHECK_EQUAL(told.has_value(), i < durable);
                  }
                  BOOST_CHECK_EQUAL(shard->failures_told, 1U);
                  BOOST_CHECK_EQUAL(answered, 0U);
                  BOOST_CHECK_EQUAL(
                    shard->latch->failure().has_value(), of_the_device);
                  auto late = offered(*shard, group, 50);
                  settle();
                  BOOST_CHECK(late->refusal() == errc::closed);
                  BOOST_CHECK(!shard->close());
                  BOOST_CHECK_EQUAL(shard->failures_told, 1U);
                  BOOST_CHECK_EQUAL(
                    with.submitted(fake_submission_kind::write), writes);
                  release(offers);
                  shard->end();
                  shard->open();
                  const auto found = must(shard->log->group(vnode(0)));
                  // The configuration, and what was durable; or the write
                  // of which only the end was not told.
                  const auto last = found->last_index().value();
                  const auto whole = nth == 1 ? 1 : in_a_write;
                  BOOST_CHECK(
                    last == 1 + durable
                    || (kind.action == fault_action::file_failure_after_effect && last == 1 + durable + whole));
              },
              failing(kind, before + nth))
              .get();
}

// A file is left by two more writes: the first one of the next file, and the
// seal beside the first batches there. If either fails, those batches are not
// answered.
SEASTAR_THREAD_TEST_CASE(a_failed_cut_is_told) {
    // The file as the device knows it, and the write of it.
    struct place final {
        std::uint64_t object, nth;
    };
    std::array<place, 2> writes{};
    const auto run = [&](const simulated& with, bool fails) {
        auto shard = with.journal(short_files(), all_files());
        auto log = made(*shard, 0);
        const auto count = [&](std::uint32_t file) {
            return with.occurrences(
              builtin_fault_point::file_write, shard->path(file));
        };
        const auto object = [&](std::uint32_t file) {
            return with.object_of(shard->path(file)).value();
        };
        if (!fails) writes[0] = {object(1), count(1) + 1};
        std::uint64_t answered = log->model.last();
        for (std::uint64_t seed = 1;
             shard->log->files_in_use() == 1 && !shard->log->failure().failed();
             ++seed) {
            auto offer = offered(*shard, log->group, seed, 60'000);
            const auto told = report(*shard, *offer);
            offer->batch.batch.release_units();
            if (told) ++answered;
            BOOST_CHECK_EQUAL(
              told.has_value(), !shard->log->failure().failed());
        }
        if (!fails) writes[1] = {object(0), count(0)};
        BOOST_CHECK_EQUAL(shard->failures_told, fails ? 1U : 0U);
        if (!fails) return;
        shard->end();
        shard->open();
        const auto found = must(shard->log->group(vnode(0)));
        BOOST_CHECK_GE(found->last_index().value(), answered);
        BOOST_CHECK_LE(found->last_index().value(), answered + 1);
    };
    simulate([&](const simulated& with) { run(with, false); }).get();
    for (const auto& at : writes)
        for (const auto& kind : kinds)
            simulate(
              [&](const simulated& with) { run(with, true); },
              failing(kind, at.nth, at.object))
              .get();
}

// A file given back whose zeroing fails is the device's failure like any other:
// each of its three writes, with nobody waiting for one.
SEASTAR_THREAD_TEST_CASE(a_failed_zeroing_is_told) {
    std::uint64_t before = 0, last = 0;
    const auto run = [&](const simulated& with, bool fails) {
        auto shard = with.journal(short_files(), all_files());
        auto log = made(*shard, 0);
        fill_file(*shard, *log);
        settle();
        const auto writes = [&] {
            return with.occurrences(
              builtin_fault_point::file_write, shard->path());
        };
        if (!fails) before = writes();
        const auto marker = log->model.taken(log->model.last() - 1);
        staged_batch gives_back;
        gives_back.batch.mark_snapshot(log->group, marker);
        gives_back.batch.compact(log->group, marker.snapshot.last_index);
        must(shard->write(gives_back));
        while (with.drive.step().get()) {
        }
        BOOST_CHECK_EQUAL(shard->failures_told, fails ? 1U : 0U);
        if (fails) {
            BOOST_CHECK(shard->log->failure().failed());
            auto late = offered(*shard, log->group, 50);
            settle();
            BOOST_CHECK(late->refusal() == errc::closed);
            shard->end();
            shard->open();
            while (with.drive.step().get()) {
            }
            BOOST_CHECK_EQUAL(shard->failures_told, 1U);
        } else {
            last = writes();
        }
        BOOST_CHECK_EQUAL(shard->log->files_free(), 3U);
    };
    simulate([&](const simulated& with) { run(with, false); }).get();
    BOOST_REQUIRE_GE(last, before + 3);
    for (const auto nth : {before + 1, before + 2, last})
        simulate(
          [&](const simulated& with) { run(with, true); },
          failing(kinds[0], nth))
          .get();
}

// Nor is anything written after it by the writer, which may be beginning a file
// just then, for commands that wait for no file to be zeroed.
SEASTAR_THREAD_TEST_CASE(a_failed_zeroing_stops_the_writer) {
    std::uint64_t beside = 0;
    // How full the head is as the file before it is given back.
    for (std::uint64_t room = 0; room != 5; ++room) {
        std::uint64_t object = 0, before = 0, last = 0;
        const auto run = [&](const simulated& with, bool fails) {
            auto shard = with.journal(short_files(), all_files());
            auto log = made(*shard, 0);
            fill_file(*shard, *log);
            const auto entries = log->model.last();
            for (auto more = entries - 2 - room; more != 0; --more)
                fill(*log);
            // One entry more than a file takes after its first write.
            if (shard->log->files_in_use() != 2) return;
            const auto count = [&] {
                return with.occurrences(
                  builtin_fault_point::file_write, shard->path());
            };
            if (!fails) {
                object = with.object_of(shard->path()).value();
                before = count();
            }
            std::uint64_t writes = 0;
            shard->on_failure = [&](const runtime::first_failure&) noexcept {
                writes = with.submitted(fake_submission_kind::write);
                beside += shard->log->files_in_use() == 2 ? 1 : 0;
            };
            staged_batch gives_back;
            const auto marker = log->model.taken(log->model.last() - 1);
            gives_back.batch.mark_snapshot(log->group, marker);
            gives_back.batch.compact(log->group, marker.snapshot.last_index);
            auto taken = shard->log->write(gives_back.batch);
            auto told = gives_back.batch.reported();
            proposals offers;
            for (std::uint64_t i = 0; i != 6; ++i)
                offers.push_back(offered(
                  *shard, log->group, i + 1, 60'000, journal_lane::freeing));
            while (with.drive.step().get()) {
            }
            must(taken.get());
            must(told.get());
            if (!fails) last = count();
            BOOST_CHECK_EQUAL(shard->failures_told, fails ? 1U : 0U);
            if (fails)
                BOOST_CHECK_EQUAL(
                  with.submitted(fake_submission_kind::write), writes);
            release(offers);
            shard->end();
        };
        simulate(
          [&](const simulated& with) { run(with, false); },
          uneven({.long_run = true}))
          .get();
        for (auto nth = before + 1; nth <= last; ++nth)
            simulate(
              [&](const simulated& with) { run(with, true); },
              uneven(failing(kinds.back(), nth, object)))
              .get();
    }
    BOOST_CHECK_GT(beside, 0U);
}

// Nor is what is left of a file being zeroed, though most of it is one write.
SEASTAR_THREAD_TEST_CASE(a_failed_write_stops_the_zeros) {
    std::uint64_t object = 0, before = 0, beside = 0;
    const auto run = [&](const simulated& with, bool fails) {
        auto config = small_journal();
        config.file_bytes = byte_count{5_MiB};
        auto shard = with.journal(config, all_files());
        auto log = made(*shard, 0);
        fill_file(*shard, *log);
        const auto zeroed = shard->log->statistics().zeroed;
        staged_batch gives_back;
        const auto marker = log->model.taken(log->model.last() - 1);
        gives_back.batch.mark_snapshot(log->group, marker);
        gives_back.batch.compact(log->group, marker.snapshot.last_index);
        must(shard->write(gives_back));
        if (!fails) {
            object = with.object_of(shard->path(1)).value();
            before = with.occurrences(
              builtin_fault_point::file_write, shard->path(1));
        }
        std::uint64_t writes = 0;
        shard->on_failure = [&](const runtime::first_failure&) noexcept {
            writes = with.submitted(fake_submission_kind::write);
            beside += shard->log->statistics().zeroed == zeroed ? 1 : 0;
        };
        proposals offers;
        for (std::uint64_t i = 0; i != 6; ++i)
            offers.push_back(offered(
              *shard, log->group, i + 1, 60'000, journal_lane::freeing));
        while (with.drive.step().get()) {
        }
        BOOST_CHECK_EQUAL(shard->failures_told, fails ? 1U : 0U);
        if (fails)
            BOOST_CHECK_EQUAL(
              with.submitted(fake_submission_kind::write), writes);
        release(offers);
        shard->end();
    };
    simulate(
      [&](const simulated& with) { run(with, false); },
      uneven({.long_run = true}))
      .get();
    for (auto nth = before + 1; nth != before + 4; ++nth)
        simulate(
          [&](const simulated& with) { run(with, true); },
          uneven(failing(kinds.back(), nth, object)))
          .get();
    BOOST_CHECK_GT(beside, 0U);
}

// Where the groups fill more than one write of the file that is begun, the next
// one is not made either.
SEASTAR_THREAD_TEST_CASE(a_failed_zeroing_stops_a_file_begun_in_parts) {
    std::uint64_t object = 0, before = 0, first = 0, last = 0, beginning = 0;
    // Entries that the second file takes behind what it begins with.
    std::uint64_t fits = 0;
    // Every write takes as long, so that several of zeros end beside each part.
    const auto even = [](fixture::environment_options options) {
        constexpr runtime::monotonic_duration each{1000};
        options.write_latency = {each, each};
        return options;
    };
    const auto run = [&](const simulated& with, bool fails) {
        auto config = small_journal();
        config.cohort_bytes = byte_count{128_KiB};
        config.pending_proposal_bytes = byte_count{1_MiB};
        config.file_bytes = byte_count{5_MiB};
        auto shard = with.journal(config, all_files());
        auto log = made(*shard, 0);
        // As many members as a group may have.
        group_configuration::lists lists;
        for (std::uint8_t i = 0; i != maximum_configuration_voters; ++i) {
            lists.voters.push_back(voter(static_cast<std::uint8_t>(i + 1)));
            lists.outgoing.push_back(voter(static_cast<std::uint8_t>(i + 33)));
            lists.learners.push_back(voter(static_cast<std::uint8_t>(i + 65)));
        }
        const auto many = group_configuration::make(lists).value();
        // They are in what a file begins with once a snapshot holds them, and
        // then no entry of theirs holds a file.
        for (std::uint32_t number = 1; number != 256; ++number) {
            twin group{*shard, number};
            group.reading(false);
            group.create(1, {configured(1, many)});
            group.snapshot(1);
            group.compact(1);
        }
        // The first file is given back while the second one is left.
        fill_file(*shard, *log);
        const auto cuts = shard->log->statistics().cuts;
        if (fits == 0) {
            for (; shard->log->statistics().cuts == cuts; ++fits)
                fill(*log);
            shard->end();
            return;
        }
        // A few writes before it is full, by when the zeros are on their way.
        for (std::uint64_t i = 0; i != fits - 9; ++i)
            fill(*log);
        BOOST_REQUIRE_EQUAL(shard->log->statistics().cuts, cuts);
        staged_batch gives_back;
        const auto marker = log->model.taken(log->model.last() - 1);
        gives_back.batch.mark_snapshot(log->group, marker);
        gives_back.batch.compact(log->group, marker.snapshot.last_index);
        const auto count = [&] {
            return with.occurrences(
              builtin_fault_point::file_write, shard->path());
        };
        if (!fails) {
            object = with.object_of(shard->path()).value();
            before = count();
        }
        // The new file is there, and its cut not counted yet.
        const auto begins = [&, free = shard->log->files_free()] {
            return shard->log->files_free() < free
                   && shard->log->statistics().cuts == cuts;
        };
        std::uint64_t writes = 0;
        shard->on_failure = [&](const runtime::first_failure&) noexcept {
            writes = with.submitted(fake_submission_kind::write);
            beginning += begins() ? 1 : 0;
        };
        auto taken = shard->log->write(gives_back.batch);
        auto told = gives_back.batch.reported();
        proposals offers;
        for (std::uint64_t i = 0; i != 14; ++i)
            offers.push_back(offered(
              *shard, log->group, i + 1, 60'000, journal_lane::freeing));
        while (with.drive.step().get()) {
            if (fails || !begins()) continue;
            if (first == 0) first = count();
            last = count();
        }
        must(taken.get());
        must(told.get());
        BOOST_CHECK_EQUAL(shard->failures_told, fails ? 1U : 0U);
        if (fails)
            BOOST_CHECK_EQUAL(
              with.submitted(fake_submission_kind::write), writes);
        release(offers);
        shard->end();
    };
    for (unsigned i = 0; i != 2; ++i)
        simulate(
          [&](const simulated& with) { run(with, false); },
          even({.long_run = true}))
          .get();
    // The writes of zeros that were in flight meanwhile.
    BOOST_REQUIRE_GT(first, before);
    for (auto nth = std::max(first, before + 4) - 3; nth < last + 2; nth += 2)
        simulate(
          [&](const simulated& with) { run(with, true); },
          even(failing(kinds.back(), nth, object)))
          .get();
    BOOST_TEST_MESSAGE(beginning << " failed while a file was begun");
    BOOST_CHECK_GT(beginning, 2U);
}

// What ends with the journal's own close is no failure of it: neither a zeroing
// that is stopped, nor a proposal that waits.
SEASTAR_THREAD_TEST_CASE(a_close_is_not_told) {
    simulate([](const simulated& with) {
        auto shard = with.journal(short_files(), all_files());
        auto log = made(*shard, 0);
        fill_file(*shard, *log);
        const auto marker = log->model.taken(log->model.last() - 1);
        staged_batch gives_back;
        gives_back.batch.mark_snapshot(log->group, marker);
        gives_back.batch.compact(log->group, marker.snapshot.last_index);
        must(shard->write(gives_back));
        BOOST_CHECK_LT(shard->log->files_free(), 3U);
        must(shard->close());
        BOOST_CHECK_EQUAL(shard->failures_told, 0U);
    }).get();
}

// Memory refused to what was accepted ends the journal, and is told as what it
// is: no device failed.
SEASTAR_THREAD_TEST_CASE(refused_memory_is_told_as_no_failure_of_the_device) {
    if (!runtime::testing::allocation_failures_available) return;
    std::uint64_t ended = 0;
    for (std::uint64_t at = 0, points = 1; at < points; ++at)
        simulate([&](const simulated& with) {
            auto shard = with.journal(short_files(), all_files());
            const auto group = shard->create(0);
            auto offer = std::make_unique<proposal>();
            offer->batch.append(group, std::nullopt, {command(1, 1)});
            offer->offer(*shard);
            runtime::testing::allocation_window window{at};
            window.open();
            while (with.drive.step().get()) {
            }
            window.close();
            points = window.points();
            const auto told = report(*shard, *offer);
            // The footer that certifies it may be what found no memory.
            const auto& failure = shard->log->failure();
            BOOST_CHECK(told || failure.failed());
            BOOST_CHECK_EQUAL(shard->failures_told, failure.failed() ? 1U : 0U);
            if (failure.failed()) {
                ++ended;
                BOOST_CHECK(
                  storage::detail::settled(failure).error().code()
                  == errc::resource_exhausted);
                BOOST_CHECK(!shard->latch->failure());
            }
            offer->batch.batch.release_units();
            static_cast<void>(shard->close());
        }).get();
    BOOST_CHECK_GT(ended, 0U);
}
