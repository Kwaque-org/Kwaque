#include "src/base/units.h"
#include "src/simulation/environment.h"
#include "src/simulation/fake_file.h"
#include "src/simulation/fake_file_test_support.h"
#include "src/simulation/tests/engine_history_fixture.h"
#include "src/simulation/tests/local_store_fixture.h"
#include "src/simulation/virtual_time.h"
#include "src/storage/local_paths.h"
#include "src/storage/local_store_config.h"
#include "src/storage/tests/engine_history.h"
#include "src/storage/tests/engine_history_contract.h"
#include "src/storage/tests/engine_ledger.h"
#include "src/storage/tests/local_append_contract.h"
#include "src/storage/tests/local_store_contract.h"

#include <seastar/core/future.hh>
#include <seastar/testing/test_case.hh>

#include <boost/test/unit_test.hpp>

#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <ios>
#include <limits>
#include <map>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <type_traits>
#include <utility>
#include <vector>

namespace {
using namespace kwaque;
using namespace kwaque::simulation;
using namespace kwaque::storage;
using namespace kwaque::storage::testing::store_contract;
using namespace kwaque::simulation::testing::local_store_fixture;
using simulation::testing::engine_history_fixture::image;
namespace histories = kwaque::storage::testing::engine_history_contract;
using storage::testing::engine_history;
using storage::testing::engine_ledger;
using storage::testing::history_op;
using storage::testing::history_survival;
using verdict = engine_ledger::verdict;

// What one run saw at its crashes: the names pending as each was taken, and
// the image each left; and the image the whole run left.
struct seen final {
    std::vector<std::size_t> pending;
    std::vector<std::uint64_t> images;
    std::uint64_t last{0};
};
// A file whose end a device lost: the first segment's data file, or the
// WAL head, and the bytes left of it.
struct cut_back final {
    enum class file : std::uint8_t { segment, wal };
    file which{file::segment};
    std::uint64_t bytes{0};
};
// The one WAL file a store holds that never rotated.
canonical_fake_path
wal_head(fake_file_system& files, const local_device_spec& spec) {
    const auto buckets = take(
      take(local_paths::make(spec.root)).buckets(0, local_bucket_kind::wal));
    const auto under = take(
      fake_file_test_access::resolve(files, buckets.value()));
    std::optional<canonical_fake_path> found;
    for (const auto& bucket : take(fake_file_test_access::list(files, under))) {
        const auto directory = buckets.value() + "/" + bucket.name;
        const auto held = take(
          fake_file_test_access::resolve(files, directory));
        for (const auto& entry :
             take(fake_file_test_access::list(files, held))) {
            if (!entry.name.ends_with(".wal")) continue;
            BOOST_REQUIRE(!found);
            found = take(
              fake_file_test_access::resolve(
                files, directory + "/" + entry.name));
        }
    }
    BOOST_REQUIRE(found);
    return *found;
}
// One run of a history over a store of its own. With `cut`, a file is cut back
// before each start that follows a crash, as a device that lost what was
// written past its bytes would leave it.
seastar::future<histories::history_report> run_one(
  const engine_history& history,
  histories::history_cuts cuts,
  seen* crashes = nullptr,
  std::optional<cut_back> cut = std::nullopt,
  histories::history_settings settings = {}) {
    simulation::testing::engine_history_fixture::around looked;
    looked.crashing = [crashes](fake_file_system& files, std::uint32_t) {
        if (crashes)
            crashes->pending.push_back(
              fake_file_test_access::pending_namespace_groups(files));
    };
    looked.starting =
      [crashes, cut](
        fake_file_system& files, const local_device_spec& spec, std::uint32_t) {
          if (crashes) crashes->images.push_back(image(files));
          if (!cut) return;
          const auto held
            = cut->which == cut_back::file::wal
                ? wal_head(files, spec)
                : take(
                    fake_file_test_access::resolve(
                      files,
                      storage::testing::local_append_contract::segment_path(
                        spec, 1)
                        .value()));
          BOOST_REQUIRE_GT(
            take(fake_file_test_access::visible_size(files, held)), cut->bytes);
          take(fake_file_test_access::truncate(files, held, cut->bytes));
      };
    looked.over = [crashes](fake_file_system& files) {
        if (crashes) crashes->last = image(files);
    };
    co_return co_await simulation::testing::engine_history_fixture::run(
      history, cuts, std::move(looked), false, std::move(settings));
}
void holds(const histories::history_report& report, const std::string& what) {
    BOOST_REQUIRE_MESSAGE(
      report.verdict == verdict::holds,
      what << ": verdict " << static_cast<unsigned>(report.verdict) << " about "
           << report.about);
}

// A history and where what it tests begins: the operations before `from`
// only set it up, and no crash is taken in them.
struct tested final {
    engine_history history;
    std::size_t from;
};
// Two segments, then a group of requests over both.
tested appended() { return {storage::testing::appended_history(), 2}; }
// One segment's small, large and small request, each in its own place.
tested placed() { return {storage::testing::placed_history(), 1}; }
// A segment with requests, then another that follows it while it seals,
// and a checkpoint.
tested rolled() { return {storage::testing::rolled_history(), 3}; }
// A segment with requests, then its seal, a checkpoint and its removal.
tested removed() { return {storage::testing::removed_history(), 3}; }

// Every cut is taken, and a history is cut from its first operation, only
// when that is asked for: it takes many times what a sample does.
bool whole_sweeps() { return std::getenv("KWAQUE_FULL_SWEEPS") != nullptr; }

// One cut of a sweep: where it was taken, what the crash left, and what the
// start after it changed, sealed and removed.
struct taken final {
    std::uint64_t cut;
    std::size_t pending;
    std::uint64_t image;
    std::uint64_t after;
    std::uint32_t sealed;
    std::uint32_t temporaries;
};
// A history's first life cut after its device's changes, each cut a store of
// its own: every cut when the whole is asked for, otherwise `sample` of them.
seastar::future<std::vector<taken>> sweep(
  const engine_history& history,
  std::size_t from,
  std::uint64_t sample,
  bool leading = false) {
    histories::history_cuts cuts;
    cuts.from = whole_sweeps() ? 0 : from;
    const auto uncut = co_await run_one(history, cuts);
    holds(uncut, "the uncut history");
    BOOST_REQUIRE(!uncut.reached[0]);
    const bool every = whole_sweeps() || leading;
    const auto last = whole_sweeps() || !leading
                        ? uncut.changes[0]
                        : std::min(uncut.changes[0], sample - 1);
    const auto apart = every
                         ? 1
                         : std::max<std::uint64_t>(1, (last + sample) / sample);
    std::vector<taken> all;
    for (std::uint64_t cut = 0; cut <= last; cut += apart) {
        seen one;
        cuts.at[0] = cut;
        const auto report = co_await run_one(history, cuts, &one);
        holds(report, "cut " + std::to_string(cut));
        // A run that took fewer changes than the uncut one ends the sweep.
        if (!report.reached[0]) break;
        BOOST_REQUIRE(
          report.lives == 2 && one.pending.size() == 1
          && one.images.size() == 1);
        all.push_back(
          {cut,
           one.pending[0],
           one.images[0],
           report.changes[1],
           report.recovered_sealed,
           report.temporaries});
    }
    co_return all;
}
} // namespace

// After a clean restart the sealed segment is read through a session and the
// other is removed as what it is.
SEASTAR_TEST_CASE(engine_history_fake_a_life_is_read_back) {
    const auto report = co_await run_one(
      storage::testing::whole_life_history(), {});
    holds(report, "the uncut history");
    BOOST_CHECK_EQUAL(report.lives, 2U);
    BOOST_CHECK(!report.reached[0] && !report.reached[1]);
}

// What a run's ledger was told is enough to check what the run left, with
// nothing else of the run at hand.
SEASTAR_TEST_CASE(engine_history_fake_a_store_is_checked_from_what_was_told) {
    const engine_history history{
      {},
      {{history_op::create},
       {history_op::append, 0, 1},
       {history_op::settle},
       {history_op::create},
       {history_op::seal, 0},
       {history_op::checkpoint},
       {history_op::append, 0, 1},
       {history_op::settle}}};
    co_await with_reserved_store(
      [&](
        auto& files,
        auto& owner,
        auto& spec,
        auto& budget,
        auto& reserve,
        auto drive,
        auto& timer) -> seastar::future<> {
          using run_type = histories::history_run<
            simulation::monotonic_clock,
            std::remove_reference_t<decltype(files)>,
            std::remove_reference_t<decltype(owner)>,
            decltype(drive),
            std::remove_reference_t<decltype(timer)>,
            one_event>;
          const auto checked =
            [&](
              const std::vector<std::string>& lines,
              std::size_t answered) -> seastar::future<verdict> {
              run_type check{
                files,
                owner,
                spec,
                budget,
                reserve,
                drive,
                timer,
                one_event{&drive.events}};
              const auto report = co_await check.check(lines, answered);
              co_return report.verdict;
          };
          std::vector<std::string> told;
          // Where in `told` each acknowledgement came.
          std::vector<std::size_t> marks;
          {
              histories::history_hooks hooks;
              hooks.told = [&told](const std::string& text) {
                  told.push_back(text);
              };
              hooks.acknowledged = [&told, &marks] {
                  marks.push_back(told.size());
                  return seastar::make_ready_future<>();
              };
              run_type run{
                files,
                owner,
                spec,
                budget,
                reserve,
                drive,
                timer,
                one_event{&drive.events}};
              holds(
                co_await run.run(history, {}, std::move(hooks)),
                "the run that is told");
          }
          // Two creations, four requests, a seal and the stop.
          BOOST_REQUIRE_EQUAL(marks.size(), 8U);
          BOOST_REQUIRE_EQUAL(marks.back(), told.size());
          BOOST_CHECK(co_await checked(told, told.size()) == verdict::holds);
          // The seal was the fifth acknowledgement; the last two requests
          // were offered after it.
          BOOST_CHECK(co_await checked(told, marks[4]) == verdict::holds);
          // A fifth request, reported durable far past where the second
          // segment's file ends.
          auto more = told;
          more.emplace_back("offer 2 199 a5");
          more.emplace_back("accepted 4");
          more.emplace_back("durable 4 1099511627776 a5a5a5a5");
          BOOST_CHECK(co_await checked(more, more.size()) == verdict::lost);
      });
}

SEASTAR_TEST_CASE(engine_history_fake_runs_from_its_bytes) {
    const auto bytes = storage::testing::encode_history(rolled().history);
    const auto decoded = storage::testing::decode_history(bytes);
    BOOST_REQUIRE(decoded == rolled().history);
    seen once, again;
    const auto first = co_await run_one(decoded, {}, &once);
    const auto second = co_await run_one(decoded, {}, &again);
    holds(first, "the decoded history");
    BOOST_CHECK_EQUAL(first.lives, second.lives);
    BOOST_CHECK_EQUAL(once.last, again.last);
}

// Every request reported durable is read back after a cut at any change, with
// none, all or half of the unsynced data surviving the crash.
SEASTAR_TEST_CASE(engine_history_fake_crash_at_every_cut) {
    for (const auto& one : {appended(), placed(), rolled(), removed()}) {
        const auto all = co_await sweep(one.history, one.from, 48);
        // Some cut left a segment unsealed that was then sealed, and some left
        // a temporary that the start removed.
        BOOST_CHECK_GT(all.size(), 4U);
        BOOST_CHECK(std::ranges::any_of(all, [](const taken& cut) {
            return cut.sealed != 0;
        }));
        const auto left = [](const std::vector<taken>& cuts) {
            return std::ranges::any_of(
              cuts, [](const taken& cut) { return cut.temporaries != 0; });
        };
        bool removed = left(all);
        for (const auto kept :
             {history_survival::all, history_survival::data}) {
            auto history = one.history;
            history.header.survival = kept;
            removed = left(co_await sweep(history, one.from, 6)) || removed;
        }
        BOOST_CHECK(removed);
    }
}

// Each write in flight laid with one bit flipped: a start finds a damaged write
// only where the WAL or a segment ends, and keeps every request it reported
// durable.
SEASTAR_TEST_CASE(engine_history_fake_damaged_writes_at_every_cut) {
    for (const auto& one : {appended(), placed(), rolled(), removed()}) {
        auto history = one.history;
        history.header.survival = history_survival::damaged;
        const auto all = co_await sweep(history, one.from, 48);
        BOOST_CHECK_GT(all.size(), 4U);
    }
}

// The start after a crash is cut too, crashed, started again and read back.
SEASTAR_TEST_CASE(engine_history_fake_restart_crash_once_an_image) {
    for (const auto& one : {appended(), placed()}) {
        const auto all = co_await sweep(one.history, one.from, 48);
        std::map<std::uint64_t, taken> first;
        for (const auto& cut : all)
            first.try_emplace(cut.image, cut);
        BOOST_TEST_MESSAGE(
          all.size() << " cuts left " << first.size() << " stores");
        BOOST_REQUIRE_LE(first.size(), 256U);
        std::size_t stores = 0;
        for (const auto& [left, cut] : first) {
            static_cast<void>(left);
            if (!whole_sweeps() && stores++ == 6) break;
            const auto apart = whole_sweeps() ? 1
                                              : std::max<std::uint64_t>(
                                                  1, (cut.after + 6) / 6);
            for (std::uint64_t again = 0; again <= cut.after; again += apart) {
                histories::history_cuts cuts;
                cuts.from = whole_sweeps() ? 0 : one.from;
                cuts.at[0] = cut.cut;
                cuts.at[1] = again;
                const auto report = co_await run_one(one.history, cuts);
                holds(
                  report,
                  "cut " + std::to_string(cut.cut) + " then "
                    + std::to_string(again));
                if (!report.reached[1]) break;
                BOOST_REQUIRE_EQUAL(report.lives, 3U);
            }
        }
    }
}

// At each cut taken with names pending, every choice of which of them survive
// is run when they are at most six.
SEASTAR_TEST_CASE(engine_history_fake_names_survive_one_by_one) {
    auto one = removed();
    one.history.header.survival = history_survival::names;
    // The removal alone, and its first cuts one after another: the ones
    // between its rename and the sync that follows are among them.
    const std::size_t from = one.history.operations.size() - 1;
    const auto none = co_await sweep(one.history, from, 16, true);
    std::size_t chosen = 0;
    for (const auto& cut : none) {
        const auto pending = std::min<std::size_t>(cut.pending, 56);
        if (pending == 0) continue;
        std::vector<std::uint64_t> masks;
        if (pending <= 6) {
            for (std::uint64_t mask = 1; mask != (1ULL << pending); ++mask)
                masks.push_back(mask);
        } else {
            const auto every = (1ULL << pending) - 1;
            masks.push_back(every);
            for (std::size_t bit = 0; bit != pending; ++bit) {
                masks.push_back(1ULL << bit);
                masks.push_back(every ^ (1ULL << bit));
            }
        }
        histories::history_cuts cuts;
        cuts.from = whole_sweeps() ? 0 : from;
        cuts.at[0] = cut.cut;
        for (const auto mask : masks) {
            if (!whole_sweeps() && chosen == 16) break;
            auto history = one.history;
            history.header.names = mask;
            const auto report = co_await run_one(history, cuts);
            holds(
              report,
              "cut " + std::to_string(cut.cut) + " with names "
                + std::to_string(mask));
            ++chosen;
        }
    }
    // Some cut of the removal is taken between a name and its sync.
    BOOST_CHECK_GT(chosen, 0U);
}

// A lost segment-placed block that nothing else holds is reported missing by
// the ledger.
SEASTAR_TEST_CASE(engine_history_fake_a_lost_segment_placed_block_is_reported) {
    const engine_history history{
      {},
      {{history_op::create},
       {history_op::append, 0, 1, 0x40},
       {history_op::settle},
       {history_op::crash}}};
    // Its header fills the file's first unit; the first block follows it.
    const auto report = co_await run_one(
      history, {}, nullptr, cut_back{cut_back::file::segment, 8192});
    BOOST_CHECK(report.verdict == verdict::lost);
    BOOST_CHECK_EQUAL(report.lives, 2U);
}

// The start writes lost WAL-placed blocks back from their WAL copies; with the
// WAL head cut back too, the ledger says they are missing.
SEASTAR_TEST_CASE(engine_history_fake_a_lost_wal_placed_block_is_reported) {
    const engine_history history{
      {},
      {{history_op::create},
       {history_op::append, 0, 1},
       {history_op::settle},
       {history_op::crash}}};
    holds(co_await run_one(history, {}), "the run lost at the crash");
    const auto report = co_await run_one(
      history, {}, nullptr, cut_back{cut_back::file::wal, 8192});
    BOOST_CHECK(report.verdict == verdict::lost);
    BOOST_CHECK_EQUAL(report.lives, 2U);
}

// A start reads the WAL's files in order and writes each request into its
// segment where its receipt said before it serves.
SEASTAR_TEST_CASE(engine_history_fake_reported_across_wal_files) {
    const engine_history history{
      {},
      {{history_op::create},
       {history_op::append, 0, 3, 0x40},
       {history_op::settle},
       {history_op::append, 0, 3, 0x40},
       {history_op::settle},
       {history_op::crash}}};
    histories::history_settings settings;
    settings.engine.append.segment_placement_bytes = byte_count{
      std::numeric_limits<std::uint64_t>::max()};
    settings.engine.append.held_run_bytes = byte_count{256_KiB};
    settings.engine.wal.capacity_bytes = byte_count{64_KiB};
    const auto uncut = co_await run_one(
      history, {}, nullptr, std::nullopt, settings);
    holds(uncut, "the uncut history");
    BOOST_REQUIRE_EQUAL(uncut.lives, 2U);
    histories::history_cuts cuts;
    cuts.from = 1;
    // The same with no crash, for the changes there are to cut after.
    auto stopped = history;
    stopped.operations.pop_back();
    const auto changes = co_await run_one(
      stopped, cuts, nullptr, std::nullopt, settings);
    holds(changes, "the history with no crash");
    const auto apart = whole_sweeps() ? 1
                                      : std::max<std::uint64_t>(
                                          1, (changes.changes[0] + 12) / 12);
    for (std::uint64_t cut = 0; cut <= changes.changes[0]; cut += apart) {
        cuts.at[0] = cut;
        const auto report = co_await run_one(
          history, cuts, nullptr, std::nullopt, settings);
        holds(report, "cut " + std::to_string(cut));
        if (!report.reached[0]) break;
    }
}

// WAL successors and spares cut after every change: a body no rotation named is
// taken in as a spare, a named successor no control record pins is passed over,
// and a spare whose rename was lost is taken in again.
SEASTAR_TEST_CASE(engine_history_fake_wal_successors_cut) {
    const engine_history history{
      {},
      {{history_op::create},
       {history_op::append, 0, 3, 0x40},
       {history_op::settle},
       {history_op::checkpoint},
       {history_op::append, 0, 3, 0x40},
       {history_op::settle},
       {history_op::checkpoint},
       {history_op::append, 0, 3, 0x40},
       {history_op::settle}}};
    histories::history_settings settings;
    settings.engine.wal
      = storage::testing::wal_writer_contract::with_defaults();
    settings.engine.wal.capacity_bytes = byte_count{64_KiB};
    settings.engine.append.segment_placement_bytes = byte_count{
      std::numeric_limits<std::uint64_t>::max()};
    settings.engine.append.held_run_bytes = byte_count{256_KiB};
    // The names the WAL's directories hold as a crash is taken, and whether
    // a body is among them under a temporary name, and a spare.
    struct held final {
        std::uint64_t bodies{0}, spares{0};
        std::string names;
    };
    const auto look = [](fake_file_system& files, held& seen) {
        const auto paths = take(
          local_paths::make(take(runtime::file_path::make("/kwaque/store"))));
        const auto names = [&files](const std::string& directory) {
            std::vector<std::string> out;
            const auto at = fake_file_test_access::resolve(files, directory);
            if (!at) return out;
            const auto listed = fake_file_test_access::list(files, *at);
            if (!listed) return out;
            for (const auto& entry : *listed)
                out.push_back(entry.name);
            return out;
        };
        const auto root
          = take(paths.buckets(0, local_bucket_kind::wal)).value();
        seen.names.clear();
        bool body = false;
        for (const auto& bucket : names(root))
            for (const auto& name : names(root + "/" + bucket)) {
                body |= name.contains(".tmp-");
                seen.names += name + " ";
            }
        const auto spares = names(
          take(paths.spares(0, local_spare_kind::wal)).value());
        for (const auto& name : spares)
            seen.names += name + " ";
        seen.bodies += body ? 1 : 0;
        seen.spares += spares.empty() ? 0 : 1;
    };
    const auto cut_at =
      [&](const engine_history& run, histories::history_cuts cuts, held* seen) {
          simulation::testing::engine_history_fixture::around looked;
          looked.crashing = [&look,
                             seen](fake_file_system& files, std::uint32_t) {
              if (seen) look(files, *seen);
          };
          return simulation::testing::engine_history_fixture::run(
            run, cuts, std::move(looked), true, settings);
      };
    histories::history_cuts cuts;
    cuts.from = 1;
    const auto uncut = co_await cut_at(history, cuts, nullptr);
    holds(uncut, "the uncut history");
    for (const auto& [kept, sample] :
         {std::pair{history_survival::none, 48U},
          std::pair{history_survival::all, 12U}}) {
        auto survived = history;
        survived.header.survival = kept;
        const auto apart = whole_sweeps()
                             ? 1
                             : std::max<std::uint64_t>(
                                 1, (uncut.changes[0] + sample) / sample);
        held seen;
        for (std::uint64_t cut = 0; cut <= uncut.changes[0]; cut += apart) {
            cuts.at[0] = cut;
            const auto report = co_await cut_at(survived, cuts, &seen);
            holds(report, "cut " + std::to_string(cut));
            if (!report.reached[0]) break;
        }
        BOOST_CHECK_GT(seen.bodies, 0U);
        BOOST_CHECK_GT(seen.spares, 0U);
    }

    // Each cut right after a change to the WAL's names while names are pending
    // is taken again with each choice of them surviving.
    auto named = history;
    named.header.survival = history_survival::names;
    histories::history_cuts at_checkpoint;
    at_checkpoint.from = 3;
    std::size_t chosen = 0;
    std::string before;
    const std::uint64_t last = whole_sweeps()
                                 ? std::numeric_limits<std::uint64_t>::max()
                                 : 90;
    for (std::uint64_t cut = 0; cut != last; ++cut) {
        held seen;
        std::size_t pending = 0;
        at_checkpoint.at[0] = cut;
        {
            simulation::testing::engine_history_fixture::around looked;
            looked.crashing = [&look, &seen, &pending](
                                fake_file_system& files, std::uint32_t) {
                pending = fake_file_test_access::pending_namespace_groups(
                  files);
                look(files, seen);
            };
            const auto none
              = co_await simulation::testing::engine_history_fixture::run(
                named, at_checkpoint, std::move(looked), true, settings);
            holds(none, "cut " + std::to_string(cut) + " with no name");
            if (!none.reached[0]) break;
        }
        const bool changed = seen.names != std::exchange(before, seen.names);
        if (pending == 0 || !(changed || whole_sweeps())) continue;
        const auto names = std::min<std::size_t>(pending, 6);
        for (std::uint64_t mask = 1; mask < (1ULL << names); ++mask) {
            auto run = named;
            run.header.names = mask;
            holds(
              co_await cut_at(run, at_checkpoint, nullptr),
              "cut " + std::to_string(cut) + " with names "
                + std::to_string(mask));
            ++chosen;
        }
    }
    // Some cut of the checkpoint is taken between a name and its sync.
    BOOST_CHECK_GT(chosen, 0U);
}

// A segment the crash takes before any group of it is durable restarts at its
// listed origin and reads back empty.
SEASTAR_TEST_CASE(engine_history_fake_crash_before_the_first_group) {
    const engine_history history{{}, {{history_op::create}}};
    histories::history_cuts cuts;
    const auto uncut = co_await run_one(history, cuts);
    holds(uncut, "the uncut history");
    for (std::uint64_t cut = 0; cut <= uncut.changes[0]; ++cut) {
        cuts.at[0] = cut;
        const auto report = co_await run_one(history, cuts);
        holds(report, "cut " + std::to_string(cut));
        if (!report.reached[0]) break;
        BOOST_REQUIRE_EQUAL(report.lives, 2U);
    }
    holds(
      co_await run_one({{}, {{history_op::create}, {history_op::crash}}}, {}),
      "a crash once it was made");
}

// A removal keeps its data file as a spare, cut twice: no file is ever under
// two names, and every request is read back.
SEASTAR_TEST_CASE(engine_history_fake_removal_recycled_cut_twice) {
    const auto history = storage::testing::removed_history();
    const std::size_t removal = history.operations.size() - 1;
    const auto spares = [](fake_file_system& files) {
        const auto paths = take(
          local_paths::make(take(runtime::file_path::make("/kwaque/store"))));
        const auto at = fake_file_test_access::resolve(
          files, take(paths.spares(0, local_spare_kind::segment)).value());
        if (!at) return std::size_t{0};
        const auto listed = fake_file_test_access::list(files, *at);
        return listed ? listed->size() : std::size_t{0};
    };
    histories::history_settings settings;
    settings.sampled_each_operation = true;
    std::uint32_t most = 0;
    std::size_t kept = 0;
    simulation::testing::engine_history_fixture::around looked;
    looked.starting =
      [&most](
        fake_file_system& files, const local_device_spec&, std::uint32_t) {
          most = std::max(most, fake_file_test_access::most_file_links(files));
      };
    looked.over = [&most, &kept, &spares](fake_file_system& files) {
        most = std::max(most, fake_file_test_access::most_file_links(files));
        kept = spares(files);
    };
    histories::history_cuts cuts;
    cuts.from = removal;
    const auto uncut
      = co_await simulation::testing::engine_history_fixture::run(
        history, cuts, looked, false, settings);
    holds(uncut, "the uncut history");
    BOOST_REQUIRE_EQUAL(kept, 1U);
    for (std::uint64_t cut = 0; cut <= uncut.changes[0]; ++cut) {
        cuts.at[0] = cut;
        cuts.at[1] = std::nullopt;
        const auto once
          = co_await simulation::testing::engine_history_fixture::run(
            history, cuts, looked, false, settings);
        holds(once, "cut " + std::to_string(cut));
        if (!once.reached[0]) break;
        const auto apart = whole_sweeps() ? 1
                                          : std::max<std::uint64_t>(
                                              1, (once.changes[1] + 6) / 6);
        for (std::uint64_t again = 0; again <= once.changes[1];
             again += apart) {
            cuts.at[1] = again;
            const auto twice
              = co_await simulation::testing::engine_history_fixture::run(
                history, cuts, looked, false, settings);
            holds(
              twice,
              "cut " + std::to_string(cut) + " then " + std::to_string(again));
            if (!twice.reached[1]) break;
        }
    }
    BOOST_CHECK_LE(most, 1U);
}
