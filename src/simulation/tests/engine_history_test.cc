// A shard's histories, run and cut on the simulated file system: whole lives
// read back, the fixed histories cut at every change, and what a start reports
// of a lost block.
#include "src/base/units.h"
#include "src/simulation/environment.h"
#include "src/simulation/fake_file.h"
#include "src/simulation/fake_file_test_support.h"
#include "src/simulation/tests/engine_history_fixture.h"
#include "src/simulation/tests/engine_history_sweep.h"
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
using namespace kwaque::simulation::testing::engine_history_sweep;
using storage::testing::engine_ledger;
using storage::testing::history_op;
using storage::testing::history_survival;
} // namespace

SEASTAR_TEST_CASE(engine_history_fake_a_life_is_read_back) {
    const auto report = co_await run_one(
      storage::testing::whole_life_history(), {});
    holds(report, "the uncut history");
    BOOST_CHECK_EQUAL(report.lives, 2U);
    BOOST_CHECK(!report.reached[0] && !report.reached[1]);
}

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
    co_await with_engine_store(
      [&](
        auto& files,
        auto& owner,
        auto& spec,
        auto& budgets,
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
                budgets,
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
                budgets,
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
        // A temporary's name survives with the rest: enough cuts to meet one.
        for (const auto& [kept, sample] :
             {std::pair{history_survival::all, 24U},
              std::pair{history_survival::data, 6U}}) {
            auto history = one.history;
            history.header.survival = kept;
            removed = left(co_await sweep(history, one.from, sample))
                      || removed;
        }
        BOOST_CHECK(removed);
    }
}

SEASTAR_TEST_CASE(engine_history_fake_a_lost_segment_placed_block_is_reported) {
    const engine_history history{
      {},
      {{history_op::create},
       {history_op::append, 0, 1, 0x40},
       {history_op::settle},
       {history_op::crash}}};
    // Its header fills the file's first unit; the first block follows it.
    const auto report = co_await run_one(
      history, {}, nullptr, {{cut_back::file::segment, 8192}});
    BOOST_CHECK(report.verdict == verdict::lost);
    BOOST_CHECK_EQUAL(report.lives, 2U);
}

SEASTAR_TEST_CASE(engine_history_fake_a_lost_wal_placed_block_is_reported) {
    const engine_history history{
      {},
      {{history_op::create},
       {history_op::append, 0, 1},
       {history_op::settle},
       {history_op::crash}}};
    holds(
      co_await run_one(history, {}, nullptr, {{cut_back::file::segment, 8192}}),
      "the run lost at the crash");
    const auto report = co_await run_one(
      history,
      {},
      nullptr,
      {{cut_back::file::segment, 8192}, {cut_back::file::wal, 8192}});
    BOOST_CHECK(report.verdict == verdict::lost);
    BOOST_CHECK_EQUAL(report.lives, 2U);
}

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
    const auto uncut = co_await run_one(history, {}, nullptr, {}, settings);
    holds(uncut, "the uncut history");
    BOOST_REQUIRE_EQUAL(uncut.lives, 2U);
    histories::history_cuts cuts;
    cuts.from = 1;
    // The same with no crash, for the changes there are to cut after.
    auto stopped = history;
    stopped.operations.pop_back();
    const auto changes = co_await run_one(stopped, cuts, nullptr, {}, settings);
    holds(changes, "the history with no crash");
    const auto apart = whole_sweeps() ? 1
                                      : std::max<std::uint64_t>(
                                          1, (changes.changes[0] + 12) / 12);
    for (std::uint64_t cut = 0; cut <= changes.changes[0]; cut += apart) {
        cuts.at[0] = cut;
        const auto report = co_await run_one(
          history, cuts, nullptr, {}, settings);
        holds(report, "cut " + std::to_string(cut));
        if (!report.reached[0]) break;
    }
}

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
        const auto there
          = simulation::testing::engine_history_fixture::wal_files(
            files, take(runtime::file_path::make("/kwaque/store")));
        seen.names.clear();
        bool body = false;
        for (const auto& name : there.chain) {
            body |= name.contains(".tmp-");
            seen.names += name + " ";
        }
        for (const auto& name : there.spares)
            seen.names += name + " ";
        seen.bodies += body ? 1 : 0;
        seen.spares += there.spares.empty() ? 0 : 1;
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
