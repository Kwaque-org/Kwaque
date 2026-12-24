// A shard's histories cut at its first start and its first group, at the
// names a crash keeps, at a removal and while a creation waits for a place.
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

SEASTAR_TEST_CASE(engine_history_fake_first_start_cut) {
    for (const auto kept : {history_survival::none, history_survival::all}) {
        const engine_history history{{kept}, {}};
        histories::history_cuts cuts;
        cuts.first_start = true;
        const auto uncut = co_await run_one(history, cuts);
        holds(uncut, "the uncut first start");
        const auto apart = whole_sweeps() ? 1
                                          : std::max<std::uint64_t>(
                                              1, uncut.changes[0] / 32);
        std::uint32_t taken = 0;
        for (std::uint64_t cut = 0; cut <= uncut.changes[0]; cut += apart) {
            cuts.at[0] = cut;
            const auto report = co_await run_one(history, cuts);
            holds(report, "cut " + std::to_string(cut));
            if (!report.reached[0]) break;
            BOOST_REQUIRE_EQUAL(report.lives, 2U);
            ++taken;
        }
        BOOST_CHECK_GT(taken, 16U);
    }
}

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

SEASTAR_TEST_CASE(engine_history_fake_removal_recycled_cut_twice) {
    const auto history = storage::testing::removed_history();
    const std::size_t removal = history.operations.size() - 1;
    const auto spares = [](fake_file_system& files) {
        const auto paths = take(
          local_paths::make(take(runtime::file_path::make("/kwaque/store"))));
        return simulation::testing::engine_history_fixture::names_in(
                 files,
                 take(paths.spares(0, local_spare_kind::segment)).value())
          .size();
    };
    const histories::history_settings settings;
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

SEASTAR_TEST_CASE(engine_history_fake_a_waiting_creation_is_cut) {
    const engine_history waiting{
      {},
      {{history_op::create},
       {history_op::create},
       {history_op::append, 0, 3},
       {history_op::append, 1, 3},
       {history_op::append, 0, 3},
       {history_op::append, 1, 3},
       {history_op::create}}};
    const auto all = co_await sweep(waiting, 2, 32, true);
    BOOST_CHECK_GT(all.size(), 4U);
}
