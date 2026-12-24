// A shard's histories cut with every write in flight damaged, and with the
// start after a crash crashed in turn.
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

SEASTAR_TEST_CASE(engine_history_fake_damaged_writes_at_every_cut) {
    for (const auto& one : {appended(), placed(), rolled(), removed()}) {
        auto history = one.history;
        history.header.survival = history_survival::damaged;
        const auto all = co_await sweep(history, one.from, 48);
        BOOST_CHECK_GT(all.size(), 4U);
    }
}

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
