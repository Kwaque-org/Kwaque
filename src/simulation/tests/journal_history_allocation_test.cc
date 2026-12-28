#include "src/raft/tests/journal_history.h"
#include "src/runtime/testing/allocation_failures.h"
#include "src/simulation/tests/journal_history_run.h"

#include <seastar/testing/thread_test_case.hh>

#include <boost/test/unit_test.hpp>

#include <array>
#include <cstdlib>
#include <string>
#include <utility>

// The histories of a shard's journal with one of its allocations refused.
using namespace kwaque::raft::testing;
using namespace kwaque::simulation::testing;

// Any one allocation of the journal's may fail: the call it is in is refused,
// or the journal ends as at a failed write, and the next start has all that was
// reported.
SEASTAR_THREAD_TEST_CASE(journal_histories_out_of_memory) {
    if (!kwaque::runtime::testing::allocation_failures_available) return;
    const bool full = std::getenv("KWAQUE_FULL_SWEEPS") != nullptr;
    const std::array fixed{
      std::pair{"filling", &journal_filling_history},
      std::pair{"replacing", &journal_replacing_history},
      std::pair{"moving", &journal_moving_history}};
    for (const auto& [name, made] : fixed) {
        auto history = made();
        history.header.left = 20;
        const auto whole = run_journal_history(history);
        BOOST_CHECK_MESSAGE(
          whole.holds(), name << ": " << whole.word << ", " << whole.about);
        BOOST_REQUIRE_GT(whole.allocations, 100U);
        const auto points = kwaque::runtime::testing::sampled_allocation_points(
          whole.allocations,
          full ? 400 : 40,
          kwaque::runtime::testing::sweep_offset());
        for (const auto at : points) {
            const auto report = run_journal_history(
              history, {.allocation = at});
            BOOST_CHECK_MESSAGE(
              report.holds(),
              name << ", point " << at << ": " << report.word << ", "
                   << report.about);
            BOOST_CHECK_EQUAL(report.handles, 0U);
        }
    }
}
