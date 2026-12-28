#include "src/runtime/testing/allocation_failures.h"
#include "src/simulation/tests/journal_simulation.h"
#include "src/simulation/tests/journal_stage_run.h"

#include <seastar/testing/thread_test_case.hh>

#include <boost/test/unit_test.hpp>

#include <cstdint>
#include <cstdlib>
#include <string>
#include <vector>

// A shard's journal with its machine, its driver, its snapshots and its
// reclaimer over it, as random runs: whatever comes between them, a start has
// every command that was answered.
namespace {
using kwaque::raft::testing::journal_simulation::numbers;
using kwaque::simulation::testing::journal_stage_max_input;
using kwaque::simulation::testing::journal_stage_report;
using kwaque::simulation::testing::run_journal_stage;

const bool full = std::getenv("KWAQUE_FULL_SWEEPS") != nullptr;

std::vector<std::uint8_t> drawn(std::uint64_t seed) {
    numbers draw{seed};
    std::vector<std::uint8_t> bytes(journal_stage_max_input);
    for (auto& byte : bytes)
        byte = static_cast<std::uint8_t>(draw());
    return bytes;
}
} // namespace

// A run by its seed, as the case below names one that does not hold.
SEASTAR_THREAD_TEST_CASE(journal_stage_of_a_seed) {
    const auto* seed = std::getenv("KWAQUE_STAGE_SEED");
    const auto report = run_journal_stage(
      drawn(seed ? std::strtoull(seed, nullptr, 10) : 1));
    BOOST_CHECK_MESSAGE(
      report.holds(),
      report.word << ", " << report.about << " (life " << report.lives << ")");
}

SEASTAR_THREAD_TEST_CASE(journal_stages_at_random) {
    const auto offset = kwaque::runtime::testing::sweep_offset();
    const std::uint64_t count = full ? 400 : 40;
    journal_stage_report all;
    for (std::uint64_t i = 0; i != count; ++i) {
        const auto seed = 1 + offset * count + i;
        const auto report = run_journal_stage(drawn(seed));
        BOOST_REQUIRE_MESSAGE(
          report.holds(),
          "seed " << seed << ": " << report.word << ", " << report.about
                  << " (life " << report.lives << ")");
        all.lives += report.lives;
        all.answered += report.answered;
        all.carried += report.carried;
        all.snapshots += report.snapshots;
        all.refused += report.refused;
        all.files_begun += report.files_begun;
        all.damage_refused += report.damage_refused;
    }
    BOOST_TEST_MESSAGE(
      count << " runs, " << all.lives << " lives, " << all.answered
            << " commands answered, " << all.files_begun << " files begun, "
            << all.carried << " groups carried, " << all.snapshots
            << " snapshotted, " << all.refused << " refused, "
            << all.damage_refused << " starts refused for damage");
    BOOST_CHECK_GT(all.lives, 2 * count);
    BOOST_CHECK_GT(all.carried, count / 4);
    BOOST_CHECK_GT(all.snapshots, count);
    // Too rare to ask of a few.
    if (full) {
        BOOST_CHECK_GT(all.refused, 0U);
        BOOST_CHECK_GT(all.damage_refused, 0U);
    }
}
