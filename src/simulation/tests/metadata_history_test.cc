#include "src/metadata/tests/group_fixture.h"
#include "src/runtime/testing/allocation_failures.h"
#include "src/simulation/tests/metadata_history_run.h"
#include "src/storage/tests/choice_stack.h"

#include <seastar/testing/thread_test_case.hh>

#include <boost/test/unit_test.hpp>

#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <iterator>
#include <set>
#include <string>
#include <utility>
#include <vector>

// The metadata of a whole broker, as random runs: whatever comes between, no
// client is ever told what no order of the commands could have made.
namespace {
using namespace kwaque::simulation::testing;

const bool full = std::getenv("KWAQUE_FULL_SWEEPS") != nullptr;

std::vector<std::uint8_t> drawn(std::uint64_t seed) {
    kwaque::metadata::testing::draws from{seed};
    std::vector<std::uint8_t> bytes(metadata_history_max_input);
    for (auto& one : bytes)
        one = static_cast<std::uint8_t>(from.next());
    return bytes;
}
void add(metadata_history_report& all, const metadata_history_report& one) {
    all.lives += one.lives;
    all.crashes += one.crashes;
    all.commands += one.commands;
    all.answered += one.answered;
    all.open += one.open;
    all.left += one.left;
    all.snapshots += one.snapshots;
    all.loaded += one.loaded;
    all.written += one.written;
}
// The bytes of each input that a campaign begins with, by its name.
std::vector<std::pair<std::string, std::vector<std::uint8_t>>> seeds() {
    const auto* directory = std::getenv("TEST_SRCDIR");
    const auto* workspace = std::getenv("TEST_WORKSPACE");
    const std::filesystem::path root = directory && workspace
                                         ? std::filesystem::path{directory}
                                             / workspace
                                         : std::filesystem::path{"."};
    std::vector<std::pair<std::string, std::vector<std::uint8_t>>> all;
    for (const auto& one : std::filesystem::directory_iterator{
           root
           / "src/simulation/tests/testdata/metadata_history_fuzz_corpus"}) {
        std::ifstream file{one.path(), std::ios::binary};
        all.emplace_back(
          one.path().stem().string(),
          std::vector<std::uint8_t>{std::istreambuf_iterator<char>{file}, {}});
    }
    return all;
}
} // namespace

// A run by its seed, as the case below names one that does not hold.
SEASTAR_THREAD_TEST_CASE(metadata_history_of_a_seed) {
    const auto* seed = std::getenv("KWAQUE_HISTORY_SEED");
    const auto report = run_metadata_history(
      drawn(seed ? std::strtoull(seed, nullptr, 10) : 1));
    BOOST_CHECK_MESSAGE(
      report.holds(),
      report.word << ", " << report.about << " (life " << report.lives << ")");
}

SEASTAR_THREAD_TEST_CASE(metadata_histories_of_the_seeds) {
    const auto all = seeds();
    BOOST_CHECK_GT(all.size(), 5U);
    for (const auto& [name, bytes] : all) {
        const auto report = run_metadata_history(bytes);
        BOOST_CHECK_MESSAGE(
          report.holds(), name << ": " << report.word << ", " << report.about);
        BOOST_CHECK_GT(report.answered, 4U);
    }
}

SEASTAR_THREAD_TEST_CASE(metadata_histories_at_random) {
    const auto offset = kwaque::runtime::testing::sweep_offset();
    const std::uint64_t count = full ? 300 : 200;
    metadata_history_report all;
    for (std::uint64_t i = 0; i != count; ++i) {
        const auto seed = 1 + offset * count + i;
        const auto report = run_metadata_history(drawn(seed));
        BOOST_REQUIRE_MESSAGE(
          report.holds(),
          "seed " << seed << ": " << report.word << ", " << report.about
                  << " (life " << report.lives << ")");
        add(all, report);
    }
    BOOST_TEST_MESSAGE(
      count << " runs, " << all.lives << " lives, " << all.crashes
            << " crashes, " << all.commands << " calls, " << all.answered
            << " answered, " << all.open << " not, " << all.snapshots
            << " snapshots, " << all.loaded << " loaded, " << all.left
            << " callers gone, " << all.written << " steps of a range");
    BOOST_CHECK_GT(all.lives, 2 * count);
    BOOST_CHECK_GT(all.crashes, count);
    BOOST_CHECK_GT(all.answered, 10 * count);
    BOOST_CHECK_GT(all.open, count / 4);
    BOOST_CHECK_GT(all.snapshots, count / 2);
    BOOST_CHECK_GT(all.loaded, count);
    BOOST_CHECK_GT(all.left, count / 4);
    BOOST_CHECK_GT(all.written, 4 * count);
}

// What clients asked for is there however the names lie over the vnodes and the
// vnodes over the shards.
SEASTAR_THREAD_TEST_CASE(metadata_is_the_same_on_any_ring) {
    std::size_t topics = 0;
    for (std::uint64_t seed = 1; seed != (full ? 40U : 6U); ++seed) {
        const auto calls = drawn(1'000 + seed);
        std::vector<std::string> first;
        for (const std::uint16_t shards : std::vector<std::uint16_t>{1, 2, 4})
            for (const std::uint32_t ring : {1U, 4U}) {
                const auto report = run_metadata_history(
                  {.shards = shards, .ring = ring, .apart = true, .seed = seed},
                  calls);
                BOOST_REQUIRE_MESSAGE(
                  report.holds(),
                  "seed " << seed << ", " << shards << " shards, ring " << ring
                          << ": " << report.word << ", " << report.about);
                BOOST_CHECK_EQUAL(report.open, 0U);
                if (shards == 1 && ring == 1) first = report.topics;
                BOOST_CHECK(report.topics == first);
            }
        topics += first.size();
    }
    BOOST_CHECK_GT(topics, 5U);
}

SEASTAR_THREAD_TEST_CASE(metadata_of_every_order) {
    kwaque::storage::testing::choice_stack choices;
    metadata_history_report all;
    std::uint64_t runs = 0;
    std::set<std::vector<int>> orders;
    do {
        const auto report = run_metadata_order(choices, full);
        std::string answers;
        for (const auto one : choices.answers())
            answers += " " + std::to_string(one);
        BOOST_REQUIRE_MESSAGE(
          report.holds(),
          "choices" << answers << ": " << report.word << ", " << report.about);
        // One of the two made it, and it is deleted: no other is ever there.
        BOOST_CHECK_GE(report.topics.size(), 1U);
        add(all, report);
        // Told apart by all but the moment, which is chosen last.
        auto order = choices.answers();
        order.pop_back();
        orders.insert(std::move(order));
        ++runs;
    } while (choices.rewind());
    BOOST_TEST_MESSAGE(
      orders.size() << " orders, " << runs << " runs, " << all.crashes
                    << " crashes, " << all.answered << " answered, " << all.open
                    << " not");
    // Eighteen orders of the four, by what is between any two.
    BOOST_CHECK_EQUAL(orders.size(), full ? 18U * 3U : 18U * 2U);
    BOOST_CHECK_GT(all.crashes, runs / 2);
    BOOST_CHECK_GT(all.snapshots, runs / 4);
}
