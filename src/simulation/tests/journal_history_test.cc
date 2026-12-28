#include "src/raft/tests/journal_history.h"
#include "src/runtime/testing/allocation_failures.h"
#include "src/simulation/tests/journal_history_run.h"
#include "src/simulation/tests/journal_simulation.h"

#include <seastar/testing/thread_test_case.hh>

#include <boost/test/unit_test.hpp>

#include <array>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <fstream>
#include <iterator>
#include <string>
#include <utility>
#include <vector>

// Histories of a shard's journal beside a model of its groups, cut at the
// device's writes and flushes.
namespace {
using namespace kwaque::raft::testing;
using namespace kwaque::simulation::testing;
using kwaque::raft::testing::journal_simulation::numbers;

void holds(const journal_history_report& report, const std::string& about) {
    BOOST_CHECK_MESSAGE(
      report.holds(), about << ": " << report.word << ", " << report.about);
}
journal_history drawn(std::uint64_t seed, std::size_t calls) {
    numbers draw{seed};
    std::vector<std::uint8_t> bytes(
      journal_history_header_bytes + calls * journal_call_bytes);
    for (auto& byte : bytes)
        byte = static_cast<std::uint8_t>(draw());
    auto history = decode_journal_history(bytes);
    if (seed % 2 == 0) history.header.failing = 0;
    // One in four on a device that does not keep its word.
    if (seed % 4 != 0) {
        if (history.header.survival == journal_survival::crumbs)
            history.header.survival = journal_survival::half;
        history.header.damaged %= 2;
        history.header.forgets = false;
    }
    return history;
}
const bool full = std::getenv("KWAQUE_FULL_SWEEPS") != nullptr;
const std::uint64_t stride = full ? 1 : 4;
std::vector<std::uint8_t> seed(const std::string& name) {
    const auto* directory = std::getenv("TEST_SRCDIR");
    const auto* workspace = std::getenv("TEST_WORKSPACE");
    std::ifstream file{
      (directory && workspace ? std::string{directory} + "/" + workspace + "/"
                              : std::string{})
        + "src/simulation/tests/testdata/journal_history_fuzz_corpus/" + name
        + ".bin",
      std::ios::binary};
    BOOST_REQUIRE(file);
    const std::string bytes{std::istreambuf_iterator<char>(file), {}};
    return {bytes.begin(), bytes.end()};
}
const std::array fixed{
  std::pair{"filling", &journal_filling_history},
  std::pair{"replacing", &journal_replacing_history},
  std::pair{"moving", &journal_moving_history}};
} // namespace

// The fuzzer begins from these histories, and from seeds that reach what they
// are named for.
SEASTAR_THREAD_TEST_CASE(journal_history_seeds) {
    for (const auto& [name, history] : fixed)
        BOOST_CHECK(encode_journal_history(history()) == seed(name));
    for (const std::string kept : {"none", "all", "half", "damaged", "crumbs"})
        for (const std::string of : {"", "replacing_"}) {
            const auto name = "crash_" + of + kept;
            const auto report = run_journal_history(
              decode_journal_history(seed(name)));
            holds(report, name);
            BOOST_CHECK_MESSAGE(report.torn != 0, name << " tears nothing");
        }
    for (const std::string how :
         {"device", "gone", "part", "read_only", "space", "whole"}) {
        const auto name = "write_fails_" + how;
        const auto report = run_journal_history(
          decode_journal_history(seed(name)));
        holds(report, name);
        BOOST_CHECK_MESSAGE(report.failures != 0, name << " meets no failure");
    }
}
SEASTAR_THREAD_TEST_CASE(a_full_journal_takes_what_frees_space) {
    const auto report = run_journal_history(journal_full_history());
    holds(report, "full");
    BOOST_CHECK_GT(report.files_begun, 3U);
}
SEASTAR_THREAD_TEST_CASE(journal_histories_uncut) {
    for (const auto& [name, history] : fixed) {
        const auto report = run_journal_history(history());
        holds(report, name);
        BOOST_CHECK_LE(report.lives, 3U);
        BOOST_CHECK_GT(report.batches, 10U);
        BOOST_TEST_MESSAGE(
          name << ": " << report.batches << " batches, " << report.files_begun
               << " files begun, " << report.changes[0] << " changes");
    }
}
// Each history with the power gone at the device's writes and flushes, one in
// four of them or all at night,
// by what a crash keeps, and once more in the start that follows.
SEASTAR_THREAD_TEST_CASE(journal_histories_cut) {
    std::uint64_t runs = 0, reached = 0;
    for (const auto& [name, made] : fixed)
        for (std::uint8_t kept = 0; kept != 4; ++kept) {
            auto history = made();
            history.header.survival = static_cast<journal_survival>(kept);
            history.header.left = 20;
            history.header.uneven = kept % 2 != 0;
            const auto whole = run_journal_history(history);
            holds(whole, name);
            BOOST_REQUIRE_GT(whole.files_begun, 0U);
            for (std::uint64_t at = 1 + kept % stride; at <= whole.changes[0];
                 at += stride) {
                const auto about = std::string{name} + ", survival "
                                   + std::to_string(kept) + ", cut at "
                                   + std::to_string(at);
                // What a crash keeps of a sector is drawn anew.
                history.header.places = static_cast<std::uint32_t>(at);
                const auto once = run_journal_history(history, {{at}});
                holds(once, about);
                reached += once.reached[0] ? 1 : 0;
                ++runs;
                for (std::uint64_t next = 1 + at % 9; next <= once.changes[1];
                     next += full ? 1 : 9) {
                    holds(
                      run_journal_history(history, {{at, next}}),
                      about + " and " + std::to_string(next));
                    ++runs;
                }
            }
        }
    BOOST_TEST_MESSAGE(runs << " runs, " << reached << " cut");
    BOOST_CHECK_GT(reached, 20U);
}
// Each history cut by the death of its process at each write, and the power
// gone in the start that follows or just after it: what a start served from is
// durable, whoever wrote it.
SEASTAR_THREAD_TEST_CASE(journal_histories_of_a_dead_process) {
    std::uint64_t runs = 0;
    for (const auto& [name, made] : fixed) {
        auto history = made();
        history.header.left = 20;
        const auto whole = run_journal_history(history);
        for (std::uint64_t at = 1; at <= whole.changes[0]; at += stride) {
            history.header.places = static_cast<std::uint32_t>(at);
            const auto about = std::string{name} + ", dead at "
                               + std::to_string(at);
            const auto served = run_journal_history(
              history, {.at = {at}, .dead = true, .again = true});
            holds(served, about);
            ++runs;
            for (std::uint64_t next = 1 + at % 3; next <= served.changes[1];
                 next += full ? 1 : 3) {
                holds(
                  run_journal_history(
                    history, {.at = {at, next}, .dead = true, .again = true}),
                  about + ", then no power at " + std::to_string(next));
                ++runs;
            }
        }
    }
    BOOST_TEST_MESSAGE(runs << " runs");
}
// Each history cut in three places, and then a block damaged: each one in turn
// that tells of a whole file, and a sample of the others. A start refuses, or
// it has all that was answered but what the damage is in the way of.
SEASTAR_THREAD_TEST_CASE(journal_histories_damaged) {
    std::uint64_t runs = 0, refused = 0;
    for (const auto& [name, made] : fixed) {
        auto history = made();
        history.header.survival = journal_survival::all;
        history.header.left = 20;
        const auto whole = run_journal_history(history);
        for (std::uint64_t part = 1; part != 4; ++part) {
            const auto cut = whole.changes[0] * part / 3;
            for (std::uint64_t at = 0, held = 1; at < held;) {
                const auto report = run_journal_history(
                  history, {.at = {cut}, .again = part == 2, .struck = at});
                holds(
                  report,
                  std::string{name} + ", cut at " + std::to_string(cut)
                    + ", block " + std::to_string(at));
                held = report.held;
                refused += report.damage_refused;
                ++runs;
                at += at < report.telling ? 1 : full ? 4 : 16;
            }
        }
    }
    BOOST_TEST_MESSAGE(runs << " runs, " << refused << " refused");
    // Most blocks are of no more use, or a copy says what they did.
    BOOST_CHECK_GT(refused, 10U);
    BOOST_CHECK_LT(refused, runs / 2);
}
// Each history with each of its writes failing in turn, in every way: nothing
// is asked of the device or answered after it, and the next start has all that
// was.
SEASTAR_THREAD_TEST_CASE(journal_histories_failing) {
    std::uint64_t runs = 0, failed = 0;
    for (const auto& [name, made] : fixed) {
        auto history = made();
        history.header.left = 20;
        const auto whole = run_journal_history(history, {.listing = true});
        holds(whole, name);
        BOOST_REQUIRE_GT(whole.writes.size(), 10U);
        for (std::uint8_t fault = 0; fault != journal_write_fault_count;
             ++fault)
            for (std::size_t nth = fault % stride; nth < whole.writes.size();
                 nth += stride) {
                history.header.fault = static_cast<journal_write_fault>(fault);
                const auto report = run_journal_history(
                  history, {.failing = whole.writes[nth]});
                holds(
                  report,
                  std::string{name} + ", write " + std::to_string(nth)
                    + " fails as " + std::to_string(fault));
                failed += report.lives > 1 ? 1 : 0;
                ++runs;
            }
    }
    BOOST_TEST_MESSAGE(runs << " runs, " << failed << " failed");
    BOOST_CHECK_GT(failed, runs * 3 / 4);
}
SEASTAR_THREAD_TEST_CASE(journal_histories_at_random) {
    const auto offset = kwaque::runtime::testing::sweep_offset();
    const std::uint64_t count = full ? 600 : 60;
    std::uint64_t lives = 0, refused = 0, files = 0, failures = 0, torn = 0;
    for (std::uint64_t i = 0; i != count; ++i) {
        const auto seed = 1 + offset * count + i;
        const auto report = run_journal_history(drawn(seed, 48));
        holds(report, "seed " + std::to_string(seed));
        lives += report.lives;
        refused += report.damage_refused;
        files += report.files_begun;
        failures += report.failures;
        torn += report.torn;
    }
    BOOST_TEST_MESSAGE(
      count << " histories, " << lives << " lives, " << files
            << " files begun, " << refused << " starts refused for damage, "
            << failures << " lives ended by a failed write, " << torn
            << " crashes with a write on its way");
    BOOST_CHECK_GT(lives, 2 * count);
    BOOST_CHECK_GT(files, count / 2);
    BOOST_CHECK_GT(failures, count / 4);
    BOOST_CHECK_GT(torn, count / 2);
    BOOST_CHECK_GT(refused, 0U);
}
