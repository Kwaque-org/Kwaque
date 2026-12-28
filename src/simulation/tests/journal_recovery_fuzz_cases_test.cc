#include "src/simulation/tests/journal_recovery_fuzz_cases.h"

#include <seastar/testing/thread_test_case.hh>

#include <boost/test/unit_test.hpp>

#include <array>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <iterator>
#include <string>
#include <vector>

namespace {
using namespace kwaque::simulation::testing;

journal_edit_control
edit(std::uint8_t file, journal_edit what, std::size_t at, std::uint8_t more) {
    return {
      file,
      static_cast<std::uint8_t>(what),
      static_cast<std::uint8_t>(at / 64),
      static_cast<std::uint8_t>(at / 64 >> 8U),
      more,
      1,
      0,
      0};
}
journal_recovery_seen holds(const std::vector<journal_edit_control>& edits) {
    const auto result = exercise_journal_recovery(edits);
    std::string what;
    for (const auto& one : edits)
        what += " file " + std::to_string(one.file % 4) + " edit "
                + std::to_string(one.edit % journal_edit_count) + " at "
                + std::to_string((one.low | one.high << 8U) * 64) + "+"
                + std::to_string(one.length) + ";";
    BOOST_CHECK_MESSAGE(
      result.word.empty(), result.word << " " << result.about << what);
    return result.seen;
}
std::string corpus() {
    const auto* directory = std::getenv("TEST_SRCDIR");
    const auto* workspace = std::getenv("TEST_WORKSPACE");
    return (directory && workspace
              ? std::string{directory} + "/" + workspace + "/"
              : std::string{})
           + "src/simulation/tests/testdata/journal_recovery_fuzz_corpus";
}
} // namespace

BOOST_AUTO_TEST_CASE(journal_recovery_fuzz_each_rule_can_break) {
    const journal_recovery_seen whole{.sound = true, .went_on = true};
    BOOST_CHECK_EQUAL(journal_recovery_verdict(whole), "");
    auto seen = whole;
    seen.sound = false;
    BOOST_CHECK_EQUAL(journal_recovery_verdict(seen), "baseline");
    seen.changed = 1;
    BOOST_CHECK_EQUAL(journal_recovery_verdict(seen), "refused");
    seen.vital = true;
    BOOST_CHECK_EQUAL(journal_recovery_verdict(seen), "");
    seen.wrote = true;
    BOOST_CHECK_EQUAL(journal_recovery_verdict(seen), "wrote");
    seen = whole;
    seen.changed = 2;
    seen.invented = true;
    BOOST_CHECK_EQUAL(journal_recovery_verdict(seen), "invented");
    seen.forged = true;
    BOOST_CHECK_EQUAL(journal_recovery_verdict(seen), "");
    seen = whole;
    seen.changed = 1;
    seen.shorter = true;
    BOOST_CHECK_EQUAL(journal_recovery_verdict(seen), "dropped");
    seen.wide = true;
    BOOST_CHECK_EQUAL(journal_recovery_verdict(seen), "");
    seen.wide = false;
    seen.changed = 2;
    BOOST_CHECK_EQUAL(journal_recovery_verdict(seen), "");
    seen.went_on = false;
    BOOST_CHECK_EQUAL(journal_recovery_verdict(seen), "stuck");
}

SEASTAR_THREAD_TEST_CASE(journal_recovery_fuzz_the_untouched_journal) {
    const auto result = exercise_journal_recovery({});
    BOOST_CHECK_EQUAL(result.word, "");
    BOOST_CHECK(result.seen.sound && result.seen.went_on);
    BOOST_CHECK_EQUAL(result.seen.changed, 0U);
}

// A bit in every sixteenth block of each file in use, and every sector of its
// first block and of its first footer.
SEASTAR_THREAD_TEST_CASE(journal_recovery_fuzz_a_flip_in_every_place) {
    for (std::uint8_t file = 0; file != 3; ++file) {
        for (std::size_t at = 128; at < 1'048'576; at += 16 * 4096)
            holds({edit(file, journal_edit::flip, at, 7)});
        for (std::size_t at = 0; at != 8; ++at) {
            holds({edit(file, journal_edit::torn, at * 512, 0)});
            holds({edit(
              file, journal_edit::torn, 1'048'576 - 12'288 + at * 512, 0)});
        }
    }
}
SEASTAR_THREAD_TEST_CASE(journal_recovery_fuzz_every_seed_breaks_no_rule) {
    std::size_t seeds = 0;
    for (const auto& entry : std::filesystem::directory_iterator{corpus()}) {
        std::ifstream file{entry.path(), std::ios::binary};
        const std::vector<char> bytes{std::istreambuf_iterator<char>(file), {}};
        const std::vector<std::uint8_t> input{bytes.begin(), bytes.end()};
        const auto edits = journal_edits_of(input);
        const auto seen = holds(edits);
        // Each does what it is there for, and nothing of it is left unread.
        BOOST_CHECK_EQUAL(input.size(), edits.size() * 8);
        BOOST_CHECK_MESSAGE(
          seen.changed
            == (entry.path().stem() == "untouched" ? 0U : edits.size()),
          entry.path().stem() << " changes " << seen.changed);
        ++seeds;
    }
    BOOST_CHECK_GT(seeds, 20U);
}
// Any edits, one to six of them, from a fixed stream of numbers.
SEASTAR_THREAD_TEST_CASE(journal_recovery_fuzz_any_edits) {
    std::uint64_t state = 11;
    const auto draw = [&state] {
        state += 0x9E3779B97F4A7C15;
        auto z = state;
        z = (z ^ (z >> 30U)) * 0xBF58476D1CE4E5B9;
        z = (z ^ (z >> 27U)) * 0x94D049BB133111EB;
        return z ^ (z >> 31U);
    };
    std::array<std::size_t, 2> ended{};
    for (unsigned input = 0; input != 150; ++input) {
        std::vector<journal_edit_control> edits;
        for (auto count = 1 + draw() % 6; count != 0; --count) {
            const auto bits = draw();
            edits.push_back(
              {static_cast<std::uint8_t>(bits),
               static_cast<std::uint8_t>(bits >> 8U),
               static_cast<std::uint8_t>(bits >> 16U),
               static_cast<std::uint8_t>(bits >> 24U),
               static_cast<std::uint8_t>(bits >> 32U),
               static_cast<std::uint8_t>(bits >> 40U),
               static_cast<std::uint8_t>(bits >> 48U),
               static_cast<std::uint8_t>(bits >> 56U)});
        }
        ++ended[holds(edits).sound ? 1 : 0];
    }
    // Neither all refused nor all taken.
    BOOST_TEST_MESSAGE(ended[0] << " refused, " << ended[1] << " sound");
    BOOST_CHECK_GT(ended[0], 15U);
    BOOST_CHECK_GT(ended[1], 15U);
}
