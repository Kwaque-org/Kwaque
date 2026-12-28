#include "src/raft/tests/journal_fixture.h"
#include "src/raft/tests/metadata_journal_fuzz_cases.h"

#include <gtest/gtest.h>

#include <algorithm>
#include <cstdlib>
#include <fstream>
#include <iterator>
#include <string>
#include <string_view>
#include <vector>

namespace kwaque::raft::testing {
namespace {
std::string seed(std::string_view name) {
    const auto* directory = std::getenv("TEST_SRCDIR");
    const auto* workspace = std::getenv("TEST_WORKSPACE");
    const auto root = directory && workspace
                        ? std::string{directory} + "/" + workspace + "/"
                        : std::string{};
    std::ifstream file{
      root + "src/raft/tests/testdata/metadata_journal_fuzz_corpus/"
        + std::string{name} + ".bin",
      std::ios::binary};
    return {std::istreambuf_iterator<char>(file), {}};
}
std::string control(std::size_t fixture, journal_mutation mutation) {
    std::string bytes(journal_case_control_bytes, '\0');
    bytes[0] = static_cast<char>(fixture);
    bytes[3] = static_cast<char>(mutation);
    return bytes;
}

// A seed is its fixture as it now is, so none outlives a change of the format.
TEST(MetadataJournalFuzzCasesTest, EverySeedIsItsFixture) {
    const auto names = journal_case_fixtures();
    for (std::size_t i = 0; i != names.size(); ++i) {
        SCOPED_TRACE(names[i]);
        EXPECT_EQ(seed(names[i]), control(i, journal_mutation::none));
        EXPECT_EQ(
          seed(std::string{names[i]} + "_raw"),
          control(i, journal_mutation::raw) + fixture(names[i]));
        for (std::uint8_t layout = 0; layout != 4; ++layout)
            EXPECT_EQ(
              check_journal_case(
                {.fixture = static_cast<std::uint8_t>(i), .layout = layout},
                {}),
              "");
    }
}

// Every bit of what is not padding with the sums made again, and one of each
// byte as it is.
TEST(MetadataJournalFuzzCasesTest, EveryRuleHoldsOfEveryFlippedBit) {
    const auto names = journal_case_fixtures();
    for (std::size_t i = 0; i != names.size(); ++i) {
        SCOPED_TRACE(names[i]);
        const auto wire = fixture(names[i]);
        const auto last = wire.find_last_not_of('\0');
        const auto size = std::min(wire.size(), last + 16);
        for (std::size_t at = 0; at != size; ++at)
            for (std::uint8_t bit = 0; bit != 8; ++bit)
                for (const auto mutation :
                     {journal_mutation::flipped,
                      journal_mutation::flipped_sealed}) {
                    if (mutation == journal_mutation::flipped && bit != at % 8)
                        continue;
                    EXPECT_EQ(
                      check_journal_case(
                        {.fixture = static_cast<std::uint8_t>(i),
                         .layout = 3,
                         .mutation = static_cast<std::uint8_t>(mutation),
                         .low = static_cast<std::uint8_t>(at),
                         .high = static_cast<std::uint8_t>(at >> 8U),
                         .bit = bit},
                        {}),
                      "")
                      << at << '.' << int{bit};
                }
    }
}
TEST(MetadataJournalFuzzCasesTest, NoShorterInputIsRead) {
    const auto names = journal_case_fixtures();
    for (std::size_t i = 0; i != names.size(); ++i) {
        SCOPED_TRACE(names[i]);
        for (std::size_t at = 0; at < fixture(names[i]).size(); at += 13)
            EXPECT_EQ(
              check_journal_case(
                {.fixture = static_cast<std::uint8_t>(i),
                 .layout = 2,
                 .mutation = static_cast<std::uint8_t>(
                   journal_mutation::truncated),
                 .low = static_cast<std::uint8_t>(at),
                 .high = static_cast<std::uint8_t>(at >> 8U)},
                {}),
              "")
              << at;
    }
}
} // namespace
} // namespace kwaque::raft::testing
