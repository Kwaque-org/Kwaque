#include "src/codec/tests/format_fixture.h"
#include "src/metadata/tests/group_fixture.h"
#include "src/metadata/tests/metadata_objects_fuzz_cases.h"

#include <gtest/gtest.h>

#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <fstream>
#include <iterator>
#include <map>
#include <span>
#include <string>
#include <string_view>
#include <vector>

namespace kwaque::metadata::testing {
namespace {
std::string root() {
    const auto* directory = std::getenv("TEST_SRCDIR");
    const auto* workspace = std::getenv("TEST_WORKSPACE");
    return directory && workspace
             ? std::string{directory} + "/" + workspace + "/"
             : std::string{};
}
std::string seed(const std::string& name) {
    std::ifstream file{
      root() + "src/metadata/tests/testdata/metadata_objects_fuzz_corpus/"
        + name + ".bin",
      std::ios::binary};
    return {std::istreambuf_iterator<char>(file), {}};
}
std::string fixture(const std::string& name) {
    return codec::testing::format_fixture::read_file(
      "src/raft/tests/testdata/journal/" + name + ".hex", 65536);
}
std::string_view check(const std::string& input) {
    const std::vector<std::uint8_t> octets{input.begin(), input.end()};
    return check_objects_case(octets);
}
std::string input(fuzzed of, const std::string& bytes) {
    return static_cast<char>(of) + bytes;
}
// The objects of a page fixture, and the one object of one that states its
// length.
constexpr std::size_t page_head = 120;
std::string objects(const std::string& name) {
    const auto page = fixture(name);
    std::size_t size = 0;
    for (std::size_t i = 4; i-- != 0;)
        size = size << 8U | static_cast<std::uint8_t>(page.at(page_head + i));
    return page.substr(page_head, 8 + size);
}
std::string paged(char of, const std::string& bytes) {
    return std::string{of, char{1}} + static_cast<char>(bytes.size() & 0xffU)
           + static_cast<char>(bytes.size() >> 8U) + bytes;
}
std::map<std::string, std::string> seeds() {
    std::map<std::string, std::string> all;
    for (const std::string name : {"cmd_vnode_bootstrap",
                                   "cmd_catalog_bootstrap",
                                   "cmd_tick",
                                   "cmd_create_topic",
                                   "cmd_seal_topic",
                                   "cmd_topic_sealed",
                                   "cmd_delete_topic",
                                   "cmd_purge_topic",
                                   "cmd_alter_topic_policy",
                                   "cmd_update_range_policy",
                                   "cmd_seal_range",
                                   "cmd_delete_range",
                                   "cmd_open_segment",
                                   "cmd_begin_roll",
                                   "cmd_fail_roll",
                                   "cmd_seal_segment",
                                   "cmd_expire_segments",
                                   "cmd_segments_deleted",
                                   "cmd_trim_range",
                                   "cmd_declare_lost",
                                   "cmd_init_producer",
                                   "cmd_expire_producers",
                                   "cmd_producers_active"})
        all[name] = input(fuzzed::command, fixture(name));
    for (const std::string name :
         {"snapshot_topics", "snapshot_topics_altered"})
        all[name] = input(fuzzed::topic, objects(name).substr(8));
    for (const std::string name :
         {"snapshot_range_new", "snapshot_ranges", "snapshot_ranges_expired"})
        all[name] = input(fuzzed::range, objects(name).substr(8));
    const auto row = fixture("snapshot_topic_ranges").substr(page_head, 112);
    all["snapshot_topic_ranges"] = input(fuzzed::topic_range, row);
    all["snapshot_group_state"] = input(
      fuzzed::group_state,
      fixture("snapshot_group_state").substr(page_head, 64));
    all["snapshot"] = input(
      fuzzed::snapshot,
      paged(3, objects("snapshot_topics")) + paged(4, row)
        + paged(5, objects("snapshot_range_new")));
    const auto one = fixture("snapshot_producers").substr(page_head, 56);
    all["snapshot_producers"] = input(fuzzed::producer, one);
    all["snapshot_of_producers"] = input(fuzzed::snapshot, paged(7, one));
    // A run of one closed segment, and the range that has it.
    const auto run = fixture("snapshot_manifest").substr(page_head, 160);
    all["snapshot_manifest_run"] = input(
      fuzzed::manifest_run, run.substr(0, 32));
    all["snapshot_manifest_entry"] = input(
      fuzzed::closed_segment, run.substr(32));
    all["snapshot_rolled"] = input(
      fuzzed::snapshot,
      paged(3, objects("snapshot_topics")) + paged(4, row)
        + paged(5, objects("snapshot_ranges")) + paged(6, run));
    return all;
}

// A seed is its fixture as it now is, so none outlives a change of the format.
TEST(MetadataObjectsFuzzCasesTest, EverySeedIsItsFixture) {
    for (const auto& [name, bytes] : seeds()) {
        EXPECT_EQ(seed(name), bytes) << name;
        EXPECT_EQ(check(bytes), "") << name;
    }
}
TEST(MetadataObjectsFuzzCasesTest, EveryRuleHoldsOfEveryFlippedBit) {
    for (const auto& [name, bytes] : seeds())
        for (std::size_t bit = 8; bit != bytes.size() * 8; ++bit) {
            auto other = bytes;
            other[bit / 8] = static_cast<char>(
              static_cast<unsigned char>(other[bit / 8]) ^ (1U << (bit % 8)));
            ASSERT_EQ(check(other), "") << name << ' ' << bit;
        }
}
TEST(MetadataObjectsFuzzCasesTest, EveryRuleHoldsOfDrawnEdits) {
    draws from{1};
    const auto all = seeds();
    for (int i = 0; i != 20'000; ++i) {
        auto at = all.begin();
        std::advance(at, static_cast<std::ptrdiff_t>(from.below(all.size())));
        auto other = at->second;
        for (auto edits = 1 + from.below(4); edits-- != 0;) {
            const auto place = 1 + from.below(other.size() - 1);
            switch (from.below(4)) {
            case 0:
                other[place] = static_cast<char>(from.next());
                break;
            case 1:
                other[place] = static_cast<char>(from.below(4));
                break;
            case 2:
                other.resize(place + 1);
                break;
            default:
                other.insert(place, other.substr(place, from.below(130)));
            }
        }
        ASSERT_EQ(check(other), "") << at->first << ' ' << i;
    }
}
} // namespace
} // namespace kwaque::metadata::testing
