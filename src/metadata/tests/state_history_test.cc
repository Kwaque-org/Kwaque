#include "src/bytes/fragmented_buffer.h"
#include "src/metadata/apply.h"
#include "src/metadata/commands.h"
#include "src/metadata/tests/group_fixture.h"
#include "src/metadata/tests/state_fixture.h"
#include "src/metadata/tests/state_history.h"
#include "src/model/metadata_group.h"
#include "src/model/outcome.h"
#include "src/runtime/testing/allocation_failures.h"

#include <gtest/gtest.h>

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <iterator>
#include <map>
#include <span>
#include <sstream>
#include <string>
#include <utility>
#include <vector>

namespace kwaque::metadata::testing {
namespace {
std::vector<std::uint8_t> drawn(std::uint64_t seed, std::size_t size) {
    draws from{seed};
    std::vector<std::uint8_t> bytes(size);
    for (auto& one : bytes)
        one = static_cast<std::uint8_t>(from.next());
    return bytes;
}
bytes::fragmented_buffer buffer(const std::string& raw) {
    return bytes::fragmented_buffer::copy_of(std::span<const char>{raw})
      .value();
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
           root / "src/metadata/tests/testdata/metadata_state_fuzz_corpus"}) {
        std::ifstream file{one.path(), std::ios::binary};
        all.emplace_back(
          one.path().stem().string(),
          std::vector<std::uint8_t>{std::istreambuf_iterator<char>{file}, {}});
    }
    return all;
}
TEST(StateHistoryTest, OfTheSeeds) {
    const auto all = seeds();
    EXPECT_GT(all.size(), 5U);
    for (const auto& [name, bytes] : all) {
        const auto one = run_state_history(bytes);
        EXPECT_EQ(one.broke, "") << name << ", step " << one.step;
        EXPECT_GT(one.applied, 1U) << name;
    }
}

TEST(StateHistoryTest, AtRandom) {
    const std::uint64_t count = std::getenv("KWAQUE_FULL_SWEEPS") ? 4'000 : 200;
    const auto offset = runtime::testing::sweep_offset();
    state_history_report all;
    for (std::uint64_t i = 0; i != count; ++i) {
        const auto seed = 1 + offset * count + i;
        const auto one = run_state_history(
          drawn(seed, state_history_max_input));
        ASSERT_EQ(one.broke, "") << "seed " << seed << ", step " << one.step;
        all.applied += one.applied;
        all.refused += one.refused;
        all.defects += one.defects;
        all.garbled += one.garbled;
        all.restarts += one.restarts;
        all.walks += one.walks;
    }
    std::printf(
      "%llu histories: %llu applied, %llu refused, %llu defects, %llu garbled, "
      "%llu restarts, %llu walks\n",
      static_cast<unsigned long long>(count),
      static_cast<unsigned long long>(all.applied),
      static_cast<unsigned long long>(all.refused),
      static_cast<unsigned long long>(all.defects),
      static_cast<unsigned long long>(all.garbled),
      static_cast<unsigned long long>(all.restarts),
      static_cast<unsigned long long>(all.walks));
    for (const auto met :
         {all.applied,
          all.refused,
          all.defects,
          all.garbled,
          all.restarts,
          all.walks})
        EXPECT_GT(met, count);
}

// How often each kind of command was applied.
std::map<command_kind, std::uint64_t> changes_of(
  const std::vector<std::string>& log,
  const std::vector<command_verdict>& told) {
    std::map<command_kind, std::uint64_t> all;
    for (std::size_t i = 0; i != log.size(); ++i)
        if (told[i] && told[i]->result == model::metadata_result::applied)
            ++all[kind_of(decode_command(buffer(log[i]))->body)];
    return all;
}
constexpr auto frozen = "src/metadata/tests/testdata/state_history.txt";
std::string hex(const std::string& raw) {
    constexpr std::string_view digits = "0123456789abcdef";
    std::string text;
    for (const auto one : raw) {
        const auto octet = static_cast<std::uint8_t>(one);
        text += digits[octet >> 4U];
        text += digits[octet & 0xfU];
    }
    return text;
}
std::string unhex(const std::string& text) {
    std::string raw;
    for (std::size_t i = 0; i + 1 < text.size(); i += 2)
        raw += static_cast<char>(std::stoi(text.substr(i, 2), nullptr, 16));
    return raw;
}

// A log that was written once, with what each of its commands was answered and
// the digest of the state after it. What a command does never changes: a state
// that comes out otherwise would be another on every broker that has this log
// already, so a change is a new version of the command, and never of this file.
TEST(StateHistoryTest, AWrittenLogMeansWhatItMeant) {
    if (const auto* into = std::getenv("KWAQUE_WRITE_STATE_HISTORY")) {
        std::ofstream file{into};
        bare_group group{{model::group_kind::vnode, 0}};
        // Of many the one that has the most of what is rare.
        state_history_report made;
        std::uint64_t most = 0;
        for (std::uint64_t seed = 1; seed != 400; ++seed) {
            auto one = run_state_history(drawn(seed, std::size_t{3} * 640));
            ASSERT_EQ(one.broke, "");
            const auto rare = changes_of(one.log, one.told);
            std::uint64_t least = UINT64_MAX;
            for (const auto kind :
                 {command_kind::seal_topic,
                  command_kind::topic_sealed,
                  command_kind::delete_topic,
                  command_kind::purge_topic,
                  command_kind::seal_range,
                  command_kind::delete_range,
                  command_kind::alter_topic_policy,
                  command_kind::update_range_policy,
                  command_kind::open_segment,
                  command_kind::begin_roll,
                  command_kind::fail_roll,
                  command_kind::seal_segment,
                  command_kind::expire_segments,
                  command_kind::segments_deleted,
                  command_kind::trim_range,
                  command_kind::declare_lost,
                  command_kind::init_producer,
                  command_kind::expire_producers,
                  command_kind::producers_active}) {
                const auto at = rare.find(kind);
                least = std::min(least, at == rare.end() ? 0 : at->second);
            }
            if (least <= most) continue;
            most = least;
            made = std::move(one);
        }
        for (const auto& raw : made.log) {
            const auto told = group.apply(*decode_command(buffer(raw)));
            file << text_of(told) << ' ' << digest_of(group.snapshot()) << ' '
                 << hex(raw) << '\n';
        }
    }
    const auto* directory = std::getenv("TEST_SRCDIR");
    const auto* workspace = std::getenv("TEST_WORKSPACE");
    std::ifstream file{
      directory && workspace
        ? std::string{directory} + "/" + workspace + "/" + frozen
        : std::string{frozen}};
    ASSERT_TRUE(file);
    bare_group group{{model::group_kind::vnode, 0}};
    std::string line;
    std::size_t index = 0;
    std::vector<std::string> log;
    std::vector<command_verdict> all;
    while (std::getline(file, line)) {
        ++index;
        std::istringstream words{line};
        std::string told, digest, raw;
        words >> told >> digest >> raw;
        const auto what = decode_command(buffer(unhex(raw)));
        ASSERT_TRUE(what) << "command " << index;
        const auto kind = static_cast<int>(kind_of(what->body));
        const auto now = group.apply(*what);
        log.push_back(unhex(raw));
        all.push_back(now);
        ASSERT_EQ(text_of(now), told)
          << "command " << index << " of kind " << kind;
        ASSERT_EQ(digest_of(group.snapshot()), digest)
          << "the state after command " << index << " of kind " << kind;
    }
    EXPECT_GT(index, 150U);
    // Every kind that a vnode takes did its work more than once.
    const auto met = changes_of(log, all);
    for (const auto& [kind, key, of_client, grows] : command_table) {
        if (kind == command_kind::catalog_bootstrap) continue;
        const auto at = met.find(kind);
        ASSERT_NE(at, met.end()) << static_cast<int>(kind);
        EXPECT_GE(at->second, kind == command_kind::vnode_bootstrap ? 1U : 2U);
    }
}

} // namespace
} // namespace kwaque::metadata::testing
