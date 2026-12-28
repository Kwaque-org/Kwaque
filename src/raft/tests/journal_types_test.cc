#include "src/base/units.h"
#include "src/raft/journal_types.h"

#include <gtest/gtest.h>

#include <array>
#include <cstddef>
#include <cstdint>
#include <initializer_list>
#include <type_traits>
#include <vector>

namespace kwaque::raft {
namespace {
template<typename Id>
Id id(std::uint8_t value) {
    std::array<std::uint8_t, Id::width> bytes{};
    bytes.fill(value);
    return Id::make(bytes).value();
}
std::vector<voter_key> keys(std::initializer_list<int> of) {
    std::vector<voter_key> made;
    for (const auto one : of) {
        const auto value = static_cast<std::uint8_t>(one);
        made.push_back(
          {id<model::broker_id>(value), id<replica_incarnation_id>(value)});
    }
    return made;
}
using lists = group_configuration::lists;

static_assert(!std::is_convertible_v<log_index, log_term>);
static_assert(!std::is_default_constructible_v<group_configuration>);

TEST(JournalTypesTest, AConfigurationKeepsItsLists) {
    const auto made = group_configuration::make(
      {.voters = keys({1, 3}),
       .outgoing = keys({1, 2}),
       .learners = keys({4}),
       .learners_next = keys({2}),
       .auto_leave = true});
    ASSERT_TRUE(made.has_value());
    const auto same = [](auto part, const std::vector<voter_key>& expected) {
        return std::vector<voter_key>(part.begin(), part.end()) == expected;
    };
    EXPECT_TRUE(same(made->voters(), keys({1, 3})));
    EXPECT_TRUE(same(made->outgoing(), keys({1, 2})));
    EXPECT_TRUE(same(made->learners(), keys({4})));
    EXPECT_TRUE(same(made->learners_next(), keys({2})));
    EXPECT_TRUE(same(made->members(), keys({1, 3, 1, 2, 4, 2})));
    EXPECT_TRUE(made->joint());
    EXPECT_TRUE(made->auto_leave());
}

TEST(JournalTypesTest, AConfigurationNoGroupCanHaveIsRefused) {
    std::vector<voter_key> many;
    for (std::uint8_t i = 1; i <= 17; ++i)
        many.push_back(
          {id<model::broker_id>(i), id<replica_incarnation_id>(i)});
    const std::vector<voter_key> sixteen(many.begin(), many.end() - 1);
    EXPECT_TRUE(group_configuration::make({.voters = sixteen}).has_value());

    // A broker holds one replica of a group: a second in a list never answers.
    // One that replaces another comes in while that one goes out.
    auto twins = keys({1, 1});
    EXPECT_FALSE(group_configuration::make({.voters = twins}).has_value());
    twins[1].replica = id<replica_incarnation_id>(2);
    EXPECT_FALSE(group_configuration::make({.voters = twins}).has_value());
    EXPECT_FALSE(
      group_configuration::make({.voters = keys({3}), .learners = twins})
        .has_value());
    EXPECT_TRUE(
      group_configuration::make({.voters = {twins[1]}, .outgoing = {twins[0]}})
        .has_value());

    auto nil_broker = keys({1});
    nil_broker[0].broker = {};
    auto nil_replica = keys({1});
    nil_replica[0].replica = {};
    const std::vector<lists> refused{
      {},
      {.outgoing = keys({1})},
      {.voters = many},
      {.voters = keys({2, 1})},
      {.voters = nil_broker},
      {.voters = nil_replica},
      {.voters = keys({1}), .outgoing = many},
      {.voters = keys({20}), .learners = many},
      {.voters = keys({1}), .learners = keys({3, 2})},
      {.voters = keys({1}), .learners = keys({1})},
      {.voters = keys({1}), .outgoing = keys({2}), .learners = keys({2})},
      {.voters = keys({1}), .learners_next = keys({2})},
      {.voters = keys({1}), .outgoing = keys({2}), .learners_next = keys({3})},
      {.voters = keys({1}), .outgoing = keys({1}), .learners_next = keys({1})},
      {.voters = keys({1}), .auto_leave = true}};
    for (std::size_t i = 0; i != refused.size(); ++i)
        EXPECT_FALSE(group_configuration::make(refused[i]).has_value()) << i;
    // Lists that say more than there is.
    EXPECT_FALSE(
      group_configuration::make(keys({1, 2}), 2, 1, 0, false).has_value());
}

TEST(JournalTypesTest, ASnapshotReferenceIsWithinItsFiles) {
    // The least there is: a page of the group's state, then the root.
    const snapshot_reference right{
      .last_index = log_index{1},
      .last_term = log_term{1},
      .file_count = 1,
      .root_bytes = snapshot_page_unit,
      .root_position = 4096,
      .root_digest = codec::immutable_object_digest{codec::content_digest{1}},
      .state_bytes = byte_count{8192}};
    EXPECT_TRUE(validate_snapshot_reference(right).has_value());
    const auto valid = [&](auto change) {
        auto value = right;
        change(value);
        return validate_snapshot_reference(value).has_value();
    };
    constexpr std::uint64_t file = 256 * 65536;
    const auto largest = [&](std::uint64_t more) {
        return valid([&](auto& r) {
            r.file_count = 1024;
            r.root_bytes = byte_count{65536};
            r.root_position = file - 65536;
            r.state_bytes = byte_count{1024 * file + more};
        });
    };
    EXPECT_TRUE(largest(0));
    EXPECT_FALSE(largest(4096));
    // Each file before the last has a page, and a root may begin the last.
    const auto two = [&](std::uint64_t position, std::uint64_t state) {
        return valid([&](auto& r) {
            r.file_count = 2;
            r.root_position = position;
            r.state_bytes = byte_count{state};
        });
    };
    EXPECT_TRUE(two(0, 8192));
    EXPECT_FALSE(two(0, 4096));
    EXPECT_TRUE(two(0, 4096 + file));
    EXPECT_FALSE(two(0, 8192 + file));
    EXPECT_FALSE(two(file, 2 * file));
    // Of one file the root's end is the end, and the root is not all of it.
    EXPECT_FALSE(valid([](auto& r) { r.state_bytes = byte_count{12288}; }));
    EXPECT_FALSE(valid([](auto& r) {
        r.root_position = 0;
        r.state_bytes = byte_count{4096};
    }));
    EXPECT_FALSE(valid([](auto& r) { r.last_index = {}; }));
    EXPECT_FALSE(valid([](auto& r) {
        r.root_digest = codec::immutable_object_digest{codec::content_digest{}};
    }));
    EXPECT_FALSE(valid([](auto& r) { r.last_term = {}; }));
    EXPECT_FALSE(valid([](auto& r) { r.file_count = 0; }));
    EXPECT_FALSE(valid([](auto& r) {
        r.file_count = 1025;
        r.state_bytes = byte_count{8192 + 1024 * 4096};
    }));
    EXPECT_FALSE(valid([](auto& r) {
        r.root_bytes = {};
        r.state_bytes = byte_count{4096};
    }));
    EXPECT_FALSE(valid([](auto& r) {
        r.root_bytes = byte_count{69632};
        r.state_bytes = byte_count{4096 + 69632};
    }));
    // Between the bounds two files leave, only the unit refuses them.
    EXPECT_TRUE(two(4096, 16384));
    EXPECT_FALSE(two(4097, 16384));
    for (const std::uint64_t root : {4095U, 4097U})
        EXPECT_FALSE(valid([&](auto& r) {
            r.file_count = 2;
            r.root_bytes = byte_count{root};
            r.state_bytes = byte_count{16384};
        }));
    EXPECT_FALSE(two(4096, 12289));
}
} // namespace
} // namespace kwaque::raft
