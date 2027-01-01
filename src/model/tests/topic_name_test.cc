#include "src/base/error.h"
#include "src/model/identity.h"
#include "src/model/topic_name.h"

#include <gtest/gtest.h>

#include <algorithm>
#include <array>
#include <cstdint>
#include <string>
#include <string_view>
#include <vector>

namespace {

using kwaque::model::is_reserved;
using kwaque::model::is_topic_name;
using kwaque::model::name_key;
using kwaque::model::tenant_id;
using kwaque::model::topic_name;

tenant_id tenant(std::uint8_t first) {
    std::array<std::uint8_t, 16> octets{};
    octets.front() = first;
    octets.back() = 1;
    return tenant_id::make(octets).value();
}

TEST(TopicNameTest, TakesValidNames) {
    const std::string longest(249, 'a');
    for (const std::string_view text :
         {std::string_view{"valid"},
          std::string_view{"TOPIC"},
          std::string_view{"nAmEs"},
          std::string_view{"ar6"},
          std::string_view{"VaL1d"},
          std::string_view{"_0-9_."},
          std::string_view{"..."},
          std::string_view{"-"},
          std::string_view{longest}}) {
        const auto name = topic_name::make(text);
        ASSERT_TRUE(name.has_value()) << text;
        EXPECT_EQ(name->text(), text);
    }
}

TEST(TopicNameTest, RefusesInvalidNames) {
    const std::string longer(250, 'a');
    for (const std::string_view text :
         {std::string_view{},
          std::string_view{"foo bar"},
          std::string_view{".."},
          std::string_view{"foo:bar"},
          std::string_view{"foo=bar"},
          std::string_view{"."},
          std::string_view{longer}}) {
        const auto name = topic_name::make(text);
        ASSERT_FALSE(name.has_value()) << text;
        EXPECT_EQ(name.error(), kwaque::errc::invalid_argument);
    }
}

// Every octet, so that none past ASCII passes for a letter in any locale.
TEST(TopicNameTest, TakesNoOctetButItsAlphabet) {
    constexpr std::string_view alphabet
      = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789._-";
    std::size_t taken = 0;
    for (int octet = 0; octet != 256; ++octet) {
        const auto at = static_cast<char>(octet);
        const std::string text{'a', at, 'z'};
        const bool valid = alphabet.contains(at);
        EXPECT_EQ(is_topic_name(text), valid) << octet;
        taken += valid ? 1 : 0;
    }
    EXPECT_EQ(taken, 65U);
}

TEST(TopicNameTest, AReservedNameIsAValidOne) {
    for (const auto* text : {"__kwaque", "__kwaque_audit", "__kwaque.x"}) {
        const auto name = topic_name::make(text);
        ASSERT_TRUE(name.has_value()) << text;
        EXPECT_TRUE(is_reserved(*name)) << text;
    }
    for (const auto* text : {"_kwaque", "__kwaqu", "__Kwaque", "x__kwaque"})
        EXPECT_FALSE(is_reserved(topic_name::make(text).value())) << text;
}

TEST(TopicNameTest, KeysOrderByTenantAndThenByTheNamesBytes) {
    std::vector<topic_name> names;
    for (const auto* text :
         {"-", ".a", "0", "A", "Z", "_", "a", "a-", "aa", "b"})
        names.push_back(topic_name::make(text).value());
    std::vector<name_key> keys;
    for (const auto first :
         std::to_array<std::uint8_t>({0x01, 0x7f, 0x80, 0xff}))
        for (const auto& name : names)
            keys.emplace_back(tenant(first), name);
    EXPECT_TRUE(std::ranges::is_sorted(keys));
    EXPECT_TRUE(std::ranges::adjacent_find(keys) == keys.end());
    const auto again = topic_name::make("aa").value();
    EXPECT_EQ(name_key(tenant(1), again), keys[8]);
    EXPECT_NE(name_key(tenant(2), again), keys[8]);
}

} // namespace
