#include "src/base/fixed_text.h"

#include <gtest/gtest.h>

#include <array>
#include <cstdint>
#include <limits>
#include <string_view>

namespace {

using namespace std::string_view_literals;

TEST(FixedTextTest, KeepsWhatFits) {
    kwaque::fixed_text<8> text;
    text.append("shard=");
    text.append_number(42);
    EXPECT_EQ(text.view(), "shard=42");
    text.append('x');
    EXPECT_EQ(text.view(), "shard=42");

    kwaque::fixed_text<8> cut;
    cut.append("shard=");
    cut.append("seven");
    EXPECT_EQ(cut.view(), "shard=se");
}

TEST(FixedTextTest, WritesNumbersAndHexadecimal) {
    kwaque::fixed_text<128> text;
    text.append_number(std::numeric_limits<std::uint64_t>::max());
    text.append(' ');
    text.append_hex(0xabcU, 16);
    text.append(' ');
    text.append_hex(0x1234U, 2);
    text.append(' ');
    const std::array<std::uint8_t, 3> bytes{0x00, 0x7f, 0xff};
    text.append_hex(bytes);
    EXPECT_EQ(text.view(), "18446744073709551615 0000000000000abc 34 007fff"sv);
}

TEST(FixedTextTest, EscapesEveryUnprintableByteOntoOneLine) {
    kwaque::fixed_text<128> text;
    text.append_escaped("a\\b\nc\rd\te\x01\x7f\xff", 64);
    EXPECT_EQ(text.view(), R"(a\\b\nc\rd\te\x01\x7f\xff)"sv);

    kwaque::fixed_text<128> bounded;
    bounded.append_escaped("abcdef", 3);
    EXPECT_EQ(bounded.view(), "abc<truncated>"sv);
}

TEST(FixedTextTest, KeepsTextOnOneLineWithoutEscapingItAgain) {
    kwaque::fixed_text<128> text;
    text.append_on_one_line("a\\x01b\nc\x02", 64);
    EXPECT_EQ(text.view(), R"(a\x01b\nc\x02)"sv);
}

} // namespace
