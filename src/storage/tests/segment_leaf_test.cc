#include "src/codec/digest.h"
#include "src/codec/xxh3.h"
#include "src/model/position.h"
#include "src/storage/segment_leaf.h"

#include <gtest/gtest.h>

#include <array>
#include <cstdint>

namespace {
namespace model = kwaque::model;
namespace codec = kwaque::codec;
using kwaque::storage::segment_content_leaf;
using kwaque::storage::segment_leaf_step_bytes;

model::range_logical_span span(std::uint64_t begin, std::uint64_t end) {
    return model::range_logical_span::make(
             model::range_logical_end{begin}, model::range_logical_end{end})
      .value();
}
codec::semantic_batch_digest digest(unsigned char byte) {
    codec::content_digest value;
    value.fill(byte);
    return codec::semantic_batch_digest{value};
}
codec::content_digest hex(const char (&text)[33]) {
    codec::content_digest value{};
    const auto nibble = [](char c) {
        return static_cast<unsigned char>(c <= '9' ? c - '0' : c - 'a' + 10);
    };
    for (std::size_t i = 0; i != value.size(); ++i)
        value[i] = static_cast<unsigned char>(
          (nibble(text[2 * i]) << 4U) | nibble(text[2 * i + 1]));
    return value;
}

TEST(SegmentLeafTest, StartsAtZero) {
    EXPECT_EQ(segment_content_leaf{}.value(), codec::content_digest{});
    EXPECT_EQ(segment_leaf_step_bytes, 48U);
}

// Each fold hashes the leaf, the span's begin and end as little-endian u64
// and the digest; the values are an independent XXH3-128's.
TEST(SegmentLeafTest, FoldsEachBatchAfterTheLeaf) {
    segment_content_leaf leaf;
    leaf.fold(span(100, 101), digest(0x11));
    EXPECT_EQ(leaf.value(), hex("4ebf62b55e045fe9aa09a1bd57e6f5b4"));
    std::array<unsigned char, 48> step{};
    step[16] = 100;
    step[24] = 101;
    for (std::size_t i = 32; i != 48; ++i)
        step[i] = 0x11;
    EXPECT_EQ(leaf.value(), codec::xxh3_128(step.data(), step.size()));
    leaf.fold(span(101, 103), digest(0x22));
    EXPECT_EQ(leaf.value(), hex("31ea9e39ed6a589ca563f0e543e81ae4"));
}

// A batch out of order, or one twice, is another leaf.
TEST(SegmentLeafTest, OrderAndRepetitionChangeIt) {
    segment_content_leaf ordered, swapped, twice;
    ordered.fold(span(100, 101), digest(0x11));
    ordered.fold(span(101, 103), digest(0x22));
    swapped.fold(span(101, 103), digest(0x22));
    swapped.fold(span(100, 101), digest(0x11));
    twice.fold(span(100, 101), digest(0x11));
    twice.fold(span(100, 101), digest(0x11));
    EXPECT_EQ(swapped.value(), hex("57121acca1487cdaa52c0169b1a88445"));
    EXPECT_EQ(twice.value(), hex("c6addffe39d16ee00a237fe53b710c26"));
    EXPECT_NE(ordered, swapped);
    EXPECT_NE(ordered, twice);
}

} // namespace
