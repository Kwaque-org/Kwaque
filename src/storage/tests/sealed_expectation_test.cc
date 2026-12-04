#include "src/base/error.h"
#include "src/base/units.h"
#include "src/codec/digest.h"
#include "src/codec/error.h"
#include "src/model/epoch.h"
#include "src/model/identity.h"
#include "src/model/position.h"
#include "src/runtime/file_position.h"
#include "src/storage/footer_format.h"
#include "src/storage/format_context.h"
#include "src/storage/local_metadata.h"
#include "src/storage/sealed_expectation.h"
#include "src/storage/sparse_index_format.h"
#include "src/storage/tests/sealed_expectation_fixture.h"

#include <gtest/gtest.h>

#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <fstream>
#include <iterator>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <variant>
#include <vector>

namespace {
namespace model = kwaque::model;
namespace codec = kwaque::codec;
using namespace kwaque::storage;
using namespace kwaque::storage::testing::sealed_fixture;
using kwaque::byte_count;
using kwaque::errc;
using kwaque::runtime::file_position;

void expect_same(
  const sealed_segment_expectation& left,
  const sealed_segment_expectation& right) {
    EXPECT_EQ(left.device, right.device);
    EXPECT_EQ(left.generation, right.generation);
    EXPECT_EQ(left.publication, right.publication);
    EXPECT_EQ(left.descriptor, right.descriptor);
    EXPECT_EQ(left.history, right.history);
    EXPECT_EQ(left.extent, right.extent);
    ASSERT_EQ(left.roots.size(), right.roots.size());
    for (std::size_t i = 0; i != left.roots.size(); ++i) {
        ASSERT_EQ(left.roots[i].index(), right.roots[i].index());
        if (
          const auto* scope = std::get_if<sparse_index_context>(&left.roots[i]))
            EXPECT_EQ(*scope, std::get<sparse_index_context>(right.roots[i]));
        if (const auto* at = std::get_if<footer_expectation>(&left.roots[i])) {
            const auto& other = std::get<footer_expectation>(right.roots[i]);
            EXPECT_EQ(at->history, other.history);
            EXPECT_EQ(at->position, other.position);
        }
    }
}
std::vector<char> encoded(const sealed_segment_expectation& value) {
    const auto made = encode_sealed_expectation(value);
    EXPECT_TRUE(made.has_value());
    if (!made) return {};
    const auto bytes = made->bytes();
    return {bytes.begin(), bytes.end()};
}
std::uint64_t
le(std::span<const char> bytes, std::size_t at, std::size_t width) {
    std::uint64_t value = 0;
    for (std::size_t i = 0; i != width; ++i)
        value |= std::uint64_t{static_cast<unsigned char>(bytes[at + i])}
                 << (8U * i);
    return value;
}
template<std::size_t N>
std::array<char, N> slice(std::span<const char> bytes, std::size_t at) {
    std::array<char, N> out{};
    std::copy_n(
      bytes.begin() + static_cast<std::ptrdiff_t>(at), N, out.begin());
    return out;
}
void put(
  std::vector<char>& bytes,
  std::size_t at,
  std::uint64_t value,
  std::size_t width) {
    for (std::size_t i = 0; i != width; ++i)
        bytes[at + i] = static_cast<char>((value >> (8U * i)) & 0xffU);
}
// Refused with `code` by the check of the field at `offset`, where the
// decoder reports what it refused.
void expect_refused(
  const std::vector<char>& bytes, errc code, std::uint64_t offset) {
    const auto decoded = decode_sealed_expectation(bytes);
    ASSERT_FALSE(decoded.has_value());
    EXPECT_EQ(decoded.error().code(), code);
    EXPECT_EQ(decoded.error().byte_offset(), offset);
}
// One seed of the expectation's fuzz corpus, as replayed.
std::vector<char> seed(std::string_view name) {
    const auto* directory = std::getenv("TEST_SRCDIR");
    const auto* workspace = std::getenv("TEST_WORKSPACE");
    const auto root = directory && workspace
                        ? std::string{directory} + "/" + workspace + "/"
                        : std::string{};
    std::ifstream file{
      root + "src/storage/tests/testdata/sealed_expectation_fuzz_corpus/"
        + std::string{name} + ".bin",
      std::ios::binary};
    return {std::istreambuf_iterator<char>(file), {}};
}

TEST(SealedExpectationTest, SizeIsFixedBytesAndSixtyARoot) {
    EXPECT_EQ(sealed_expectation_fixed_bytes, 296U);
    EXPECT_EQ(sealed_expectation_bytes(1), 356U);
    EXPECT_EQ(sealed_expectation_bytes(2), 416U);
    // An index root and a sealed-retry root, each at most once.
    EXPECT_EQ(sealed_expectation_maximum_roots, 2U);
    EXPECT_EQ(sealed_expectation_maximum_bytes, 416U);
    EXPECT_EQ(encoded(sealed(false)).size(), 356U);
    EXPECT_EQ(encoded(sealed(true)).size(), 416U);
}

// Each field at the offset and width the frozen layout gives it, in the
// codec of the record it comes from.
TEST(SealedExpectationTest, FieldsLieWhereTheLayoutPutsThem) {
    const auto value = sealed(true);
    const auto bytes = encoded(value);
    ASSERT_EQ(bytes.size(), 416U);
    const std::span<const char> all{bytes};
    EXPECT_EQ(le(all, 0, 2), 1U);
    EXPECT_EQ(le(all, 2, 2), 2U);
    EXPECT_EQ(le(all, 4, 4), 1U);
    std::array<char, 16> device{};
    std::ranges::copy(value.device.bytes(), device.begin());
    EXPECT_EQ(slice<16>(all, 8), device);
    EXPECT_EQ(le(all, 24, 8), 3U);
    const codec::field_context c{};
    EXPECT_EQ(
      detail::read_local_descriptor(slice<120>(all, 32), c).value(),
      value.descriptor);
    EXPECT_EQ(
      detail::read_local_footer_reference(slice<48>(all, 152), c).value(),
      *value.publication.boundary);
    EXPECT_EQ(le(all, 200, 8), 100U);
    EXPECT_EQ(le(all, 208, 8), 102U);
    EXPECT_EQ(le(all, 216, 8), 0U);
    EXPECT_EQ(le(all, 224, 8), 2U);
    EXPECT_EQ(le(all, 232, 8), 4096U);
    EXPECT_EQ(le(all, 240, 8), 8192U);
    for (std::size_t i = 0; i != 16; ++i)
        EXPECT_EQ(static_cast<unsigned char>(bytes[248 + i]), 0x53U);
    for (std::size_t i = 16; i != 32; ++i)
        EXPECT_EQ(bytes[248 + i], 0);
    EXPECT_EQ(le(all, 280, 8), 12288U);
    EXPECT_EQ(le(all, 288, 8), 4096U);
    EXPECT_EQ(
      detail::read_local_root(slice<60>(all, 296), c).value(), index_root());
    EXPECT_EQ(
      detail::read_local_root(slice<60>(all, 356), c).value(), retry_root());
}

// The two-root encoding, as an encoder written from the layout alone makes
// it for these values.
TEST(SealedExpectationTest, MatchesTheLayoutsOwnEncoding) {
    constexpr std::string_view golden
      = "0100020001000000090909090909090909090909090909090300000000000000"
        "0101010101010101010101010101010102020202020202020202020202020202"
        "0303030303030303030303030303030304040404040404040404040404040404"
        "0500000000000000000000000000000000000000000000000010000001000100"
        "0108000000000000000010000000000000a0b830460300000020000000000000"
        "0010000007000000515151515151515151515151515151510000000000000000"
        "0000000000000000640000000000000066000000000000000000000000000000"
        "0200000000000000001000000000000000200000000000005353535353535353"
        "5353535353535353000000000000000000000000000000000030000000000000"
        "0010000000000000010000005a00000000000000000000000000000000100000"
        "0100000052525252525252525252525252525252000000000000000000000000"
        "0000000002000000320000000000000000200000000000000010000001000000"
        "5151515151515151515151515151515100000000000000000000000000000000";
    const auto bytes = encoded(sealed(true));
    ASSERT_EQ(bytes.size() * 2, golden.size());
    std::string text;
    for (const char byte : bytes) {
        constexpr std::string_view digits = "0123456789abcdef";
        const auto value = static_cast<unsigned char>(byte);
        text.push_back(digits[value >> 4U]);
        text.push_back(digits[value & 0xfU]);
    }
    EXPECT_EQ(text, golden);
}

TEST(SealedExpectationTest, RoundTripsWhatASealPublishes) {
    for (const bool indexed : {false, true}) {
        const auto value = sealed(indexed);
        const auto bytes = encoded(value);
        const auto decoded = decode_sealed_expectation(bytes);
        ASSERT_TRUE(decoded.has_value());
        expect_same(*decoded, value);
        EXPECT_EQ(encoded(*decoded), bytes);
    }
}

// Whatever would not come back as it is given is refused at encode.
TEST(SealedExpectationTest, EncodeRefusesWhatDoesNotFollowFromTheRest) {
    using mutation = void (*)(sealed_segment_expectation&);
    const std::array<mutation, 20> mutations{
      // A data start a footer's location may not have, and an extent that
      // begins before it, each with every root's context agreeing.
      [](sealed_segment_expectation& x) {
          x.history.data_start = file_position{0};
          x.roots.back() = footer_expectation{x.history, file_position{8192}};
      },
      [](sealed_segment_expectation& x) {
          x.history.data_start = file_position{6144};
          x.roots.back() = footer_expectation{x.history, file_position{8192}};
      },
      [](sealed_segment_expectation& x) {
          x.history.data_start = file_position{8192};
          x.roots.back() = footer_expectation{x.history, file_position{8192}};
      },
      [](sealed_segment_expectation& x) {
          x.history.logical_origin = model::range_logical_end{99};
      },
      // A history the sealed-retry root's context agrees with, that the
      // descriptor and extent do not give.
      [](sealed_segment_expectation& x) {
          x.history.logical_origin = model::range_logical_end{99};
          x.roots.back() = footer_expectation{x.history, file_position{8192}};
      },
      [](sealed_segment_expectation& x) {
          x.history.physical_origin = model::segment_relative_end{1};
      },
      [](sealed_segment_expectation& x) {
          x.history.alignment
            = storage_alignment::make(byte_count{512}).value();
      },
      [](sealed_segment_expectation& x) {
          x.history.segment = segment_context::make(
                                id<model::cluster_id>(1),
                                id<model::topic_id>(2),
                                id<model::range_id>(3),
                                id<model::segment_id>(7),
                                model::segment_generation::make(5).value())
                                .value();
      },
      [](sealed_segment_expectation& x) {
          x.roots.front() = sparse_index_context::make(
                              segment(),
                              covered(),
                              codec::extent_digest{digest(0x54)},
                              alignment())
                              .value();
      },
      [](sealed_segment_expectation& x) {
          x.roots.back() = footer_expectation{history(), file_position{4096}};
      },
      [](sealed_segment_expectation& x) {
          auto other = history();
          other.data_start = file_position{8192};
          x.roots.back() = footer_expectation{other, file_position{8192}};
      },
      [](sealed_segment_expectation& x) {
          x.roots.front() = footer_expectation{history(), file_position{8192}};
      },
      [](sealed_segment_expectation& x) {
          x.extent.file_end = file_position{16384};
      },
      [](sealed_segment_expectation& x) {
          x.publication.boundary = local_footer_reference::make(
                                     file_position{8192},
                                     byte_count{4096},
                                     6,
                                     codec::immutable_object_digest{
                                       digest(0x51)})
                                     .value();
      },
      [](sealed_segment_expectation& x) {
          std::swap(x.publication.roots.front(), x.publication.roots.back());
          std::swap(x.roots.front(), x.roots.back());
      },
      [](sealed_segment_expectation& x) {
          x.publication.state = local_object_state::recovering;
      },
      [](sealed_segment_expectation& x) { x.publication.boundary.reset(); },
      [](sealed_segment_expectation& x) { x.roots.pop_back(); },
      [](sealed_segment_expectation& x) { x.device = device_store_id{}; },
      [](sealed_segment_expectation& x) {
          x.publication.roots.erase(x.publication.roots.begin() + 1);
          x.roots.erase(x.roots.begin() + 1);
      },
    };
    ASSERT_TRUE(encode_sealed_expectation(sealed(true)).has_value());
    for (std::size_t i = 0; i != mutations.size(); ++i) {
        auto value = sealed(true);
        mutations[i](value);
        const auto refused = encode_sealed_expectation(value);
        ASSERT_FALSE(refused.has_value()) << "mutation " << i;
        EXPECT_EQ(refused.error().code(), errc::invalid_argument)
          << "mutation " << i;
    }
}

// One field out of its bounds at a time, every other one as encoded.
TEST(SealedExpectationTest, DecodeRefusesEveryFieldOutOfItsBounds) {
    const auto good = encoded(sealed(true));
    ASSERT_EQ(good.size(), 416U);
    ASSERT_TRUE(decode_sealed_expectation(good).has_value());
    const auto with =
      [&good](std::size_t at, std::uint64_t value, std::size_t width) {
          auto bytes = good;
          put(bytes, at, value, width);
          return bytes;
      };
    expect_refused(with(0, 0, 2), errc::malformed_data, 0);
    expect_refused(with(0, 2, 2), errc::unsupported_format, 0);
    expect_refused(with(2, 0, 2), errc::malformed_data, 2);
    expect_refused(with(2, 5, 2), errc::malformed_data, 2);
    // Three or four roots, with the bytes for them: more than a sealed
    // publication holds.
    for (const std::size_t count : {3U, 4U}) {
        auto bytes = with(2, count, 2);
        bytes.resize(sealed_expectation_bytes(count));
        for (std::ptrdiff_t at = 416; at < std::ssize(bytes); at += 60)
            std::copy_n(good.begin() + 356, 60, bytes.begin() + at);
        expect_refused(bytes, errc::malformed_data, 2);
    }
    // One root, its index root alone: no sealed-retry root follows it.
    {
        auto bytes = with(2, 1, 2);
        bytes.resize(sealed_expectation_bytes(1));
        expect_refused(bytes, errc::malformed_data, 356);
    }
    expect_refused(with(4, 0, 4), errc::malformed_data, 4);
    expect_refused(with(4, 3, 4), errc::malformed_data, 4);
    expect_refused(with(4, 2, 4), errc::malformed_data, 4);
    {
        auto nil = with(8, 0, 8);
        put(nil, 16, 0, 8);
        expect_refused(nil, errc::malformed_data, 8);
    }
    expect_refused(with(24, 0, 8), errc::malformed_data, 24);
    // The descriptor's reserved word, its retry depth and its lifetime.
    expect_refused(with(32 + 72, 1, 8), errc::malformed_data, 32 + 72);
    expect_refused(with(32 + 97, 0, 1), errc::malformed_data, 32 + 97);
    // The descriptor's own check reports where the descriptor begins.
    expect_refused(with(32 + 112, 0, 8), errc::malformed_data, 32);
    // The boundary: a durable footer's family, and a position, size or
    // digest that is not the sealed-retry root's.
    expect_refused(with(152 + 12, 6, 2), errc::malformed_data, 152 + 12);
    expect_refused(with(152, 12288, 8), errc::malformed_data, 152);
    expect_refused(with(152 + 8, 8192, 4), errc::malformed_data, 152);
    expect_refused(with(152 + 16, 0x61, 1), errc::malformed_data, 152);
    // The extent digest's reserved tail.
    expect_refused(with(248 + 16, 1, 1), errc::malformed_data, 248 + 16);
    // A file end that is not the sealed-retry root's end, and one past what
    // the descriptor lets the file hold.
    expect_refused(with(280, 16384, 8), errc::malformed_data, 280);
    expect_refused(with(280, 8192, 8), errc::malformed_data, 280);
    expect_refused(
      with(280, (1U << 20U) + 4096U, 8), errc::malformed_data, 280);
    // A data start that is zero, unaligned or above the sealed root, and one
    // above the extent, which the extent's check refuses.
    expect_refused(with(288, 0, 8), errc::malformed_data, 288);
    expect_refused(with(288, 6144, 8), errc::malformed_data, 288);
    expect_refused(with(288, 12288, 8), errc::malformed_data, 288);
    expect_refused(with(288, 8192, 8), errc::malformed_data, 200);
    // An extent its verifier would not admit: more records than offsets, an
    // unaligned begin, bytes running into the sealed root.
    expect_refused(with(224, 3, 8), errc::malformed_data, 200);
    expect_refused(with(232, 6144, 8), errc::malformed_data, 200);
    expect_refused(with(240, 12288, 8), errc::malformed_data, 200);
    // A root of more pages than an object holds, refused as the root's own
    // reader refuses it.
    expect_refused(with(296 + 24, 257, 4), errc::resource_exhausted, 296 + 24);
    // A root kind no sealed publication holds, the roots out of kind order,
    // and a second sealed-retry root.
    expect_refused(with(296, 3, 2), errc::malformed_data, 296);
    {
        auto swapped = good;
        std::copy_n(good.begin() + 296, 60, swapped.begin() + 356);
        std::copy_n(good.begin() + 356, 60, swapped.begin() + 296);
        expect_refused(swapped, errc::malformed_data, 356);
        auto twice = good;
        std::copy_n(good.begin() + 356, 60, twice.begin() + 296);
        expect_refused(twice, errc::malformed_data, 356);
    }
    // A byte missing anywhere, and one more.
    for (const std::size_t size : {0UL, 1UL, 295UL, 296UL, 415UL}) {
        std::vector<char> shorter(
          good.begin(), good.begin() + static_cast<std::ptrdiff_t>(size));
        expect_refused(shorter, errc::malformed_data, size);
    }
    {
        auto longer = good;
        longer.push_back(0);
        expect_refused(longer, errc::malformed_data, 416);
    }
}

// The corpus the fuzzer starts from: the two encodings a seal makes, and
// four refused ones, each the two-root encoding with one change. A layout
// change that leaves a seed stale fails here, not in the replay, which
// requires nothing of an input's outcome.
TEST(SealedExpectationTest, EverySeedIsWhatItsNameSays) {
    const auto two = encoded(sealed(true));
    EXPECT_EQ(seed("two_roots"), two);
    EXPECT_EQ(seed("one_root"), encoded(sealed(false)));
    auto moved = two;
    put(moved, 152, 4096, 8);
    EXPECT_EQ(seed("boundary_moved"), moved);
    expect_refused(seed("boundary_moved"), errc::malformed_data, 200);
    auto version = two;
    put(version, 0, 2, 2);
    EXPECT_EQ(seed("version_two"), version);
    expect_refused(seed("version_two"), errc::unsupported_format, 0);
    auto trailing = two;
    trailing.push_back(0);
    EXPECT_EQ(seed("trailing_byte"), trailing);
    expect_refused(seed("trailing_byte"), errc::malformed_data, 416);
    auto pages = two;
    put(pages, 296 + 24, 257, 4);
    EXPECT_EQ(seed("root_pages_past_limit"), pages);
    expect_refused(
      seed("root_pages_past_limit"), errc::resource_exhausted, 296 + 24);
}

// What a start makes from what it read is refused before it is encoded
// when the publication is not sealed or the extent does not begin at the
// segment's origin, and when a root names a context no sealed publication's
// root has.
TEST(SealedExpectationTest, ExpectSealedRefusesWhatIsNotASealedSegment) {
    const auto value = sealed(true);
    const auto make = [&value](
                        const local_object_publication& publication,
                        model::range_logical_end origin) {
        return expect_sealed(
          value.device,
          value.generation,
          publication,
          value.descriptor,
          origin,
          value.history.data_start,
          value.extent);
    };
    const auto made = make(value.publication, model::range_logical_end{100});
    ASSERT_TRUE(made.has_value());
    expect_same(*made, value);
    EXPECT_EQ(encoded(*made), encoded(value));
    auto recovering = value.publication;
    recovering.state = local_object_state::recovering;
    auto refused = make(recovering, model::range_logical_end{100});
    ASSERT_FALSE(refused.has_value());
    EXPECT_EQ(refused.error().code(), errc::wrong_context);
    auto unbounded = value.publication;
    unbounded.boundary.reset();
    refused = make(unbounded, model::range_logical_end{100});
    ASSERT_FALSE(refused.has_value());
    EXPECT_EQ(refused.error().code(), errc::wrong_context);
    refused = make(value.publication, model::range_logical_end{99});
    ASSERT_FALSE(refused.has_value());
    EXPECT_EQ(refused.error().code(), errc::wrong_context);
    auto checkpointed = value.publication;
    checkpointed.roots.front() = local_root_reference::make(
                                   local_root_kind::checkpoint,
                                   local_object_sequence::make(90).value(),
                                   file_position{0},
                                   byte_count{4096},
                                   page_count::make(1).value(),
                                   codec::immutable_object_digest{digest(0x52)})
                                   .value();
    refused = make(checkpointed, model::range_logical_end{100});
    ASSERT_FALSE(refused.has_value());
    EXPECT_EQ(refused.error().code(), errc::invalid_argument);
}

} // namespace
