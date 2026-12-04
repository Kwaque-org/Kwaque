#include "src/base/error.h"
#include "src/base/result.h"
#include "src/base/units.h"
#include "src/bytes/fragmented_buffer.h"
#include "src/bytes/fragmented_buffer_parser.h"
#include "src/bytes/fragmented_buffer_test_support.h"
#include "src/bytes/test_allocation_profile.h"
#include "src/codec/cooperative.h"
#include "src/codec/crc32c.h"
#include "src/codec/integer.h"
#include "src/codec/limits.h"
#include "src/codec/transaction.h"
#include "src/compression/compression.h"
#include "src/model/batch_builder.h"
#include "src/model/batch_codec.h"
#include "src/model/batch_context.h"
#include "src/model/batch_envelope.h"
#include "src/model/batch_identity.h"
#include "src/model/epoch.h"
#include "src/model/fingerprint.h"
#include "src/model/identity.h"
#include "src/model/position.h"
#include "src/model/record.h"
#include "src/model/record_codec.h"
#include "src/model/tests/record_fuzz_oracle.h"
#include "src/runtime/time.h"

#include <seastar/core/abort_source.hh>
#include <seastar/core/temporary_buffer.hh>
#include <seastar/util/alloc_failure_injector.hh>

#include <gtest/gtest.h>

#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <new>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

namespace {
namespace model = kwaque::model;
namespace codec = kwaque::codec;
namespace compression = kwaque::compression;
namespace oracle = kwaque::model::testing;
using kwaque::byte_count;
using kwaque::errc;
using kwaque::item_count;
using kwaque::bytes::fragmented_buffer;
using kwaque::bytes::fragmented_buffer_parser;
using kwaque::bytes::testing::charge;
using kwaque::literals::operator""_KiB;
using kwaque::literals::operator""_MiB;
using kwaque::runtime::wall_time;

// The test's own seeded stream: the same bytes on every platform.
class seeded_stream final {
public:
    explicit seeded_stream(std::uint64_t seed) noexcept
      : state_(seed) {}
    std::uint64_t next() noexcept {
        state_ += 0x9e3779b97f4a7c15ULL;
        auto z = state_;
        z = (z ^ (z >> 30U)) * 0xbf58476d1ce4e5b9ULL;
        z = (z ^ (z >> 27U)) * 0x94d049bb133111ebULL;
        return z ^ (z >> 31U);
    }

private:
    std::uint64_t state_;
};

codec::decode_budget memory() {
    return {byte_count{32_MiB}, byte_count{1_MiB}, charge};
}
template<typename Id>
Id id(std::uint8_t first) {
    std::array<std::uint8_t, 16> bytes{};
    for (std::size_t i = 0; i < bytes.size(); ++i)
        bytes[i] = static_cast<std::uint8_t>(first + i);
    return Id::make(bytes).value();
}
// The context oracle::identity_bytes() writes.
model::batch_decode_expectation expected() {
    return {id<model::topic_id>(33), id<model::range_id>(65)};
}
model::batch_id identity() {
    return model::batch_id::make(
             id<model::producer_id>(1),
             model::producer_epoch::make(2).value(),
             model::producer_stream_id::make(3).value(),
             model::batch_sequence{4})
      .value();
}
model::producer_stream_binding binding(
  std::uint64_t routing = 7,
  std::uint8_t segment = 97,
  std::uint64_t generation = 9) {
    return model::producer_stream_binding::make(
             id<model::topic_id>(33),
             id<model::range_id>(65),
             model::range_routing_epoch::make(routing).value(),
             id<model::segment_id>(segment),
             model::segment_generation::make(generation).value())
      .value();
}

// `count` dense records, each with a null key and a value of `payload` bytes
// (null when zero), their times one apart from the base.
std::string records(std::size_t count, std::size_t payload) {
    std::string all;
    for (std::uint64_t delta = 0; delta < count; ++delta) {
        std::string body(1, '\0');
        body += oracle::varuint(2U * delta);
        body += oracle::varuint(delta);
        body += oracle::varuint(1);
        body += oracle::varuint(payload == 0 ? 1U : 2U * payload);
        for (std::size_t i = 0; i < payload; ++i)
            body.push_back(static_cast<char>('a' + (delta + i) % 26));
        body += oracle::varuint(0);
        all += oracle::varuint(body.size()) + body;
    }
    return all;
}
// A submitted envelope written independently of the model's encoder.
std::string submitted(
  std::size_t count,
  std::size_t payload,
  bool compressed,
  bool extension = false) {
    const auto raw = records(count, payload);
    auto body = oracle::identity_bytes();
    body.resize(168, '\0');
    oracle::put(body, 136, 100, 8);
    oracle::put(body, 144, count, 4);
    oracle::put(body, 148, count, 4);
    oracle::put(body, 156, compressed ? 1U : 0U, 1);
    oracle::put(body, 158, 1, 2);
    const auto encoded = compressed ? oracle::lz4_records(raw) : raw;
    oracle::put(body, 160, encoded.size(), 4);
    oracle::put(body, 164, raw.size(), 4);
    const auto digest = oracle::fingerprint(body, raw);
    for (std::size_t i = 0; i < digest.size(); ++i)
        body[104 + i] = static_cast<char>(digest[i]);
    return oracle::frame(body + encoded, false, extension);
}
fragmented_buffer bytes(std::string_view raw, std::size_t width = 67) {
    std::vector<seastar::temporary_buffer<char>> pieces;
    for (std::size_t at = 0; at < raw.size(); at += width) {
        const auto part = raw.substr(at, width);
        pieces.emplace_back(part.data(), part.size());
    }
    return fragmented_buffer::copy_from_fragments(pieces).value();
}
std::string flat(const fragmented_buffer& value) {
    std::string result;
    for (const auto fragment : value)
        result.append(fragment.data(), fragment.size());
    return result;
}
std::uint32_t crc(std::string_view data, std::uint32_t seed = 0) {
    codec::crc32c checksum{seed};
    checksum.extend(std::span<const char>{data.data(), data.size()});
    return checksum.value();
}

codec::result<model::verified_submitted_envelope> verify(
  fragmented_buffer input,
  codec::cooperative_work& work,
  model::batch_decode_expectation expectation = expected()) {
    return model::verify_submitted_envelope(
             std::move(input), std::move(expectation), memory(), work)
      .get();
}
model::verified_submitted_envelope
verified(std::string_view wire, std::size_t width = 67) {
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    return verify(bytes(wire, width), work).value();
}
// Assigns, leaving `envelope` as it was when refused.
kwaque::result<model::assigned_envelope> assign(
  model::verified_submitted_envelope& envelope,
  model::range_logical_end base,
  const model::producer_stream_binding& expected = binding()) {
    return model::assign_in_place(std::move(envelope), base, expected);
}
codec::result<model::decoded_assigned_batch> decode_assigned(
  const fragmented_buffer& value,
  const codec::limits& policy = codec::limits::defaults()) {
    seastar::abort_source abort;
    codec::cooperative_work work{policy, abort};
    fragmented_buffer copy = value.copy();
    fragmented_buffer_parser input{std::move(copy)};
    const auto reserved
      = codec::reserve_decode_input(input, policy, memory(), {}).value();
    return model::decode_assigned_batch(
             input,
             expected(),
             reserved,
             work,
             {},
             codec::input_boundary::complete)
      .get();
}
// Decode, assign and encode again: the path assignment in place replaces.
fragmented_buffer decode_then_assign(
  std::string_view wire, model::range_logical_end base, bool compressed) {
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    fragmented_buffer_parser input{bytes(wire)};
    const auto reserved
      = codec::reserve_decode_input(input, work.policy(), memory(), {}).value();
    auto decoded = model::decode_submitted_batch(
                     input, expected(), reserved, work)
                     .get()
                     .value();
    auto placed = model::assigned_batch::assign(
                    std::move(decoded.value), base, binding())
                    .value();
    return model::encode_assigned_batch(
             std::move(placed),
             compressed ? compression::codec_id::lz4
                        : compression::codec_id::none,
             work,
             memory().operation_remaining,
             charge)
      .get()
      .value();
}

// The derived body CRC equals a full CRC over the assigned body at every
// record region length the derivation was frozen for, and at every length
// bit up to 8 MiB.
TEST(BatchEnvelopeTest, DerivedBodyCrcEqualsAFullCrcAtEveryLengthBit) {
    std::vector<std::size_t> lengths{
      7, 15, 16, 17, 4095, 4096, 65535, 65536, 1_MiB, 8_MiB};
    for (unsigned bit = 0; bit < 24; ++bit) {
        lengths.push_back(std::size_t{1} << bit);
        lengths.push_back((std::size_t{1} << bit) - 1U);
    }
    std::sort(lengths.begin(), lengths.end());
    lengths.erase(std::unique(lengths.begin(), lengths.end()), lengths.end());
    seeded_stream draws{20261101};
    std::string region;
    for (const auto length : lengths) {
        SCOPED_TRACE(length);
        std::string fixed(168, '\0');
        std::array<char, 16> span{};
        for (auto& byte : fixed)
            byte = static_cast<char>(draws.next());
        for (auto& byte : span)
            byte = static_cast<char>(draws.next());
        region.resize(length);
        for (auto& byte : region)
            byte = static_cast<char>(draws.next());
        const auto body = crc(region, crc(fixed));
        const auto full = crc(
          region, crc(std::string_view{span.data(), span.size()}, crc(fixed)));
        EXPECT_EQ(
          model::detail::assigned_body_crc32c(
            crc(fixed), span, body, region.size()),
          full);
    }
}

// The assigned envelope is decode-then-assign's: byte for byte under codec
// none; under LZ4 the same batch, with the client's record bytes kept.
TEST(BatchEnvelopeTest, AssignedInPlaceAsDecodeThenAssignWouldBe) {
    for (const bool compressed : {false, true}) {
        for (const std::size_t width : {1UL, 67UL, 64_KiB}) {
            SCOPED_TRACE(compressed);
            SCOPED_TRACE(width);
            const auto wire = submitted(5, 40, compressed);
            const model::range_logical_end base{1000};
            auto envelope = verified(wire, width);
            EXPECT_EQ(envelope.context().id(), identity());
            EXPECT_EQ(envelope.context().binding(), binding());
            EXPECT_EQ(envelope.record_bytes().value(), wire.size() - 200U);
            auto assigned = assign(envelope, base).value();
            const auto reference = decode_then_assign(wire, base, compressed);
            EXPECT_EQ(assigned.context().logical_span().begin(), base);
            EXPECT_EQ(
              assigned.context().logical_span().end(),
              model::range_logical_end{1005});
            const auto in_place = flat(assigned.bytes());
            if (!compressed) {
                EXPECT_EQ(in_place, flat(reference));
            } else {
                // The header and fixed body differ only where the record
                // region's encoded length and CRCs do; the records are the
                // client's.
                EXPECT_EQ(in_place.substr(216), wire.substr(200));
            }
            const auto mine = decode_assigned(assigned.bytes()).value();
            const auto theirs = decode_assigned(reference).value();
            EXPECT_EQ(mine.value.context(), theirs.value.context());
            EXPECT_EQ(mine.value.fingerprint(), theirs.value.fingerprint());
            EXPECT_EQ(mine.value.header_count(), theirs.value.header_count());
            EXPECT_EQ(
              mine.value.max_record_time(), theirs.value.max_record_time());
            EXPECT_TRUE(
              mine.value.records().content_equals(theirs.value.records()));
            EXPECT_EQ(mine.value.context(), assigned.context());
            EXPECT_EQ(mine.value.fingerprint(), assigned.fingerprint());
            EXPECT_EQ(mine.value.max_record_time(), assigned.max_record_time());
        }
    }
}

// The record region moves without a copy: after one 216-byte fragment, the
// assignment presents the very bytes the verified envelope held.
TEST(BatchEnvelopeTest, RecordRegionIsSharedNeverCopied) {
    for (const std::size_t width : {3UL, 67UL, 200UL, 201UL, 64_KiB}) {
        SCOPED_TRACE(width);
        const auto wire = submitted(3, 500, false);
        auto envelope = verified(wire, width);
        std::vector<const char*> region;
        std::uint64_t skip = 200;
        for (const auto fragment : envelope.bytes()) {
            if (skip >= fragment.size()) {
                skip -= fragment.size();
                continue;
            }
            region.push_back(fragment.data() + skip);
            skip = 0;
        }
        auto assigned = assign(envelope, model::range_logical_end{7}).value();
        const auto& output = assigned.bytes();
        ASSERT_EQ(output.fragment_count(), 1U + region.size());
        EXPECT_EQ(
          output.fragment_at(0).value().size(),
          model::assigned_envelope_prefix_bytes);
        EXPECT_EQ(
          output.fragment_retained_bytes(0).value().value(),
          model::assigned_envelope_prefix_bytes);
        for (std::size_t i = 0; i < region.size(); ++i)
            EXPECT_EQ(output.fragment_at(i + 1).value().data(), region[i]);
    }
}

// A binding other than the expected one and a span past the largest end are
// refused before anything is written, leaving the envelope as it was; a
// consumed envelope is refused too.
TEST(BatchEnvelopeTest, RefusalsLeaveTheEnvelopeAsItWas) {
    const auto wire = submitted(4, 10, false);
    auto envelope = verified(wire);
    for (const auto& other : {binding(8), binding(7, 98), binding(7, 97, 10)}) {
        const auto refused = assign(
          envelope, model::range_logical_end{0}, other);
        ASSERT_FALSE(refused.has_value());
        EXPECT_EQ(refused.error(), errc::wrong_context);
    }
    for (const std::uint64_t base :
         {std::numeric_limits<std::uint64_t>::max(),
          std::numeric_limits<std::uint64_t>::max() - 3U}) {
        const auto refused = assign(envelope, model::range_logical_end{base});
        ASSERT_FALSE(refused.has_value());
        EXPECT_EQ(refused.error(), errc::out_of_range);
    }
    EXPECT_EQ(flat(envelope.bytes()), wire);
    const model::range_logical_end last{
      std::numeric_limits<std::uint64_t>::max() - 4U};
    auto assigned = assign(envelope, last).value();
    EXPECT_EQ(
      assigned.context().logical_span().end().value(),
      std::numeric_limits<std::uint64_t>::max());
    EXPECT_TRUE(decode_assigned(assigned.bytes()).has_value());
    const auto consumed = assign(envelope, model::range_logical_end{0});
    ASSERT_FALSE(consumed.has_value());
    EXPECT_EQ(consumed.error(), errc::invalid_argument);
}

// An optional header extension is not carried: the assigned header is a
// fresh 32 bytes, and the assignment equals the one without the extension.
TEST(BatchEnvelopeTest, AssignedHeaderCarriesNoExtension) {
    const model::range_logical_end base{55};
    auto plain_envelope = verified(submitted(2, 20, false));
    auto extended_envelope = verified(submitted(2, 20, false, true));
    auto plain = assign(plain_envelope, base).value();
    auto extended = assign(extended_envelope, base).value();
    const auto output = flat(extended.bytes());
    EXPECT_EQ(oracle::little(output, 4, 2), 2U);
    EXPECT_EQ(oracle::little(output, 10, 2), 32U);
    EXPECT_EQ(output, flat(plain.bytes()));
}

// The verification refuses a submission whose assigned body, 16 bytes
// longer, would exceed the body cap, which a decode alone accepts.
TEST(BatchEnvelopeTest, VerificationRefusesAnAssignedBodyOverItsCap) {
    const auto wire = submitted(1, 820, false);
    const auto body = wire.size() - 32U;
    for (const std::uint64_t cap : {body, body + 15U, body + 16U}) {
        SCOPED_TRACE(cap);
        auto config = codec::limits::defaults().config();
        config.max_encoded_body_bytes = byte_count{cap};
        const auto policy = codec::limits::make(config).value();
        seastar::abort_source abort;
        codec::cooperative_work work{policy, abort};
        {
            fragmented_buffer_parser input{bytes(wire)};
            const auto reserved = codec::reserve_decode_input(
                                    input, policy, memory(), {})
                                    .value();
            EXPECT_TRUE(
              model::decode_submitted_batch(input, expected(), reserved, work)
                .get()
                .has_value());
        }
        auto result = verify(bytes(wire), work);
        if (cap == body + 16U) {
            ASSERT_TRUE(result.has_value());
            EXPECT_EQ(result->verified_under(), policy);
            continue;
        }
        ASSERT_FALSE(result.has_value());
        EXPECT_EQ(result.error().code(), errc::resource_exhausted);
        EXPECT_EQ(
          result.error().field(),
          static_cast<std::uint16_t>(model::batch_field::encoded_record_bytes));
        EXPECT_EQ(result.error().byte_offset(), 32U + 160U);
    }
}

// Whether `value` passes the codec's own check of a buffer under `policy`:
// its backing, its fragments and its largest allocation, as every later step
// that takes the assigned bytes checks them.
bool passes_buffer_check(
  const fragmented_buffer& value, const codec::limits& policy) {
    const auto cost = value.allocation_cost(charge).value();
    const auto config = policy.config();
    return policy
             .validate_buffer(
               value.size(),
               cost.backing,
               cost.fragments,
               byte_count{
                 config.max_encoded_body_bytes.value()
                 + config.max_header_bytes.value()})
             .has_value()
           && policy.validate_allocation(cost.largest_allocation).has_value();
}

// The retained cap is checked on the assigned form's backing, as the codec
// measures it: the submission is one exact fragment, which the assignment
// keeps whole after a fragment of its own. One byte short of that backing,
// the verification refuses the submission at its record region; at it, the
// submission verifies, and its assigned form passes the codec's check under
// the same cap.
TEST(BatchEnvelopeTest, VerificationRefusesAnAssignedFormOverTheRetainedCap) {
    const auto wire = submitted(1, 820, false);
    auto loose = verified(wire, wire.size());
    const auto assigned_loose = assign(loose, model::range_logical_end{5});
    ASSERT_TRUE(assigned_loose.has_value());
    const auto backing
      = assigned_loose->bytes().allocation_cost(charge).value().backing;
    for (const std::uint64_t cap : {backing.value() - 1, backing.value()}) {
        SCOPED_TRACE(cap);
        auto config = codec::limits::defaults().config();
        config.max_retained_bytes = byte_count{cap};
        const auto policy = codec::limits::make(config).value();
        seastar::abort_source abort;
        codec::cooperative_work work{policy, abort};
        auto result = verify(bytes(wire, wire.size()), work);
        if (cap < backing.value()) {
            ASSERT_FALSE(result.has_value());
            EXPECT_EQ(result.error().code(), errc::resource_exhausted);
            EXPECT_EQ(
              result.error().field(),
              static_cast<std::uint16_t>(model::batch_field::records));
            EXPECT_EQ(result.error().byte_offset(), 32U + 168U);
            continue;
        }
        ASSERT_TRUE(result.has_value());
        const auto assigned = assign(*result, model::range_logical_end{5});
        ASSERT_TRUE(assigned.has_value());
        EXPECT_TRUE(passes_buffer_check(assigned->bytes(), policy));
    }
}

// A record region of exactly the fragment cap, its first fragment shared
// with the header and fixed body, is refused at the region: its assigned
// form, one fragment more, would pass the cap. One fragment fewer verifies
// and assigns to exactly the cap, which the codec's check takes.
TEST(BatchEnvelopeTest, VerificationRefusesAnAssignedFormOverTheFragmentCap) {
    constexpr std::size_t width = 256;
    const auto policy = codec::limits::defaults();
    const auto cap = policy.config().max_buffer_fragments.value();
    for (const auto fragments : {cap, cap - 1}) {
        SCOPED_TRACE(fragments);
        // The shortest record whose submission takes `fragments` fragments
        // of the width; the header and fixed body fill less than the first.
        std::size_t payload = (fragments - 1) * width - 220;
        std::string wire = submitted(1, payload, false);
        while ((wire.size() + width - 1) / width < fragments)
            wire = submitted(1, ++payload, false);
        ASSERT_EQ((wire.size() + width - 1) / width, fragments);
        seastar::abort_source abort;
        codec::cooperative_work work{policy, abort};
        auto result = verify(bytes(wire, width), work);
        if (fragments == cap) {
            ASSERT_FALSE(result.has_value());
            EXPECT_EQ(result.error().code(), errc::resource_exhausted);
            EXPECT_EQ(
              result.error().field(),
              static_cast<std::uint16_t>(model::batch_field::records));
            EXPECT_EQ(result.error().byte_offset(), 32U + 168U);
            continue;
        }
        ASSERT_TRUE(result.has_value());
        const auto assigned = assign(*result, model::range_logical_end{5});
        ASSERT_TRUE(assigned.has_value());
        EXPECT_EQ(assigned->bytes().fragment_count(), cap);
        EXPECT_TRUE(passes_buffer_check(assigned->bytes(), policy));
    }
}

// Verification refuses what decoding refuses, with the same error.
TEST(BatchEnvelopeTest, VerificationRefusesWhatDecodingRefuses) {
    const auto good = submitted(3, 30, false);
    std::vector<std::string> damaged;
    // A record byte, a fixed-body byte and a header byte flipped.
    for (const std::size_t at :
         {good.size() - 5U, std::size_t{32U + 140U}, std::size_t{13U}}) {
        auto wire = good;
        wire[at] = static_cast<char>(wire[at] ^ 0x10);
        damaged.push_back(wire);
    }
    // A wrong digest under repaired CRCs.
    auto digest = good;
    digest[32 + 104] = static_cast<char>(digest[32 + 104] ^ 1);
    oracle::repair_crc(digest);
    damaged.push_back(digest);
    for (const auto& wire : damaged) {
        seastar::abort_source abort;
        codec::cooperative_work work{codec::limits::defaults(), abort};
        fragmented_buffer_parser input{bytes(wire)};
        const auto reserved = codec::reserve_decode_input(
                                input, work.policy(), memory(), {})
                                .value();
        const auto decoded = model::decode_submitted_batch(
                               input,
                               expected(),
                               reserved,
                               work,
                               {},
                               codec::input_boundary::complete)
                               .get();
        const auto result = verify(bytes(wire), work);
        ASSERT_FALSE(decoded.has_value());
        ASSERT_FALSE(result.has_value());
        EXPECT_EQ(result.error(), decoded.error());
    }
}

// The assigned bytes are an ordinary assigned envelope under any policy:
// one narrower than the verification's that the batch satisfies decodes
// them, and one it does not satisfy refuses them as it refuses the bytes
// decode-then-assign writes, with the same error. The verification's own
// limits travel with them.
TEST(BatchEnvelopeTest, AssignedBytesDecodeUnderANarrowerPolicy) {
    for (const bool compressed : {false, true}) {
        SCOPED_TRACE(compressed);
        const auto wire = submitted(3, 200, compressed);
        const model::range_logical_end base{40};
        auto envelope = verified(wire);
        auto assigned = assign(envelope, base).value();
        EXPECT_EQ(assigned.verified_under(), codec::limits::defaults());
        const auto reference = decode_then_assign(wire, base, compressed);
        auto fits = codec::limits::defaults().config();
        fits.max_record_headers = item_count{1};
        fits.max_record_bytes = byte_count{256};
        auto under = codec::limits::defaults().config();
        under.max_record_bytes = byte_count{100};
        const auto narrow = codec::limits::make(fits).value();
        const auto narrower = codec::limits::make(under).value();
        EXPECT_TRUE(decode_assigned(assigned.bytes(), narrow).has_value());
        const auto mine = decode_assigned(assigned.bytes(), narrower);
        const auto theirs = decode_assigned(reference, narrower);
        ASSERT_FALSE(mine.has_value());
        ASSERT_FALSE(theirs.has_value());
        EXPECT_EQ(mine.error().code(), theirs.error().code());
        EXPECT_EQ(mine.error().field(), theirs.error().field());
    }
}

// A bit flipped in the record region after the verification is not blessed:
// the derived CRC follows the verified bytes, so the stored envelope fails
// its next full decode, while an unflipped one decodes.
TEST(BatchEnvelopeTest, AFlipAfterVerificationFailsTheNextDecode) {
    for (const bool compressed : {false, true}) {
        for (const bool flip : {false, true}) {
            SCOPED_TRACE(compressed);
            SCOPED_TRACE(flip);
            const auto wire = submitted(4, 64, compressed);
            seastar::temporary_buffer<char> storage{wire.data(), wire.size()};
            // The test keeps a writable alias, as memory a fault corrupts.
            auto alias = storage.share();
            auto input
              = kwaque::bytes::fragmented_buffer_test_access::adopt_fragment(
                  std::move(storage), byte_count{wire.size()})
                  .value();
            seastar::abort_source abort;
            codec::cooperative_work work{codec::limits::defaults(), abort};
            auto adopted = verify(std::move(input), work).value();
            if (flip) alias.get_write()[wire.size() - 9] ^= 0x04;
            auto assigned
              = assign(adopted, model::range_logical_end{100}).value();
            const auto decoded = decode_assigned(assigned.bytes());
            if (!flip) {
                EXPECT_TRUE(decoded.has_value());
                continue;
            }
            ASSERT_FALSE(decoded.has_value());
            EXPECT_EQ(decoded.error().code(), errc::corrupt_data);
            EXPECT_EQ(
              decoded.error().field(),
              static_cast<std::uint16_t>(codec::envelope_field::body_crc32c));
        }
    }
}

// An allocation failure in the assignment throws and leaves the envelope as
// it was; the next attempt assigns it.
TEST(BatchEnvelopeTest, AllocationFailureLeavesTheEnvelopeAsItWas) {
#if !defined(SEASTAR_ENABLE_ALLOC_FAILURE_INJECTION)
    GTEST_SKIP() << "ordinary allocation injection is disabled";
#else
    const auto wire = submitted(3, 100, false);
    auto envelope = verified(wire, 50);
    auto& injector = seastar::memory::local_failure_injector();
    bool failed = false;
    for (std::uint64_t ordinal = 0; ordinal < 16; ++ordinal) {
        injector.fail_after(ordinal);
        try {
            auto assigned = assign(envelope, model::range_logical_end{3});
            injector.cancel();
            ASSERT_TRUE(assigned.has_value());
            EXPECT_TRUE(failed);
            EXPECT_TRUE(decode_assigned(assigned->bytes()).has_value());
            return;
        } catch (const std::bad_alloc&) {
            injector.cancel();
            failed = true;
            EXPECT_EQ(flat(envelope.bytes()), wire);
        }
    }
    FAIL() << "the assignment never completed";
#endif
}

// One random batch: keys null, empty and varied, headers with empty names
// and null or empty values, record times around a random base.
struct history final {
    std::vector<model::record> records;
    std::vector<wall_time> times;
};
fragmented_buffer random_bytes(seeded_stream& draws, std::size_t size) {
    std::string value(size, '\0');
    for (auto& byte : value)
        byte = static_cast<char>(draws.next());
    return bytes(value, 1U + draws.next() % 97U);
}
std::optional<fragmented_buffer>
nullable(seeded_stream& draws, std::size_t largest) {
    switch (draws.next() % 3U) {
    case 0:
        return std::nullopt;
    case 1:
        return fragmented_buffer{};
    default:
        return random_bytes(draws, 1U + draws.next() % largest);
    }
}
history random_history(seeded_stream& draws) {
    history made;
    const auto count = 1U + draws.next() % 40U;
    const auto base = static_cast<std::int64_t>(
      draws.next() % 1'000'000'000'000U);
    for (std::size_t i = 0; i < count; ++i) {
        std::vector<model::record_header> headers;
        for (std::size_t h = draws.next() % 4U; h != 0; --h) {
            auto name = draws.next() % 4U == 0
                          ? fragmented_buffer{}
                          : random_bytes(draws, 1U + draws.next() % 16U);
            headers.push_back(
              model::make_record_header(std::move(name), nullable(draws, 32))
                .value());
        }
        made.records.push_back(
          model::make_record(
            {}, nullable(draws, 64), nullable(draws, 300), std::move(headers))
            .value());
        made.times.emplace_back(
          base + static_cast<std::int64_t>(draws.next() % 2001U) - 1000);
    }
    return made;
}
model::submitted_batch
build(const history& made, codec::cooperative_work& work) {
    auto builder = model::batch_builder::make(
                     identity(), binding(), work.policy(), charge)
                     .value();
    for (std::size_t i = 0; i < made.records.size(); ++i)
        builder
          .add(
            made.records[i], made.times[i], work, memory().operation_remaining)
          .get()
          .value();
    return builder.finalize(work, memory().operation_remaining).get().value();
}

// The incremental digest equals the one-shot digest on every history and
// window size, and so does a verified envelope's under either codec.
TEST(BatchEnvelopeTest, IncrementalDigestEqualsTheOneShotDigest) {
    seeded_stream draws{1101};
    const std::array windows{
      1UL,
      2UL,
      3UL,
      5UL,
      7UL,
      16UL,
      64UL,
      127UL,
      128UL,
      1000UL,
      4096UL,
      65536UL};
    for (int round = 0; round < 64; ++round) {
        SCOPED_TRACE(round);
        const auto made = random_history(draws);
        seastar::abort_source abort;
        codec::cooperative_work work{codec::limits::defaults(), abort};
        auto batch = build(made, work);
        const auto context = batch.context();
        const auto raw = flat(batch.records());
        const auto expected_digest = batch.fingerprint();
        // The narrowest fragments a buffer may hold these bytes in, odd
        // widths and one fragment.
        const auto narrowest = std::max<std::size_t>(
          1U,
          (raw.size() + kwaque::bytes::max_buffer_fragments - 1U)
            / kwaque::bytes::max_buffer_fragments);
        for (const auto width :
             {narrowest, narrowest + 12U, std::size_t{4093U}, raw.size()}) {
            const auto refragmented = bytes(raw, width);
            EXPECT_EQ(
              model::compute_submitted_fingerprint(context, refragmented, work)
                .get()
                .value(),
              expected_digest);
        }
        for (const auto window : windows) {
            model::submitted_fingerprint_hasher hasher{context};
            for (std::size_t at = 0; at < raw.size(); at += window)
                hasher.update(
                  std::span<const char>{raw}.subspan(
                    at, std::min(window, raw.size() - at)));
            EXPECT_EQ(std::move(hasher).final(), expected_digest);
        }
        model::submitted_fingerprint_hasher whole{context};
        whole.update(raw);
        EXPECT_EQ(std::move(whole).final(), expected_digest);
        for (const bool compressed : {false, true}) {
            auto encoded = model::encode_submitted_batch(
                             build(made, work),
                             compressed ? compression::codec_id::lz4
                                        : compression::codec_id::none,
                             work,
                             memory().operation_remaining,
                             charge)
                             .get()
                             .value();
            const auto wire = flat(encoded);
            EXPECT_EQ(
              codec::semantic_batch_digest{
                oracle::fingerprint(wire.substr(32, 168), raw)},
              expected_digest);
            auto envelope = verify(std::move(encoded), work).value();
            EXPECT_EQ(envelope.fingerprint(), expected_digest);
            EXPECT_EQ(envelope.context(), context);
            EXPECT_EQ(envelope.max_record_time(), batch.max_record_time());
            EXPECT_EQ(envelope.header_count(), batch.header_count());
        }
    }
}

} // namespace
