#include "src/base/units.h"
#include "src/bytes/allocation_profile.h"
#include "src/bytes/fragmented_buffer_builder.h"
#include "src/storage/tests/wal_test_support.h"
#include "src/storage/wal_group.h"

#include <seastar/core/preempt.hh>
#include <seastar/util/alloc_failure_injector.hh>
#include <seastar/util/defer.hh>

#include <gtest/gtest.h>

#include <chrono>
#include <concepts>
#include <exception>
#include <optional>
#include <string_view>
#include <type_traits>
#include <vector>

namespace kwaque::storage {
namespace {
using namespace testing;

using bytes::fragmented_buffer;
using bytes::fragmented_buffer_parser;

static_assert(!std::default_initializable<wal_prepare>);
static_assert(!std::is_aggregate_v<wal_prepare>);
static_assert(!std::is_copy_constructible_v<wal_prepare>);
static_assert(std::is_nothrow_move_constructible_v<wal_prepare>);
static_assert(std::is_nothrow_destructible_v<wal_prepare>);
static_assert(!std::convertible_to<wal_write_context, segment_write_context>);

TEST(WalFormatTest, FragmentedValidatedChildAndWidePaddingKeepExactCrcBytes) {
    for (const bool compressed : {false, true}) {
        for (const std::size_t header_bytes : {32U, 40U, 4096U}) {
            const auto wire = assigned_wire(compressed, header_bytes);
            for (const std::size_t width : {7U, 257U}) {
                for (const auto alignment : {512U, 8192U, 65536U}) {
                    seastar::abort_source abort;
                    codec::cooperative_work work{
                      codec::limits::defaults(), abort};
                    auto bytes = buffer(wire, width);
                    const auto memory = reserve(bytes, work);
                    auto child
                      = validate_encoded_assigned_batch(
                          std::move(bytes), batch_expected(), memory, work)
                          .get()
                          .value();
                    const auto expected = wal_expected(alignment, 512);
                    const auto encoded = encode_wal_prepare(
                                           std::move(child),
                                           expected,
                                           wal_stamps(expected),
                                           work,
                                           budget().operation_remaining,
                                           charge)
                                           .get();
                    ASSERT_TRUE(encoded);
                    EXPECT_EQ(flat(*encoded), wal_wire(wire, expected));
                }
            }
        }
    }
}
TEST(WalFormatTest, IndependentGoldenAndCompletePayload) {
    const auto literal = wal_wire();
    ASSERT_EQ(literal.size(), 512U);
    EXPECT_EQ(
      literal.substr(0, 32),
      hex("4b5142460500010001002000e00100000000000000000000a66b6d2b1f5cb6e0"));
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    auto child = checked_child(work);
    const auto info = child.info();
    auto encoded = encode_wal_prepare(
                     std::move(child),
                     wal_expected(),
                     wal_stamps(),
                     work,
                     budget().operation_remaining,
                     charge)
                     .get();
    ASSERT_TRUE(encoded.has_value());
    EXPECT_EQ(flat(*encoded), literal);
    fragmented_buffer_parser input{std::move(*encoded)};
    auto decoded = decode_wal_prepare(
                     input, wal_expected(), reserve(input, work), work)
                     .get();
    ASSERT_TRUE(decoded.has_value());
    EXPECT_TRUE(input.at_end());
    EXPECT_EQ(
      decoded->value.wal().incarnation(), id<model::wal_incarnation_id>(0x70));
    EXPECT_EQ(decoded->value.wal().position().value(), 512U);
    EXPECT_EQ(decoded->value.wal().alignment().bytes().value(), 512U);
    EXPECT_EQ(decoded->value.target(), wal_expected().target);
    EXPECT_EQ(decoded->value.routing_epoch().value(), 1U);
    EXPECT_EQ(decoded->value.profile(), replay_profile::v1);
    EXPECT_EQ(decoded->value.target_profile(), storage_profile::v1);
    EXPECT_EQ(decoded->value.wal_extent().begin().value(), 512U);
    EXPECT_EQ(decoded->value.wal_extent().end().value(), 1024U);
    EXPECT_EQ(decoded->value.stamps(), wal_stamps());
    // Read back by its checksums: the child's facts, its digest carried.
    auto read_back = info;
    read_back.verification = model::batch_fingerprint_verification::carried;
    EXPECT_EQ(decoded->value.batch().info(), read_back);
    EXPECT_EQ(flat(decoded->value.batch().bytes()), assigned_wire());
}

TEST(WalFormatTest, CombinedPrefixPreservesChildWithAndWithoutPadding) {
    // 32 + 168 + (121 + 184 + 7) ends exactly on a boundary.
    for (const std::size_t header_bytes : {32U, 121U}) {
        seastar::abort_source abort;
        codec::cooperative_work preparation{codec::limits::defaults(), abort};
        const auto wire = assigned_wire(false, header_bytes);
        auto raw = buffer(wire, 7);
        auto child = validate_encoded_assigned_batch(
                       std::move(raw), batch_expected(), budget(), preparation)
                       .get()
                       .value();
        auto alias = child.share(budget(), preparation).get().value();
        const auto* backing = alias.bytes().fragment_at(0)->data();
        codec::limits_config policy;
        policy.max_work_bytes = byte_count{512};
        policy.max_work_items = item_count{64};
        codec::cooperative_work work{
          codec::limits::make(policy).value(), abort};
        const auto expected = wal_expected();
        const auto layout = preflight_wal_prepare(
                              child,
                              expected,
                              envelope_placement::ends_span,
                              work.policy(),
                              {byte_count{512}, byte_count{512}})
                              .value();
        EXPECT_EQ(layout.padding_bytes().value() == 0, header_bytes == 121);
        auto too_small = policy;
        too_small.max_work_items = item_count{63};
        const auto rejected = kwaque::storage::detail::wal_prepare_memory(
          child,
          layout.padding_bytes(),
          codec::limits::make(too_small).value(),
          charge);
        ASSERT_FALSE(rejected);
        EXPECT_EQ(rejected.error().code(), errc::resource_exhausted);
        const auto cost
          = detail::wal_prepare_memory(
              child, layout.padding_bytes(), work.policy(), charge)
              .value();
        auto encoded = encode_wal_prepare(
                         std::move(child),
                         expected,
                         wal_stamps(expected),
                         work,
                         cost.codec_bytes,
                         charge)
                         .get();
        ASSERT_TRUE(encoded);
        EXPECT_EQ(flat(*encoded), wal_wire(wire, expected));
        EXPECT_EQ(encoded->fragment_at(0)->size(), 200U);
        EXPECT_EQ(encoded->fragment_at(1)->data(), backing);
        EXPECT_TRUE(alias.bytes().content_equals(wire));
    }
}

TEST(WalFormatTest, EveryTruncationAndFragmentCutNeedsTheWholeEnvelope) {
    const auto literal = wal_wire();
    for (std::size_t size = 0; size < literal.size(); ++size) {
        seastar::abort_source abort;
        codec::cooperative_work work{codec::limits::defaults(), abort};
        fragmented_buffer_parser input{
          buffer(std::string_view{literal}.substr(0, size))};
        input.push_checkpoint().value();
        const auto memory = reserve(input, work);
        auto result
          = decode_wal_prepare(input, wal_expected(), memory, work).get();
        ASSERT_FALSE(result.has_value());
        EXPECT_EQ(result.error().code(), errc::truncated_data);
        result = decode_wal_prepare(
                   input,
                   wal_expected(),
                   memory,
                   work,
                   {},
                   codec::input_boundary::complete)
                   .get();
        ASSERT_FALSE(result.has_value());
        EXPECT_EQ(result.error().code(), errc::malformed_data);
        EXPECT_EQ(input.bytes_consumed(), byte_count{});
        EXPECT_EQ(input.checkpoint_depth(), 1U);
        seastar::thread::maybe_yield();
    }
    for (std::size_t cut = 1; cut < literal.size(); ++cut) {
        std::array pieces{
          seastar::temporary_buffer<char>{literal.data(), cut},
          seastar::temporary_buffer<char>{
            literal.data() + cut, literal.size() - cut}};
        fragmented_buffer_parser input{
          fragmented_buffer::copy_from_fragments(pieces).value()};
        seastar::abort_source abort;
        codec::cooperative_work work{codec::limits::defaults(), abort};
        const auto result = decode_wal_prepare(
                              input, wal_expected(), reserve(input, work), work)
                              .get();
        ASSERT_TRUE(result.has_value());
        EXPECT_TRUE(input.at_end());
        EXPECT_EQ(flat(result->value.batch().bytes()), assigned_wire());
        seastar::thread::maybe_yield();
    }
}

TEST(WalFormatTest, IndependentAlignmentsAndFutureHeadersPreserveExactChild) {
    for (const std::uint64_t a : {512U, 4096U, 65536U}) {
        const auto context = wal_expected(a, a == 512 ? 4096 : 512);
        for (const bool compressed : {false, true}) {
            for (const std::size_t h : {32U, 40U, 4096U}) {
                const auto child_wire = assigned_wire(compressed, 40, true);
                const auto literal = wal_wire(child_wire, context, h);
                const codec::field_context diagnostic{
                  .origin = UINT64_MAX - literal.size() - 2U};
                seastar::abort_source abort;
                codec::cooperative_work work{codec::limits::defaults(), abort};
                auto decoded = [&] {
                    fragmented_buffer_parser input{
                      buffer("p" + literal + "s", 67)};
                    input.skip(byte_count{1}).value();
                    input.push_checkpoint().value();
                    const auto memory = reserve(input, work, diagnostic);
                    auto result = decode_wal_prepare(
                                    input, context, memory, work, diagnostic)
                                    .get()
                                    .value();
                    const auto cost = result.value.batch()
                                        .bytes()
                                        .allocation_cost(charge)
                                        .value();
                    EXPECT_EQ(
                      memory.operation_remaining.value()
                        - result.remaining.operation_remaining.value(),
                      cost.descriptors.value());
                    EXPECT_EQ(
                      memory.metadata_remaining.value()
                        - result.remaining.metadata_remaining.value(),
                      cost.descriptors.value());
                    EXPECT_EQ(
                      input.bytes_consumed().value(), 1U + literal.size());
                    EXPECT_EQ(input.checkpoint_depth(), 1U);
                    return result;
                }();
                EXPECT_EQ(flat(decoded.value.batch().bytes()), child_wire);
                EXPECT_EQ(
                  decoded.value.wal().alignment(), context.wal.alignment());
                EXPECT_EQ(
                  decoded.value.target().alignment(),
                  context.target.alignment());
                EXPECT_EQ(
                  decoded.value.wal_extent().end().value(),
                  context.wal.position().value() + literal.size());
                EXPECT_EQ(
                  decoded.value.batch().info().verification,
                  model::batch_fingerprint_verification::carried);
                auto child = std::move(decoded.value).release_batch();
                const auto encoded = encode_wal_prepare(
                                       std::move(child),
                                       context,
                                       wal_stamps(context),
                                       work,
                                       budget().operation_remaining,
                                       charge)
                                       .get();
                ASSERT_TRUE(encoded.has_value());
                EXPECT_EQ(flat(*encoded), wal_wire(child_wire, context));
            }
        }
    }
}

TEST(WalFormatTest, ContextAndPaddingErrorsAreCheckedAfterIntegrity) {
    struct mutation {
        std::size_t offset, width;
        std::uint64_t value;
        errc error;
    };
    constexpr mutation cases[]{
      {0, 1, 0x71, errc::wrong_context},
      {15, 1, 0x71, errc::wrong_context},
      {16, 8, 1024, errc::wrong_context},
      {24, 1, 0x51, errc::wrong_context},
      {40, 1, 0x11, errc::wrong_context},
      {56, 1, 0x21, errc::wrong_context},
      {72, 1, 0x31, errc::wrong_context},
      {88, 8, 2, errc::wrong_context},
      {88, 8, 0, errc::malformed_data},
      {96, 8, 2, errc::wrong_context},
      {96, 8, 0, errc::malformed_data},
      {104, 8, 1, errc::wrong_context},
      {112, 8, 1024, errc::wrong_context},
      {120, 4, 513, errc::malformed_data},
      {120, 4, 1024, errc::wrong_context},
      {124, 2, 0, errc::malformed_data},
      {124, 2, 2, errc::unsupported_format},
      // Only bit 0 of the write flags is defined; clearing it leaves a pad
      // that a PREPARE inside its write may not carry.
      {126, 2, 2, errc::malformed_data},
      {126, 2, 0x8001, errc::malformed_data},
      {126, 2, 0, errc::malformed_data},
      // An append time below 1 ns.
      {128, 8, 0, errc::malformed_data},
      {128, 8, std::uint64_t{1} << 63U, errc::malformed_data},
      // Stamps outside [data start, own position] or off the alignment.
      {144, 8, 0, errc::malformed_data},
      {144, 8, 513, errc::malformed_data},
      {144, 8, 1024, errc::malformed_data},
      {152, 8, 0, errc::malformed_data},
      {152, 8, 513, errc::malformed_data},
      {152, 8, 1024, errc::malformed_data},
      {160, 4, 0, errc::malformed_data},
      {160, 4, 222, errc::malformed_data},
      {160, 4, 0xffffffffU, errc::resource_exhausted},
      {164, 4, 120, errc::malformed_data},
      {168, 1, 0, errc::malformed_data},
      {391, 1, 1, errc::malformed_data},
      {479, 1, 1, errc::malformed_data}};
    for (const auto& change : cases) {
        SCOPED_TRACE(change.offset);
        auto wire = wal_wire();
        put(wire, 32 + change.offset, change.value, change.width);
        for (const bool repaired : {false, true}) {
            if (repaired) repair(wire);
            seastar::abort_source abort;
            codec::cooperative_work work{codec::limits::defaults(), abort};
            fragmented_buffer_parser input{buffer("p" + wire, 7)};
            input.skip(byte_count{1}).value();
            input.push_checkpoint().value();
            const auto result
              = decode_wal_prepare(
                  input, wal_expected(), reserve(input, work), work)
                  .get();
            ASSERT_FALSE(result.has_value());
            EXPECT_EQ(
              result.error().code(),
              repaired ? change.error : errc::corrupt_data);
            EXPECT_EQ(input.bytes_consumed(), byte_count{1});
            EXPECT_EQ(input.checkpoint_depth(), 1U);
        }
    }
    // The stored maximum record time is the PREPARE's own, which its checksum
    // covers: changed, the PREPARE is corrupt; changed with its checksum
    // repaired, which only its writer could do, it is the time a read back
    // gives, the records not being walked.
    for (const bool repaired : {false, true}) {
        auto wire = wal_wire();
        put(wire, 32 + 136, 5, 8);
        if (repaired) repair(wire);
        seastar::abort_source abort;
        codec::cooperative_work work{codec::limits::defaults(), abort};
        fragmented_buffer_parser input{buffer(wire, 7)};
        const auto result = decode_wal_prepare(
                              input, wal_expected(), reserve(input, work), work)
                              .get();
        if (!repaired) {
            ASSERT_FALSE(result.has_value());
            EXPECT_EQ(result.error().code(), errc::corrupt_data);
            continue;
        }
        ASSERT_TRUE(result.has_value());
        EXPECT_EQ(
          result->value.batch().info().max_record_time.unix_nanoseconds(), 5);
    }
    for (const std::size_t offset : {0U, 24U, 40U, 56U, 72U}) {
        auto wire = wal_wire();
        wire.replace(32 + offset, 16, 16, '\0');
        repair(wire);
        seastar::abort_source abort;
        codec::cooperative_work work{codec::limits::defaults(), abort};
        fragmented_buffer_parser input{buffer(wire)};
        const auto result = decode_wal_prepare(
                              input, wal_expected(), reserve(input, work), work)
                              .get();
        ASSERT_FALSE(result.has_value());
        EXPECT_EQ(result.error().code(), errc::malformed_data);
    }
}

// One byte of a PREPARE's child changed: the PREPARE's body checksum says so.
// The same byte changed under a PREPARE whose own checksums were written over
// it, which only its writer could do: the child's own checksum knows, since the
// reader sums the PREPARE's body from the sum the child states.
TEST(WalFormatTest, AChildChangedUnderRewrittenSumsIsCorrupt) {
    constexpr std::size_t child = 32 + 168;
    const auto wire = wal_wire();
    const auto inner = static_cast<std::size_t>(get(wire, child + 10, 2));
    auto flipped = wire;
    flipped[child + inner + 100] ^= 1;
    for (const bool repaired : {false, true}) {
        if (repaired) repair(flipped);
        seastar::abort_source abort;
        codec::cooperative_work work{codec::limits::defaults(), abort};
        fragmented_buffer_parser input{buffer(flipped, 7)};
        const auto result = decode_wal_prepare(
                              input, wal_expected(), reserve(input, work), work)
                              .get();
        ASSERT_FALSE(result.has_value()) << repaired;
        EXPECT_EQ(result.error().code(), errc::corrupt_data) << repaired;
    }
}

TEST(WalFormatTest, DistinctMultibyteReplayFieldsHaveIndependentOffsets) {
    constexpr std::uint64_t wal_position = 0x2233445566778000;
    constexpr std::uint64_t target_position = 0x0102030405060800;
    constexpr std::uint64_t physical = 0x3344556677889900;
    constexpr std::uint64_t generation = 0x1122334455667788;
    constexpr std::uint64_t routing = 0x445566778899aabb;
    auto context = wal_expected(4096, 512);
    context.wal = wal_write_context::make(
                    id<model::wal_incarnation_id>(0x91),
                    alignment(4096),
                    runtime::file_position{wal_position})
                    .value();
    context.target
      = block_expected(0x82, generation, target_position, physical).location;
    context.routing_epoch = model::range_routing_epoch::make(routing).value();
    auto child_wire = assigned_wire(false, 4096, true);
    put(child_wire, 4096 + 72, routing, 8);
    child_wire.replace(4096 + 104, 16, hex("c6f365b544be1cbbd36da0a55a1d9cfb"));
    repair(child_wire);
    const wal_prepare_stamps distinct{
      true,
      runtime::wall_time{0x0a0b0c0d0e0f1011},
      runtime::file_position{target_position - 0x1000U},
      runtime::file_position{wal_position - 0x10000U}};
    const auto literal = wal_wire(child_wire, context, 40, distinct);
    EXPECT_EQ(get(literal, 40 + 126, 2), 1U);
    EXPECT_EQ(get(literal, 40 + 128, 8), 0x0a0b0c0d0e0f1011U);
    // The sparse child's record deltas are -1 and -2 over a zero base.
    EXPECT_EQ(get(literal, 40 + 136, 8), std::uint64_t{0} - 1U);
    EXPECT_EQ(get(literal, 40 + 144, 8), target_position - 0x1000U);
    EXPECT_EQ(get(literal, 40 + 152, 8), wal_position - 0x10000U);
    EXPECT_EQ(get(literal, 40 + 160, 4), child_wire.size());
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    fragmented_buffer_parser input{buffer(literal, 67)};
    auto decoded
      = decode_wal_prepare(input, context, reserve(input, work), work).get();
    ASSERT_TRUE(decoded.has_value());
    EXPECT_TRUE(input.at_end());
    EXPECT_EQ(
      decoded->value.wal().incarnation(), id<model::wal_incarnation_id>(0x91));
    EXPECT_EQ(decoded->value.wal().position().value(), wal_position);
    EXPECT_EQ(
      decoded->value.wal_extent().end().value(), wal_position + literal.size());
    EXPECT_EQ(decoded->value.target().segment().cluster(), sc().cluster());
    EXPECT_EQ(decoded->value.target().segment().topic(), sc().topic());
    EXPECT_EQ(decoded->value.target().segment().range(), sc().range());
    EXPECT_EQ(
      decoded->value.target().segment().segment(), id<model::segment_id>(0x82));
    EXPECT_EQ(
      decoded->value.target().segment().generation().value(), generation);
    EXPECT_EQ(decoded->value.target().physical_begin().value(), physical);
    EXPECT_EQ(decoded->value.target().position().value(), target_position);
    EXPECT_EQ(decoded->value.routing_epoch().value(), routing);
    EXPECT_EQ(decoded->value.wal().alignment().bytes().value(), 4096U);
    EXPECT_EQ(decoded->value.target().alignment().bytes().value(), 512U);
    EXPECT_EQ(decoded->value.stamps(), distinct);
    EXPECT_EQ(
      decoded->value.batch().info().max_record_time.unix_nanoseconds(), -1);
    EXPECT_EQ(flat(decoded->value.batch().bytes()), child_wire);
    auto child = std::move(decoded->value).release_batch();
    const auto encoded = encode_wal_prepare(
                           std::move(child),
                           context,
                           distinct,
                           work,
                           budget().operation_remaining,
                           charge)
                           .get();
    ASSERT_TRUE(encoded.has_value());
    EXPECT_EQ(flat(*encoded), wal_wire(child_wire, context, 32, distinct));
}

TEST(
  WalFormatTest, NestedContextAgreementDoesNotReplaceIndependentExpectations) {
    auto child = assigned_wire();
    child[32 + 40] = '\x11';
    repair(child);
    auto wire = wal_wire(child);
    wire[32 + 40] = '\x11';
    repair(wire);
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    fragmented_buffer_parser input{buffer(wire)};
    auto result = decode_wal_prepare(
                    input, wal_expected(), reserve(input, work), work)
                    .get();
    ASSERT_FALSE(result.has_value());
    EXPECT_EQ(result.error().code(), errc::wrong_context);
    EXPECT_EQ(
      result.error().field(), static_cast<std::uint16_t>(wal_field::topic));
    auto context = wal_expected();
    context.routing_epoch = model::range_routing_epoch::make(2).value();
    input = fragmented_buffer_parser{
      buffer(wal_wire(assigned_wire(), context))};
    result
      = decode_wal_prepare(input, context, reserve(input, work), work).get();
    ASSERT_FALSE(result.has_value());
    EXPECT_EQ(result.error().code(), errc::malformed_data);
    EXPECT_EQ(
      result.error().field(),
      static_cast<std::uint16_t>(wal_field::routing_epoch));
    EXPECT_EQ(input.bytes_consumed(), byte_count{});
}

TEST(WalFormatTest, RelocatedPrepareFeedsSegmentWriterWithoutReencodingChild) {
    for (const bool compressed : {false, true}) {
        auto context = wal_expected(4096, 512);
        context.target = block_expected(0x80, 2, 8192, 17).location;
        const auto child_wire = assigned_wire(compressed, 4096, true);
        seastar::abort_source abort;
        codec::cooperative_work work{codec::limits::defaults(), abort};
        auto result = [&] {
            fragmented_buffer_parser input{
              buffer(wal_wire(child_wire, context), 67)};
            return decode_wal_prepare(
                     input, context, reserve(input, work), work)
              .get()
              .value();
        }();
        EXPECT_EQ(
          result.value.target().segment().segment(),
          id<model::segment_id>(0x80));
        EXPECT_EQ(
          result.value.batch().info().context.submitted().binding().segment(),
          id<model::segment_id>(0x30));
        const auto original = result.value.batch().info();
        // The block carries its append time and target stamp, for restart.
        const auto stamps = result.value.stamps();
        auto child = std::move(result.value).release_batch();
        const auto block = encode_segment_block(
                             std::move(child),
                             block_expected(0x80, 2, 8192, 17),
                             {stamps.append_time, stamps.target_certified_end},
                             work,
                             budget().operation_remaining,
                             charge)
                             .get();
        ASSERT_TRUE(block.has_value());
        EXPECT_EQ(block->descriptor().batch(), original);
        EXPECT_EQ(
          flat(block->bytes()).substr(32 + 144, child_wire.size()), child_wire);
        EXPECT_EQ(
          flat(block->bytes()),
          block_wire(
            child_wire,
            block_expected(0x80, 2, 8192, 17),
            32,
            segment_block_stamps{
              stamps.append_time, stamps.target_certified_end}));
        EXPECT_EQ(block->descriptor().coverage().logical().count().value(), 5U);
        EXPECT_EQ(
          block->descriptor().coverage().physical().count().value(), 2U);
    }
}

// Only a write's last PREPARE sets ends_write and pads.
TEST(WalFormatTest, EndsWriteFlagDecidesThePaddingAtAnyPosition) {
    // 1113 + 423 ends exactly on a boundary.
    for (const std::uint64_t position :
         {512U, 935U, 1023U, 1113U, 4096U + 7U}) {
        for (const bool ends : {true, false}) {
            SCOPED_TRACE(position);
            auto context = wal_expected();
            context.wal = wal_write_context::make(
                            context.wal.incarnation(),
                            alignment(),
                            runtime::file_position{position})
                            .value();
            auto stamps = wal_stamps(context);
            stamps.ends_write = ends;
            const auto literal = wal_wire(assigned_wire(), context, 32, stamps);
            const auto unpadded = 32U + 168U + assigned_wire().size();
            const auto end = position + unpadded;
            EXPECT_EQ(
              get(literal, 32 + 164, 4),
              ends ? (512U - end % 512U) % 512U : 0U);
            if (ends)
                EXPECT_EQ((position + literal.size()) % 512U, 0U);
            else
                EXPECT_EQ(literal.size(), unpadded);
            seastar::abort_source abort;
            codec::cooperative_work work{codec::limits::defaults(), abort};
            auto encoded = encode_wal_prepare(
                             checked_child(work),
                             context,
                             stamps,
                             work,
                             budget().operation_remaining,
                             charge)
                             .get();
            ASSERT_TRUE(encoded.has_value());
            EXPECT_EQ(flat(*encoded), literal);
            fragmented_buffer_parser input{buffer(literal)};
            auto decoded = decode_wal_prepare(
                             input, context, reserve(input, work), work)
                             .get();
            ASSERT_TRUE(decoded.has_value());
            EXPECT_EQ(decoded->value.stamps(), stamps);
            EXPECT_EQ(
              decoded->value.wal_extent().end().value(),
              position + literal.size());
            auto flipped = literal;
            put(flipped, 32 + 126, ends ? 0U : 1U, 2);
            repair(flipped);
            fragmented_buffer_parser other{buffer(flipped)};
            const auto refused = decode_wal_prepare(
                                   other, context, reserve(other, work), work)
                                   .get();
            if (end % 512U == 0) {
                // Already on a boundary: either flag means no padding.
                ASSERT_TRUE(refused.has_value());
                continue;
            }
            ASSERT_FALSE(refused.has_value());
            EXPECT_EQ(refused.error().code(), errc::malformed_data);
        }
    }
}

TEST(WalFormatTest, EncodingRefusesStampsOutsideTheirDomains) {
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    auto context = wal_expected(512, 512);
    context.wal = wal_write_context::make(
                    context.wal.incarnation(),
                    alignment(),
                    runtime::file_position{2048})
                    .value();
    context.target = block_expected(0x30, 1, 1536).location;
    const auto base = wal_stamps(context);
    std::vector<wal_prepare_stamps> refused(7, base);
    refused[0].append_time = runtime::wall_time{0};
    refused[1].target_certified_end = runtime::file_position{0};
    refused[2].target_certified_end = runtime::file_position{1025};
    refused[3].target_certified_end = runtime::file_position{2048};
    refused[4].wal_certified_end = runtime::file_position{0};
    refused[5].wal_certified_end = runtime::file_position{1537};
    refused[6].wal_certified_end = runtime::file_position{2560};
    for (const auto& stamps : refused) {
        const auto result = encode_wal_prepare(
                              checked_child(work),
                              context,
                              stamps,
                              work,
                              budget().operation_remaining,
                              charge)
                              .get();
        ASSERT_FALSE(result.has_value());
        EXPECT_EQ(result.error().code(), errc::invalid_argument);
    }
    // Each file's own position is the highest end it can claim.
    auto highest = base;
    highest.target_certified_end = runtime::file_position{1536};
    highest.wal_certified_end = runtime::file_position{2048};
    const auto result = encode_wal_prepare(
                          checked_child(work),
                          context,
                          highest,
                          work,
                          budget().operation_remaining,
                          charge)
                          .get();
    ASSERT_TRUE(result.has_value());
    EXPECT_EQ(flat(*result), wal_wire(assigned_wire(), context, 32, highest));
}

TEST(WalFormatTest, OnlyOneAssignedEnvelopeAndExpectedFamilyAreAccepted) {
    auto child = assigned_wire();
    for (int mode = 0; mode < 3; ++mode) {
        auto wire = wal_wire(mode == 0 ? child + child : child);
        if (mode == 1) {
            put(wire, 4, 4, 2);
            repair(wire);
        }
        if (mode == 2) {
            auto empty_child = child;
            put(empty_child, 32 + 148, 0, 4);
            repair(empty_child);
            wire = wal_wire(empty_child);
        }
        seastar::abort_source abort;
        codec::cooperative_work work{codec::limits::defaults(), abort};
        fragmented_buffer_parser input{buffer(wire)};
        const auto result = decode_wal_prepare(
                              input, wal_expected(), reserve(input, work), work)
                              .get();
        ASSERT_FALSE(result.has_value());
        EXPECT_EQ(
          result.error().code(),
          mode == 1 ? errc::wrong_context : errc::malformed_data);
        EXPECT_EQ(input.bytes_consumed(), byte_count{});
    }
}

TEST(WalFormatTest, AdjacentPreparesShareTheParentRemainder) {
    auto second_context = wal_expected();
    second_context.wal = wal_write_context::make(
                           second_context.wal.incarnation(),
                           alignment(),
                           runtime::file_position{1024})
                           .value();
    second_context.target = block_expected(0x30, 1, 1024, 1).location;
    const auto one = wal_wire();
    const auto two = wal_wire(assigned_wire(), second_context);
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    fragmented_buffer_parser input{buffer(one + two, 67)};
    const auto memory = reserve(input, work);
    auto first
      = decode_wal_prepare(input, wal_expected(), memory, work).get().value();
    const auto boundary = input.bytes_consumed();
    const auto wrong
      = decode_wal_prepare(input, wal_expected(), first.remaining, work).get();
    ASSERT_FALSE(wrong.has_value());
    EXPECT_EQ(wrong.error().code(), errc::wrong_context);
    EXPECT_EQ(input.bytes_consumed(), boundary);
    auto second = decode_wal_prepare(
                    input, second_context, first.remaining, work)
                    .get()
                    .value();
    EXPECT_TRUE(input.at_end());
    const auto cost
      = second.value.batch().bytes().allocation_cost(charge).value();
    EXPECT_EQ(
      first.remaining.operation_remaining.value()
        - second.remaining.operation_remaining.value(),
      cost.descriptors.value());
    EXPECT_EQ(flat(first.value.batch().bytes()), assigned_wire());
    EXPECT_EQ(flat(second.value.batch().bytes()), assigned_wire());
}

TEST(WalFormatTest, InvalidCallerContextAndExhaustedBudgetLeaveInputUnchanged) {
    for (int mode = 0; mode < 11; ++mode) {
        auto context = wal_expected();
        if (mode == 0) context.routing_epoch = {};
        if (mode == 1) context.target_data_start = {};
        if (mode == 2) context.target_data_start = runtime::file_position{513};
        if (mode == 3) context.target_data_start = runtime::file_position{1024};
        if (mode == 4) context.batch.topic = {};
        if (mode == 5) context.target_profile = static_cast<storage_profile>(0);
        // The WAL file's data start: nonzero, aligned, not past the PREPARE.
        if (mode == 6) context.wal_data_start = {};
        if (mode == 7) context.wal_data_start = runtime::file_position{513};
        if (mode == 8) context.wal_data_start = runtime::file_position{1024};
        auto memory = budget();
        if (mode == 9) memory.operation_remaining = {};
        if (mode == 10) memory.metadata_remaining = {};
        seastar::abort_source abort;
        codec::cooperative_work work{codec::limits::defaults(), abort};
        fragmented_buffer_parser input{buffer(wal_wire())};
        input.push_checkpoint().value();
        const auto result
          = decode_wal_prepare(input, context, memory, work).get();
        ASSERT_FALSE(result.has_value());
        EXPECT_EQ(
          result.error().code(),
          mode >= 9 ? errc::resource_exhausted : errc::invalid_argument);
        EXPECT_EQ(input.bytes_consumed(), byte_count{});
        EXPECT_EQ(input.checkpoint_depth(), 1U);
    }
}

TEST(WalFormatTest, StricterPolicyAndPositionOverflowRejectBeforePublication) {
    for (int mode = 0; mode < 4; ++mode) {
        seastar::abort_source abort;
        codec::cooperative_work prepare{codec::limits::defaults(), abort};
        auto child = checked_child(prepare, true, 40);
        auto context = wal_expected();
        auto config = codec::limits_config{};
        if (mode == 0) config.max_record_bytes = byte_count{6};
        if (mode == 1)
            context.wal = wal_write_context::make(
                            context.wal.incarnation(),
                            alignment(),
                            runtime::file_position{UINT64_MAX - 511U})
                            .value();
        if (mode == 2)
            context.target = block_expected(0x30, 1, 512, UINT64_MAX).location;
        codec::cooperative_work work{
          codec::limits::make(config).value(), abort};
        const codec::field_context diagnostic{
          .origin = mode == 3 ? UINT64_MAX - 511U : 1234};
        const auto result = encode_wal_prepare(
                              std::move(child),
                              context,
                              wal_stamps(context),
                              work,
                              budget().operation_remaining,
                              charge,
                              diagnostic)
                              .get();
        ASSERT_FALSE(result.has_value());
        EXPECT_EQ(
          result.error().code(),
          mode == 0   ? errc::resource_exhausted
          : mode == 3 ? errc::invalid_argument
                      : errc::out_of_range);
    }
}

TEST(WalFormatTest, AllocationFailuresJoinOwnersAndRestoreExistingMarks) {
#ifndef SEASTAR_ENABLE_ALLOC_FAILURE_INJECTION
    GTEST_SKIP() << "allocation failure injection is unavailable";
#else
    for (const bool encode : {false, true}) {
        bool completed = false;
        std::size_t failures = 0;
        const auto literal = wal_wire(assigned_wire(true));
        for (std::uint64_t ordinal = 0; ordinal < 384 && !completed;
             ++ordinal) {
            seastar::abort_source abort;
            codec::cooperative_work work{codec::limits::defaults(), abort};
            fragmented_buffer_parser input{buffer("p" + literal, 67)};
            input.skip(byte_count{1}).value();
            input.push_checkpoint().value();
            const auto memory = reserve(input, work);
            std::optional<encoded_assigned_batch> child;
            if (encode) child.emplace(checked_child(work, true));
            auto& injector = seastar::memory::local_failure_injector();
            bool threw = false, succeeded = false;
            injector.fail_after(ordinal);
            try {
                if (encode)
                    succeeded = encode_wal_prepare(
                                  std::move(*child),
                                  wal_expected(),
                                  wal_stamps(),
                                  work,
                                  budget().operation_remaining,
                                  charge)
                                  .get()
                                  .has_value();
                else
                    succeeded = decode_wal_prepare(
                                  input, wal_expected(), memory, work)
                                  .get()
                                  .has_value();
            } catch (const std::bad_alloc&) {
                threw = true;
            } catch (...) {
                injector.cancel();
                throw;
            }
            const bool reached = injector.failed();
            injector.cancel();
            if (threw) {
                EXPECT_TRUE(reached);
                EXPECT_FALSE(succeeded);
                ++failures;
            } else {
                ASSERT_TRUE(succeeded);
                completed = !reached;
            }
            EXPECT_EQ(
              input.bytes_consumed().value(),
              !encode && succeeded ? 1U + literal.size() : 1U);
            EXPECT_EQ(input.checkpoint_depth(), 1U);
        }
        EXPECT_TRUE(completed);
        EXPECT_GT(failures, 0U);
    }
#endif
}

TEST(WalFormatTest, FinalBodyAndFragmentLimitsIncludeHeadersAndPadding) {
    for (const std::uint64_t cap : {479U, 480U}) {
        seastar::abort_source abort;
        codec::cooperative_work prepare{codec::limits::defaults(), abort};
        auto child = checked_child(prepare);
        auto config = codec::limits_config{};
        config.max_encoded_body_bytes = byte_count{cap};
        codec::cooperative_work work{
          codec::limits::make(config).value(), abort};
        const auto output = encode_wal_prepare(
                              std::move(child),
                              wal_expected(),
                              wal_stamps(),
                              work,
                              budget().operation_remaining,
                              charge)
                              .get();
        if (cap == 479) {
            ASSERT_FALSE(output.has_value());
            EXPECT_EQ(output.error().code(), errc::resource_exhausted);
        } else {
            ASSERT_TRUE(output.has_value());
            EXPECT_EQ(flat(*output), wal_wire());
        }
    }
    for (const std::uint64_t cap : {224U, 225U}) {
        seastar::abort_source abort;
        codec::cooperative_work prepare{codec::limits::defaults(), abort};
        auto source = buffer(assigned_wire(), 1);
        const auto memory = reserve(source, prepare);
        auto child = validate_encoded_assigned_batch(
                       std::move(source), batch_expected(), memory, prepare)
                       .get()
                       .value();
        auto config = codec::limits_config{};
        config.max_buffer_fragments = item_count{cap};
        codec::cooperative_work work{
          codec::limits::make(config).value(), abort};
        const auto output = encode_wal_prepare(
                              std::move(child),
                              wal_expected(),
                              wal_stamps(),
                              work,
                              budget().operation_remaining,
                              charge)
                              .get();
        if (cap == 224) {
            ASSERT_FALSE(output.has_value());
            EXPECT_EQ(output.error().code(), errc::resource_exhausted);
        } else {
            ASSERT_TRUE(output.has_value());
            EXPECT_EQ(output->fragment_count(), 225U);
        }
    }
}

TEST(
  WalFormatTest, CancellationDuringSuspensionConsumesDonorOrRollsBackCursor) {
    for (const bool encode : {false, true}) {
        seastar::abort_source abort;
        codec::cooperative_work work{codec::limits::defaults(), abort};
        auto child = checked_child(work, true);
        fragmented_buffer_parser input{
          buffer(wal_wire(assigned_wire(true)), 1)};
        input.push_checkpoint().value();
        const auto memory = reserve(input, work);
        const auto deadline = std::chrono::steady_clock::now()
                              + std::chrono::seconds{2};
        while (!seastar::need_preempt()
               && std::chrono::steady_clock::now() < deadline) {
        }
        ASSERT_TRUE(seastar::need_preempt());
        if (encode) {
            auto pending = encode_wal_prepare(
              std::move(child),
              wal_expected(),
              wal_stamps(),
              work,
              budget().operation_remaining,
              charge);
            const bool suspended = !pending.available();
            abort.request_abort();
            const auto result = pending.get();
            EXPECT_TRUE(suspended);
            ASSERT_FALSE(result.has_value());
            EXPECT_EQ(result.error().code(), errc::aborted);
            // Consuming entry empties the donor before suspension.
            // NOLINTNEXTLINE(bugprone-use-after-move)
            EXPECT_TRUE(child.bytes().empty());
        } else {
            auto pending = decode_wal_prepare(
              input, wal_expected(), memory, work);
            const bool suspended = !pending.available();
            abort.request_abort();
            const auto result = pending.get();
            EXPECT_TRUE(suspended);
            ASSERT_FALSE(result.has_value());
            EXPECT_EQ(result.error().code(), errc::aborted);
        }
        EXPECT_EQ(input.bytes_consumed(), byte_count{});
        EXPECT_EQ(input.checkpoint_depth(), 1U);
    }
}
TEST(WalFormatTest, UsesOneParentCheckpointAndPreservesExistingMarks) {
    for (const std::size_t depth : {7U, 8U}) {
        seastar::abort_source abort;
        codec::cooperative_work work{codec::limits::defaults(), abort};
        fragmented_buffer_parser input{buffer(wal_wire())};
        for (std::size_t i = 0; i < depth; ++i)
            input.push_checkpoint().value();
        const auto result = decode_wal_prepare(
                              input, wal_expected(), reserve(input, work), work)
                              .get();
        if (depth == 7) {
            ASSERT_TRUE(result.has_value());
            EXPECT_TRUE(input.at_end());
        } else {
            ASSERT_FALSE(result.has_value());
            EXPECT_EQ(result.error().code(), errc::resource_exhausted);
            EXPECT_EQ(input.bytes_consumed(), byte_count{});
        }
        EXPECT_EQ(input.checkpoint_depth(), depth);
    }
}

// Prebuilt, so the cancellation probe keeps the profile callback nonallocating.
class prepared_abort_source final : public seastar::abort_source {
    std::exception_ptr stopped_{
      std::make_exception_ptr(seastar::abort_requested_exception{})};
    std::exception_ptr get_default_exception() const noexcept override {
        return stopped_;
    }
};
thread_local seastar::abort_source* accounting_abort = nullptr;
thread_local std::uint64_t accounting_calls = 0, cancel_at = 0;
byte_count observed_charge(byte_count request) noexcept {
    if (++accounting_calls == cancel_at && accounting_abort != nullptr)
        accounting_abort->request_abort();
    return charge(request);
}

TEST(WalFormatTest, CancellationAfterChildAndPaddingValidationPreventsCommit) {
    std::uint64_t last = 0;
    for (const bool cancel : {false, true}) {
        prepared_abort_source abort;
        codec::cooperative_work work{codec::limits::defaults(), abort};
        fragmented_buffer_parser input{
          buffer("p" + wal_wire(assigned_wire(true)), 67)};
        input.skip(byte_count{1}).value();
        input.push_checkpoint().value();
        auto memory = budget();
        memory.charge = observed_charge;
        memory
          = codec::reserve_decode_input(input, work.policy(), memory).value();
        accounting_calls = 0;
        cancel_at = cancel ? last : 0;
        accounting_abort = &abort;
        const auto reset = seastar::defer([] noexcept {
            accounting_abort = nullptr;
            cancel_at = 0;
        });
        const auto result
          = decode_wal_prepare(input, wal_expected(), memory, work).get();
        if (!cancel) {
            ASSERT_TRUE(result.has_value());
            last = accounting_calls;
            ASSERT_GT(last, 0U);
            EXPECT_TRUE(input.at_end());
        } else {
            EXPECT_EQ(accounting_calls, last);
            EXPECT_TRUE(abort.abort_requested());
            ASSERT_FALSE(result.has_value());
            EXPECT_EQ(result.error().code(), errc::aborted);
            EXPECT_EQ(input.bytes_consumed(), byte_count{1});
        }
        EXPECT_EQ(input.checkpoint_depth(), 1U);
    }
}
TEST(WalFormatTest, PreflightSharesContextAndGeometryWithoutConsumingTheChild) {
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    auto child = checked_child(work, true, 48, true);
    auto expected = wal_expected(8192, 16384);
    expected.wal = wal_write_context::make(
                     expected.wal.incarnation(),
                     alignment(8192),
                     runtime::file_position{8192})
                     .value();
    const codec::envelope_extent_limits cap{
      byte_count{64_KiB}, byte_count{64_KiB}};
    auto layout = preflight_wal_prepare(
      child, expected, envelope_placement::ends_span, work.policy(), cap);
    ASSERT_TRUE(layout);
    EXPECT_EQ(layout->encoded_bytes(), byte_count{8_KiB});
    EXPECT_EQ(
      layout->at(expected.wal.position())->end(),
      runtime::file_position{16384});
    auto tight = preflight_wal_prepare(
      child,
      expected,
      envelope_placement::ends_span,
      work.policy(),
      {byte_count{4_KiB}, byte_count{4_KiB}});
    EXPECT_FALSE(tight);
    auto wrong = expected;
    wrong.routing_epoch = model::range_routing_epoch::make(9).value();
    auto rejected = preflight_wal_prepare(
      child, wrong, envelope_placement::ends_span, work.policy(), cap);
    ASSERT_FALSE(rejected);
    EXPECT_EQ(rejected.error().code(), errc::wrong_context);
    auto exhausted = expected;
    exhausted.wal = wal_write_context::make(
                      expected.wal.incarnation(),
                      alignment(8192),
                      runtime::file_position{UINT64_MAX - 8191})
                      .value();
    rejected = preflight_wal_prepare(
      child, exhausted, envelope_placement::ends_span, work.policy(), cap);
    ASSERT_FALSE(rejected);
    EXPECT_EQ(rejected.error().code(), errc::out_of_range);
    EXPECT_TRUE(child.bytes().content_equals(assigned_wire(true, 48, true)));
    auto encoded = encode_wal_prepare(
                     std::move(child),
                     expected,
                     wal_stamps(expected),
                     work,
                     budget().operation_remaining,
                     charge)
                     .get();
    ASSERT_TRUE(encoded);
    EXPECT_EQ(encoded->size(), layout->encoded_bytes());
    EXPECT_EQ(
      flat(*encoded), wal_wire(assigned_wire(true, 48, true), expected));
}
// The bound covers the encoder's exact fragments at the fragment ceiling.
TEST(WalFormatTest, GroupMemoryBoundCoversTheEncoderAtTheFragmentCeiling) {
    for (const bool packed : {true, false}) {
        for (const std::size_t extra : {0U, 1U}) {
            seastar::abort_source abort;
            codec::cooperative_work work{codec::limits::defaults(), abort};
            const auto wire = assigned_wire(
              false, packed ? 831U + extra : 4000U);
            const auto threshold
              = bytes::fragmented_buffer_builder::pack_copy_threshold.value();
            ASSERT_EQ(wire.size() <= threshold, packed);
            auto raw = [&] {
                if (packed) return buffer(wire, 1);
                // One-byte fragments before a single remainder fragment.
                const std::size_t leading = 1021U + extra;
                std::vector<fragmented_buffer::fragment_type> parts;
                parts.reserve(leading + 1U);
                for (const char& byte :
                     std::string_view{wire}.substr(0, leading))
                    parts.emplace_back(&byte, 1U);
                parts.emplace_back(
                  wire.data() + leading, wire.size() - leading);
                return fragmented_buffer::copy_from_fragments(parts).value();
            }();
            ASSERT_EQ(
              raw.fragment_count(), packed ? wire.size() : 1022U + extra);
            const auto memory = reserve(raw, work);
            auto checked = validate_encoded_assigned_batch(
                             std::move(raw), batch_expected(), memory, work)
                             .get();
            ASSERT_TRUE(checked);
            auto expected = wal_expected(8192, 16384);
            auto layout = preflight_wal_prepare(
              *checked,
              expected,
              envelope_placement::ends_span,
              work.policy(),
              {byte_count{64_KiB}, byte_count{64_KiB}});
            ASSERT_TRUE(layout);
            auto bound = kwaque::storage::detail::wal_prepare_memory(
              *checked, layout->padding_bytes(), work.policy(), charge);
            if (extra != 0) {
                ASSERT_FALSE(bound);
                EXPECT_EQ(bound.error().code(), errc::resource_exhausted);
                continue;
            }
            ASSERT_TRUE(bound);
            EXPECT_EQ(bound->fragments, item_count{1024});
            auto encoded = encode_wal_prepare(
                             std::move(*checked),
                             expected,
                             wal_stamps(expected),
                             work,
                             bound->codec_bytes,
                             charge)
                             .get();
            ASSERT_TRUE(encoded);
            EXPECT_LE(encoded->retained_bytes(), bound->retained);
            EXPECT_LE(encoded->fragment_count(), bound->fragments.value());
            if (!packed)
                EXPECT_EQ(encoded->fragment_count(), 1024U);
            else if (bytes::native_charge_profile)
                EXPECT_EQ(encoded->fragment_count(), 1U);
            EXPECT_EQ(flat(*encoded), wal_wire(wire, expected));
        }
    }
}
TEST(
  WalFormatTest, ResolvedDecodeSelectsContextOnlyFromIntegrityCheckedClaims) {
    const auto expected = wal_expected();
    struct recorder final {
        std::optional<wal_prepare_expectation> answer;
        std::optional<errc> refusal;
        std::vector<wal_prepare_claims> seen;
    };
    const auto decode = [](const std::string& wire, recorder& state) {
        seastar::abort_source abort;
        codec::cooperative_work work{codec::limits::defaults(), abort};
        wal_prepare_resolver resolve{
          [&state](const wal_prepare_claims& claims) {
              state.seen.push_back(claims);
              if (state.refusal)
                  return seastar::make_ready_future<
                    codec::result<wal_prepare_expectation>>(
                    codec::failure(codec::error{*state.refusal}));
              return seastar::make_ready_future<
                codec::result<wal_prepare_expectation>>(*state.answer);
          }};
        fragmented_buffer_parser input{buffer(wire, 7)};
        auto result = decode_wal_prepare_resolved(
                        input, resolve, reserve(input, work), work)
                        .get();
        return std::pair{std::move(result), input.bytes_consumed()};
    };
    recorder accepted{expected};
    auto [decoded, consumed] = decode(wal_wire(), accepted);
    ASSERT_TRUE(decoded);
    EXPECT_EQ(consumed.value(), wal_wire().size());
    ASSERT_EQ(accepted.seen.size(), 1U);
    const auto& claims = accepted.seen.front();
    EXPECT_EQ(claims.incarnation, expected.wal.incarnation());
    EXPECT_EQ(claims.wal_position, expected.wal.position());
    EXPECT_EQ(claims.alignment, expected.wal.alignment());
    EXPECT_EQ(claims.profile, expected.profile);
    EXPECT_EQ(claims.target, expected.target.segment());
    EXPECT_EQ(claims.routing_epoch, expected.routing_epoch);
    EXPECT_EQ(claims.physical_begin, expected.target.physical_begin());
    EXPECT_EQ(claims.target_position, expected.target.position());
    EXPECT_EQ(claims.stamps, wal_stamps(expected));
    EXPECT_EQ(claims.max_record_time, runtime::wall_time{0});
    EXPECT_EQ(decoded->value.target(), expected.target);

    // Integrity and scalar syntax come first: no claims escape damage.
    auto damaged = wal_wire();
    damaged[32 + 200] ^= 1;
    recorder untouched{expected};
    auto [corrupt, kept] = decode(damaged, untouched);
    ASSERT_FALSE(corrupt);
    EXPECT_EQ(corrupt.error().code(), errc::corrupt_data);
    EXPECT_TRUE(untouched.seen.empty());
    EXPECT_EQ(kept.value(), 0U);
    auto reserved = wal_wire();
    put(reserved, 32 + 126, 3, 2);
    repair(reserved);
    auto [malformed, unused] = decode(reserved, untouched);
    ASSERT_FALSE(malformed);
    EXPECT_EQ(malformed.error().code(), errc::malformed_data);
    EXPECT_TRUE(untouched.seen.empty());
    // So do its size and layout where it lies: padding that disagrees with
    // the envelope never reaches the resolver, whatever segment it names.
    auto padded = wal_wire();
    put(padded, 32 + 164, 120, 4);
    repair(padded);
    recorder unrouted{expected};
    auto [unpadded, left] = decode(padded, unrouted);
    ASSERT_FALSE(unpadded);
    EXPECT_EQ(unpadded.error().code(), errc::malformed_data);
    EXPECT_TRUE(unrouted.seen.empty());
    EXPECT_EQ(left.value(), 0U);

    recorder refused{std::nullopt, errc::not_found};
    auto [missing, rest] = decode(wal_wire(), refused);
    ASSERT_FALSE(missing);
    EXPECT_EQ(missing.error().code(), errc::not_found);
    EXPECT_EQ(refused.seen.size(), 1U);
    EXPECT_EQ(rest.value(), 0U);

    auto moved = expected;
    moved.wal = wal_write_context::make(
                  expected.wal.incarnation(),
                  expected.wal.alignment(),
                  runtime::file_position{1024})
                  .value();
    recorder elsewhere{moved};
    auto [foreign, none] = decode(wal_wire(), elsewhere);
    ASSERT_FALSE(foreign);
    EXPECT_EQ(foreign.error().code(), errc::wrong_context);
    EXPECT_EQ(none.value(), 0U);
}
} // namespace
} // namespace kwaque::storage
