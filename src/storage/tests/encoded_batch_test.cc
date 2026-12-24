#include "src/storage/tests/segment_test_support.h"

#include <gtest/gtest.h>

namespace kwaque::storage {
namespace {
using namespace testing;
using bytes::fragmented_buffer;
using bytes::fragmented_buffer_parser;

// What a container whose body is `wire` alone says of it, its own sum verified.
codec::envelope_cover whole_body(std::string_view wire) {
    return {0, {crc(wire)}, {}};
}

TEST(EncodedBatchTest, ExactValidationRetainsBytesAndCheckedOriginalFacts) {
    for (const bool compressed : {false, true}) {
        for (const bool sparse : {false, true}) {
            seastar::abort_source abort;
            codec::cooperative_work work{codec::limits::defaults(), abort};
            const auto wire = assigned_wire(compressed, 40, sparse);
            auto input = buffer(wire, 7);
            const auto original = input.fragment_at(0)->data();
            const auto memory = reserve(input, work);
            auto result = validate_encoded_assigned_batch(
                            std::move(input), batch_expected(), memory, work)
                            .get();
            ASSERT_TRUE(result.has_value());
            EXPECT_EQ(flat(result->bytes()), wire);
            EXPECT_EQ(result->bytes().fragment_at(0)->data(), original);
            // Consuming entry empties the source by contract.
            // NOLINTNEXTLINE(bugprone-use-after-move)
            EXPECT_TRUE(input.empty());
            const auto info = result->info();
            EXPECT_EQ(
              info.context.submitted().id().producer(),
              id<model::producer_id>(0x40));
            EXPECT_EQ(info.context.submitted().id().epoch().value(), 1U);
            EXPECT_EQ(info.context.submitted().id().stream().value(), 1U);
            EXPECT_EQ(info.context.submitted().id().sequence().value(), 0U);
            EXPECT_EQ(
              info.context.submitted().binding().segment(),
              id<model::segment_id>(0x30));
            EXPECT_EQ(info.context.logical_span().begin().value(), 100U);
            EXPECT_EQ(
              info.context.logical_span().end().value(), sparse ? 105U : 101U);
            EXPECT_EQ(info.context.retained_count().value(), sparse ? 2U : 1U);
            EXPECT_EQ(
              info.context.submitted().original_count().value(),
              sparse ? 5U : 1U);
            EXPECT_EQ(info.header_count, item_count{});
            EXPECT_EQ(
              info.max_record_time.unix_nanoseconds(), max_record_time(wire));
            EXPECT_EQ(
              info.verification,
              sparse ? model::batch_fingerprint_verification::carried
                     : model::batch_fingerprint_verification::recomputed);
        }
    }
}

// A batch read back is checked by its checksums and fixed facts with no
// decode. What it gives is a decode's facts, with the digest carried and the
// container's time, and the store places it again with those facts checked,
// taking no decode allowance under any policy.
TEST(EncodedBatchTest, ReadBackIsCheckedByChecksumWithoutADecode) {
    for (const bool compressed : {false, true}) {
        for (const bool sparse : {false, true}) {
            seastar::abort_source abort;
            codec::cooperative_work work{codec::limits::defaults(), abort};
            const auto wire = assigned_wire(compressed, 40, sparse);
            const auto stored = runtime::wall_time{max_record_time(wire)};
            auto input = buffer(wire, wire.size());
            const auto memory = reserve(input, work);
            fragmented_buffer_parser parser{std::move(input)};
            auto checked = check_read_back_batch(
                             parser,
                             byte_count{wire.size()},
                             batch_expected(),
                             stored,
                             whole_body(wire),
                             memory,
                             work)
                             .get();
            ASSERT_TRUE(checked.has_value());
            EXPECT_TRUE(parser.at_end());
            EXPECT_EQ(flat(checked->bytes()), wire);
            auto decoded = buffer(wire, wire.size());
            const auto full = validate_encoded_assigned_batch(
                                std::move(decoded),
                                batch_expected(),
                                reserve(buffer(wire, wire.size()), work),
                                work)
                                .get()
                                .value()
                                .info();
            const auto info = checked->info();
            EXPECT_EQ(info.context, full.context);
            EXPECT_EQ(info.fingerprint, full.fingerprint);
            EXPECT_EQ(info.header_count, full.header_count);
            EXPECT_EQ(info.max_record_time, stored);
            EXPECT_EQ(
              info.verification,
              model::batch_fingerprint_verification::carried);
            // Placed again with its facts checked: no decode under any
            // policy, so validation takes no allowance and keeps its facts.
            auto config = codec::limits_config{};
            config.max_record_headers = item_count{
              config.max_record_headers.value() / 2};
            const auto narrow = codec::limits::make(config).value();
            EXPECT_FALSE(checked->needs_decode(codec::limits::defaults()));
            EXPECT_FALSE(checked->needs_decode(narrow));
            EXPECT_TRUE(
              checked
                ->validate(batch_expected(), no_decode_allowance(charge), work)
                .get());
            EXPECT_TRUE(checked->check(batch_expected(), narrow, charge));
            EXPECT_EQ(checked->info(), info);
        }
    }
}

// Any one bit flipped in a batch read back is refused, though its container was
// summed over the flipped bytes, and one in its body, compressed records
// included, as corrupt data.
TEST(EncodedBatchTest, ReadBackRefusesAnyFlippedBit) {
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    // With an extension in its header, and with none.
    for (const std::size_t header : {40U, 32U}) {
        const auto wire = assigned_wire(true, header, false);
        ASSERT_EQ(get(wire, 10, 2), header);
        for (std::size_t at = 0; at < wire.size(); ++at) {
            auto flipped = wire;
            flipped[at] = static_cast<char>(
              static_cast<unsigned char>(flipped[at]) ^ (1U << (at % 8U)));
            auto input = buffer(flipped, 7);
            const auto memory = reserve(input, work);
            fragmented_buffer_parser parser{std::move(input)};
            const auto checked = check_read_back_batch(
                                   parser,
                                   byte_count{flipped.size()},
                                   batch_expected(),
                                   runtime::wall_time{1},
                                   whole_body(flipped),
                                   memory,
                                   work)
                                   .get();
            ASSERT_FALSE(checked.has_value()) << at;
            EXPECT_EQ(parser.bytes_consumed(), byte_count{}) << at;
            if (at >= header)
                EXPECT_EQ(checked.error().code(), errc::corrupt_data) << at;
        }
    }
}

// The container's sum is all that vouches for a body no one reads again: where
// it lies in the container, its length and the zeros after it each change what
// that sum must be.
TEST(EncodedBatchTest, ReadBackIsBoundToItsPlaceInItsContainer) {
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    const auto wire = assigned_wire(true, 40, false);
    const std::string head = "fixed", tail(9, '\0');
    const codec::envelope_cover right{
      crc(head), {crc(head + wire + tail)}, byte_count{tail.size()}};
    const auto check = [&](codec::envelope_cover cover, std::size_t length) {
        auto input = buffer(wire + tail, 7);
        const auto memory = reserve(input, work);
        fragmented_buffer_parser parser{std::move(input)};
        const auto checked = check_read_back_batch(
                               parser,
                               byte_count{length},
                               batch_expected(),
                               runtime::wall_time{1},
                               cover,
                               memory,
                               work)
                               .get();
        return checked ? errc::success : checked.error().code();
    };
    EXPECT_EQ(check(right, wire.size()), errc::success);
    EXPECT_EQ(check(right, wire.size() - 1), errc::malformed_data);
    EXPECT_EQ(check(right, wire.size() + 1), errc::malformed_data);
    auto wrong = right;
    wrong.before = 0;
    EXPECT_EQ(check(wrong, wire.size()), errc::corrupt_data);
    wrong = right;
    wrong.whole = {crc(head + wire)};
    EXPECT_EQ(check(wrong, wire.size()), errc::corrupt_data);
    wrong = right;
    wrong.zeroes = byte_count{tail.size() - 1};
    EXPECT_EQ(check(wrong, wire.size()), errc::corrupt_data);
}

TEST(EncodedBatchTest, ReuseNeedsNoNewAliasAndNarrowerPolicyIsRevalidated) {
    seastar::abort_source abort;
    codec::cooperative_work prepare{codec::limits::defaults(), abort};
    auto child = checked_child(prepare, true, 40);
    const auto original = flat(child.bytes());
    const codec::decode_budget no_new_allocations{{}, {}, charge};
    EXPECT_TRUE(
      child.validate(batch_expected(), no_new_allocations, prepare).get());
    auto wrong = batch_expected();
    wrong.topic = id<model::topic_id>(0x11);
    const auto mismatch
      = child.validate(wrong, no_new_allocations, prepare).get();
    ASSERT_FALSE(mismatch.has_value());
    EXPECT_EQ(mismatch.error().code(), errc::wrong_context);
    auto config = codec::limits_config{};
    config.max_record_bytes = byte_count{7};
    codec::cooperative_work exact{codec::limits::make(config).value(), abort};
    EXPECT_TRUE(child.validate(batch_expected(), budget(), exact).get());
    EXPECT_TRUE(
      child.validate(batch_expected(), no_new_allocations, exact).get());
    config.max_record_bytes = byte_count{6};
    codec::cooperative_work narrow{codec::limits::make(config).value(), abort};
    const auto rejected
      = child.validate(batch_expected(), budget(), narrow).get();
    ASSERT_FALSE(rejected.has_value());
    EXPECT_EQ(rejected.error().code(), errc::resource_exhausted);
    EXPECT_EQ(flat(child.bytes()), original);
    EXPECT_TRUE(
      child.validate(batch_expected(), no_new_allocations, prepare).get());
    config = codec::limits_config{};
    config.max_header_bytes = byte_count{32};
    codec::cooperative_work short_header{
      codec::limits::make(config).value(), abort};
    const auto extension
      = child.validate(batch_expected(), budget(), short_header).get();
    ASSERT_FALSE(extension.has_value());
    EXPECT_EQ(extension.error().code(), errc::resource_exhausted);
}

// Reusing a validation takes nothing to decode with, and a decode handed no
// allowance is refused.
TEST(EncodedBatchTest, NeedsDecodeOnlyUnderStricterLimits) {
    seastar::abort_source abort;
    codec::cooperative_work prepare{codec::limits::defaults(), abort};
    auto config = codec::limits_config{};
    config.max_record_headers = item_count{
      config.max_record_headers.value() / 2};
    const auto narrow = codec::limits::make(config).value();
    codec::cooperative_work exact{narrow, abort};
    auto child = checked_child(prepare, true, 40);
    EXPECT_FALSE(child.needs_decode(codec::limits::defaults()));
    EXPECT_TRUE(child.needs_decode(narrow));
    const auto refused
      = child.validate(batch_expected(), no_decode_allowance(charge), exact)
          .get();
    ASSERT_FALSE(refused.has_value());
    EXPECT_EQ(refused.error().code(), errc::resource_exhausted);
    EXPECT_TRUE(child.needs_decode(narrow));
    EXPECT_TRUE(child.validate(batch_expected(), budget(), exact).get());
    EXPECT_FALSE(child.needs_decode(narrow));
    EXPECT_FALSE(child.needs_decode(codec::limits::defaults()));
    EXPECT_TRUE(
      child.validate(batch_expected(), no_decode_allowance(charge), exact)
        .get());
    EXPECT_TRUE(
      child.validate(batch_expected(), no_decode_allowance(charge), prepare)
        .get());
}

TEST(
  EncodedBatchTest, EncodingRawOwnerDoesNotClaimAnUnprovedNarrowRecordLimit) {
    for (const auto encoding :
         {compression::codec_id::none, compression::codec_id::lz4}) {
        for (const bool narrow : {false, true}) {
            seastar::abort_source abort;
            codec::cooperative_work prepare{codec::limits::defaults(), abort};
            fragmented_buffer_parser input{buffer(assigned_wire())};
            auto raw
              = model::decode_assigned_batch(
                  input, batch_expected(), reserve(input, prepare), prepare)
                  .get()
                  .value();
            auto config = codec::limits_config{};
            if (narrow) config.max_record_bytes = byte_count{6};
            codec::cooperative_work work{
              codec::limits::make(config).value(), abort};
            auto encoded = make_encoded_assigned_batch(
                             std::move(raw.value),
                             encoding,
                             work,
                             budget().operation_remaining,
                             charge)
                             .get();
            if (narrow) {
                ASSERT_FALSE(encoded.has_value());
                EXPECT_EQ(encoded.error().code(), errc::resource_exhausted);
            } else {
                ASSERT_TRUE(encoded.has_value());
                EXPECT_TRUE(
                  encoded->validate(batch_expected(), {{}, {}, charge}, work)
                    .get());
                const auto wire = flat(encoded->bytes());
                EXPECT_EQ(
                  get(wire, 32 + 156, 1), static_cast<std::uint8_t>(encoding));
                if (encoding == compression::codec_id::none)
                    EXPECT_EQ(wire, assigned_wire());
                auto bytes = buffer(wire);
                const auto memory = reserve(bytes, work);
                const auto again
                  = validate_encoded_assigned_batch(
                      std::move(bytes), batch_expected(), memory, work)
                      .get();
                ASSERT_TRUE(again.has_value());
                EXPECT_EQ(again->info(), encoded->info());
            }
        }
    }
}

TEST(EncodedBatchTest, AdmittedShareRetainsExactBytesAfterOriginalDies) {
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    auto shared = [&] {
        auto child = checked_child(work, true, 40);
        const auto failed = child.share({{}, {}, charge}, work).get();
        EXPECT_FALSE(failed.has_value());
        return child.share(budget(), work).get().value();
    }();
    EXPECT_EQ(flat(shared.bytes()), assigned_wire(true, 40));
    const auto extracted = std::move(shared).release_bytes();
    // Extraction leaves a readable, empty donor; it cannot be reused as data.
    // NOLINTBEGIN(bugprone-use-after-move)
    const auto rejected
      = shared.validate(batch_expected(), budget(), work).get();
    // NOLINTEND(bugprone-use-after-move)
    ASSERT_FALSE(rejected.has_value());
    EXPECT_EQ(rejected.error().code(), errc::invalid_argument);
    EXPECT_EQ(flat(extracted), assigned_wire(true, 40));
}

TEST(
  EncodedBatchTest, ExtraEnvelopeTruncationAndCancellationCannotCertifyBytes) {
    for (int mode = 0; mode < 4; ++mode) {
        auto wire = assigned_wire(true);
        if (mode == 0) wire += assigned_wire();
        if (mode == 1) wire.pop_back();
        if (mode == 2) wire.clear();
        seastar::abort_source abort;
        codec::cooperative_work work{codec::limits::defaults(), abort};
        auto input = buffer(wire);
        const auto memory = reserve(input, work);
        if (mode == 3) abort.request_abort();
        const auto result = validate_encoded_assigned_batch(
                              std::move(input), batch_expected(), memory, work)
                              .get();
        ASSERT_FALSE(result.has_value());
        EXPECT_EQ(
          result.error().code(),
          mode == 3 ? errc::aborted : errc::malformed_data);
        // NOLINTNEXTLINE(bugprone-use-after-move)
        EXPECT_TRUE(input.empty());
    }
}

TEST(EncodedBatchTest, StaleBodyChecksumCannotCertifyAnImmutableChild) {
    for (const bool compressed : {false, true}) {
        for (const std::size_t header : {32U, 40U, 4096U}) {
            auto wire = assigned_wire(compressed, header);
            wire.back() = static_cast<char>(wire.back() ^ 1);
            seastar::abort_source abort;
            codec::cooperative_work work{codec::limits::defaults(), abort};
            auto bytes = buffer(wire, 7);
            const auto memory = reserve(bytes, work);
            const auto result
              = validate_encoded_assigned_batch(
                  std::move(bytes), batch_expected(), memory, work)
                  .get();
            ASSERT_FALSE(result);
            EXPECT_EQ(result.error().code(), errc::corrupt_data);
        }
    }
}

model::verified_submitted_envelope verified_submission(
  std::string_view assigned,
  codec::cooperative_work& work,
  std::size_t width = 7) {
    auto input = buffer(submitted_of(assigned), width);
    const auto memory = reserve(input, work);
    return model::verify_submitted_envelope(
             std::move(input), batch_expected(), memory, work)
      .get()
      .value();
}
// Limits narrower than the defaults in the record size alone: the fixture
// child's one record takes 7 bytes.
codec::limits record_limit(std::uint64_t bytes) {
    auto config = codec::limits_config{};
    config.max_record_bytes = byte_count{bytes};
    return codec::limits::make(config).value();
}

TEST(EncodedBatchTest, AssignedInPlaceAsItsValidatedChild) {
    for (const bool compressed : {false, true}) {
        for (const std::size_t width : {std::size_t{7}, std::size_t{67}}) {
            seastar::abort_source abort;
            codec::cooperative_work work{codec::limits::defaults(), abort};
            const auto wire = assigned_wire(compressed);
            auto envelope = verified_submission(wire, work, width);
            auto made = assign_encoded_batch_in_place(
              std::move(envelope),
              model::range_logical_end{100},
              child_binding(),
              work.policy());
            ASSERT_TRUE(made.has_value());
            EXPECT_EQ(flat(made->bytes()), wire);
            const auto validated = checked_child(work, compressed);
            EXPECT_EQ(made->info(), validated.info());
            EXPECT_EQ(
              made->info().verification,
              model::batch_fingerprint_verification::recomputed);
        }
    }
}

// Under the policy it was verified under, or a narrower one it holds under, an
// in-place batch needs no decode allowance.
TEST(EncodedBatchTest, InPlaceBatchReusesItsVerification) {
    for (const bool compressed : {false, true}) {
        seastar::abort_source abort;
        codec::cooperative_work work{codec::limits::defaults(), abort};
        auto made = assign_encoded_batch_in_place(
                      verified_submission(assigned_wire(compressed), work),
                      model::range_logical_end{100},
                      child_binding(),
                      work.policy())
                      .value();
        EXPECT_FALSE(made.needs_decode(work.policy()));
        EXPECT_TRUE(
          made.validate(batch_expected(), no_decode_allowance(charge), work)
            .get());
        EXPECT_TRUE(
          made.check(batch_expected(), work.policy(), charge).has_value());
        codec::cooperative_work exact{record_limit(7), abort};
        EXPECT_TRUE(made.needs_decode(exact.policy()));
        const auto unchecked = made.check(
          batch_expected(), exact.policy(), charge);
        ASSERT_FALSE(unchecked.has_value());
        EXPECT_EQ(unchecked.error().code(), errc::invalid_argument);
        EXPECT_TRUE(made.validate(batch_expected(), budget(), exact).get());
        EXPECT_FALSE(made.needs_decode(exact.policy()));
        codec::cooperative_work narrow{record_limit(6), abort};
        const auto refused
          = made.validate(batch_expected(), budget(), narrow).get();
        ASSERT_FALSE(refused.has_value());
        EXPECT_EQ(refused.error().code(), errc::resource_exhausted);
        EXPECT_EQ(flat(made.bytes()), assigned_wire(compressed));
    }
}

// A looser verification, another binding and a span past the largest logical
// end are each refused before anything is written.
TEST(EncodedBatchTest, InPlaceRefusalsLeaveTheEnvelope) {
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    const auto wire = assigned_wire();
    auto envelope = verified_submission(wire, work);
    const auto submitted = flat(envelope.bytes());
    const auto refused = [&](auto made, errc code) {
        return !made.has_value() && made.error().code() == code
               && flat(envelope.bytes()) == submitted;
    };
    // NOLINTBEGIN(bugprone-use-after-move)
    EXPECT_TRUE(refused(
      assign_encoded_batch_in_place(
        std::move(envelope),
        model::range_logical_end{100},
        child_binding(),
        record_limit(7)),
      errc::invalid_argument));
    EXPECT_TRUE(refused(
      assign_encoded_batch_in_place(
        std::move(envelope),
        model::range_logical_end{100},
        child_binding(2),
        work.policy()),
      errc::wrong_context));
    EXPECT_TRUE(refused(
      assign_encoded_batch_in_place(
        std::move(envelope),
        model::range_logical_end{std::numeric_limits<std::uint64_t>::max()},
        child_binding(),
        work.policy()),
      errc::out_of_range));
    auto made = assign_encoded_batch_in_place(
      std::move(envelope),
      model::range_logical_end{100},
      child_binding(),
      work.policy());
    // NOLINTEND(bugprone-use-after-move)
    ASSERT_TRUE(made.has_value());
    EXPECT_EQ(flat(made->bytes()), wire);
}

// A verified submission's assigned form fits the limits it was verified under,
// its backing included, so what is verified is never refused at acceptance.
TEST(EncodedBatchTest, VerifiedSubmissionPassesAcceptanceAtTheRetainedCap) {
    const auto wire = assigned_wire();
    const auto submitted = submitted_of(wire);
    for (const std::size_t width :
         {submitted.size(), std::size_t{4096}, std::size_t{67}}) {
        SCOPED_TRACE(width);
        seastar::abort_source abort;
        codec::cooperative_work loose{codec::limits::defaults(), abort};
        const auto own
          = buffer(submitted, width).allocation_cost(charge).value().backing;
        const auto assigned = assign_encoded_batch_in_place(
                                verified_submission(wire, loose, width),
                                model::range_logical_end{100},
                                child_binding(),
                                loose.policy())
                                .value();
        const auto backing
          = assigned.bytes().allocation_cost(charge).value().backing;
        ASSERT_GE(backing, own);
        for (auto cap = own.value() - 1; cap <= backing.value() + 1; ++cap) {
            auto config = codec::limits_config{};
            config.max_retained_bytes = byte_count{cap};
            codec::cooperative_work work{
              codec::limits::make(config).value(), abort};
            auto input = buffer(submitted, width);
            const auto memory = reserve(input, work);
            auto verified = model::verify_submitted_envelope(
                              std::move(input), batch_expected(), memory, work)
                              .get();
            const bool held = verified.has_value();
            if (held) {
                auto made = assign_encoded_batch_in_place(
                  std::move(*verified),
                  model::range_logical_end{100},
                  child_binding(),
                  work.policy());
                ASSERT_TRUE(made.has_value());
                const auto checked = made->check(
                  batch_expected(), work.policy(), charge);
                if (!checked) {
                    ADD_FAILURE()
                      << "a verified submission was refused at acceptance "
                         "under a retained cap of "
                      << cap << ", its assigned form's backing "
                      << backing.value();
                    break;
                }
                EXPECT_TRUE(made->share_checked(budget(), work.policy()));
            } else {
                EXPECT_EQ(verified.error().code(), errc::resource_exhausted);
            }
            if (held != (cap >= backing.value())) {
                ADD_FAILURE()
                  << "a submission was " << (held ? "" : "not ")
                  << "verified under a retained cap of " << cap
                  << ", its assigned form's backing " << backing.value();
                break;
            }
        }
    }
}

TEST(EncodedBatchTest, CheckedShareAsTheAwaitedShare) {
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    auto child = checked_child(work, true, 40);
    const auto refused = child.share_checked({{}, {}, charge}, work.policy());
    ASSERT_FALSE(refused.has_value());
    EXPECT_EQ(
      refused.error().code(),
      child.share({{}, {}, charge}, work).get().error().code());
    auto shared = child.share_checked(budget(), work.policy());
    ASSERT_TRUE(shared.has_value());
    EXPECT_EQ(flat(shared->bytes()), assigned_wire(true, 40));
    EXPECT_EQ(shared->info(), child.info());
    EXPECT_FALSE(shared->needs_decode(work.policy()));
    const auto narrowed = child.share_checked(budget(), record_limit(7));
    ASSERT_FALSE(narrowed.has_value());
    EXPECT_EQ(narrowed.error().code(), errc::invalid_argument);
}
} // namespace
} // namespace kwaque::storage
