#include "src/storage/tests/segment_test_support.h"

#include <gtest/gtest.h>

namespace kwaque::storage {
namespace {
using namespace testing;
using bytes::fragmented_buffer;
using bytes::fragmented_buffer_parser;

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

// A validation decodes only under limits stricter than the batch was last
// validated under, in some member; reusing it takes nothing to decode with,
// and a decode handed no allowance is refused.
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
                // The encoder and the validator derive the same information
                // from the same bytes.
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

// A child's submission, verified whole under work's policy.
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

// A batch made in place is the child decode-then-assign makes at the same
// base, byte for byte (its records are the client's, under either codec),
// with the facts its validation would state.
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

// Its verification is its validation: under the policy it was verified
// under, or a narrower one it holds under, it needs no decode allowance; a
// narrower policy re-decodes the assigned bytes, and refuses them where they
// do not fit.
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

// An envelope verified under limits looser than the policy in any member,
// a binding other than the expected one and a span past the largest
// logical end are each refused before anything is written, with the
// envelope as it was; it then assigns.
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
    // A refused assignment leaves the envelope as it was.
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

// A verified submission's assigned form fits the limits it was verified
// under, its backing included: a fragment the assignment cuts into keeps the
// whole of its allocation, and the assigned header and fixed body take a
// fragment of their own. Under every retained cap from below the
// submission's own backing to above its assigned form's, a submission is
// verified exactly when that cap holds its assigned form, and what is
// verified is never refused at acceptance: its check and its synchronous
// share pass under the same cap. One exact fragment, a fragment four times
// the envelope's own size (a submission read into a larger buffer) and
// small fragments, where the assignment drops two whole ones.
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

// The synchronous share of a batch that needs no decode is the awaited
// share's: the same bytes, facts and refusals.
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
