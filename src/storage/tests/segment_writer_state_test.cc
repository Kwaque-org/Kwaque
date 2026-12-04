#include "src/base/units.h"
#include "src/storage/footer_format.h"
#include "src/storage/format_size.h"
#include "src/storage/local_segment.h"
#include "src/storage/segment_writer_state.h"
#include "src/storage/tests/local_installation_contract.h"
#include "src/storage/tests/segment_test_support.h"

#include <seastar/testing/test_case.hh>

#include <boost/test/unit_test.hpp>

#include <array>
#include <cstddef>
#include <cstdint>
#include <map>
#include <span>
#include <stdexcept>
#include <utility>
#include <vector>

namespace {
using namespace kwaque;
using namespace kwaque::storage;
using namespace kwaque::storage::testing;

local_segment_descriptor descriptor() {
    return {
      sc(),
      {},
      alignment(),
      storage_profile::v1,
      1,
      local_layout_kind::initial,
      default_retry_depth,
      byte_count{1_MiB},
      runtime::monotonic_duration{1'000'000}};
}
seastar::future<encoded_assigned_batch> child(
  codec::cooperative_work& work,
  bool sparse = false,
  std::uint64_t logical = 100) {
    auto wire = assigned_wire(false, 4096, sparse);
    if (logical != 100) {
        put(wire, 4096 + 168, logical, 8);
        put(wire, 4096 + 176, logical + 1, 8);
        repair(wire);
    }
    auto raw = co_await installation_contract::buffer_async(std::move(wire));
    auto value = co_await validate_encoded_assigned_batch(
      std::move(raw), batch_expected(), budget(), work);
    if (!value)
        throw std::runtime_error("independent capacity child fixture rejected");
    co_return std::move(*value);
}
} // namespace

SEASTAR_TEST_CASE(
  segment_capacity_counts_header_group_footer_root_and_retry_pages) {
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    const std::array input{co_await child(work)};
    auto description = descriptor();
    const segment_writer_position empty{
      model::range_logical_end{100}, {}, runtime::file_position{512}};
    auto plan = plan_segment_capacity(
                  description,
                  runtime::file_position{512},
                  empty,
                  input,
                  {},
                  work.policy(),
                  charge,
                  alignment(4096),
                  byte_count{256_KiB})
                  .value();
    BOOST_REQUIRE(plan.decision == segment_capacity_decision::fits);
    // The block packs (32 + 144 + a 4,287-byte child); the footer after it
    // (32 + 216) pads the span to the boundary.
    BOOST_CHECK_EQUAL(plan.blocks.value(), 4463U);
    BOOST_CHECK_EQUAL(plan.footer.value(), 657U);
    BOOST_CHECK_EQUAL(plan.sealed_root.value(), 512U);
    BOOST_CHECK_EQUAL(plan.disk.data.value(), 6144U);
    BOOST_CHECK_EQUAL(plan.disk.retry_bundle.value(), 512U);
    BOOST_CHECK_EQUAL(plan.disk.publication_overlap.value(), 8192U);
    BOOST_CHECK_EQUAL(plan.disk.descriptor.value(), 4096U);
    BOOST_REQUIRE(plan.end.has_value());
    BOOST_CHECK_EQUAL(plan.end->logical.value(), 101U);
    BOOST_CHECK_EQUAL(plan.end->physical.value(), 1U);
    BOOST_CHECK_EQUAL(plan.end->bytes.value(), 5632U);
    description.maximum_data_bytes = byte_count{6_KiB};
    const auto exact = plan_segment_capacity(
                         description,
                         runtime::file_position{512},
                         empty,
                         input,
                         {},
                         work.policy(),
                         charge,
                         alignment(4096),
                         byte_count{256_KiB})
                         .value();
    BOOST_CHECK(exact.decision == segment_capacity_decision::fits);
    BOOST_CHECK(exact.reasons.empty());
    description.maximum_data_bytes = byte_count{6143};
    const auto impossible = plan_segment_capacity(
                              description,
                              runtime::file_position{512},
                              empty,
                              input,
                              {},
                              work.policy(),
                              charge,
                              alignment(4096),
                              byte_count{256_KiB})
                              .value();
    BOOST_CHECK(impossible.decision == segment_capacity_decision::impossible);
    // Too large for an empty segment is no reason to roll.
    BOOST_CHECK(impossible.reasons.empty());
    description.maximum_data_bytes = byte_count{6_KiB};
    auto with_footer = empty;
    with_footer.bytes = runtime::file_position{1024};
    with_footer.footers = 1;
    const auto roll = plan_segment_capacity(
                        description,
                        runtime::file_position{512},
                        with_footer,
                        input,
                        {},
                        work.policy(),
                        charge,
                        alignment(4096),
                        byte_count{256_KiB})
                        .value();
    BOOST_CHECK(roll.decision == segment_capacity_decision::roll_required);
    BOOST_CHECK(
      roll.reasons == segment_roll_reasons{segment_roll_reason::size});
}

// k blocks of one group lie back to back from the span's aligned start and
// one footer pads them to the next boundary: the span is
// ceil((k * (c + 176) + 248) / A) units, at 512 and at 4,096.
SEASTAR_TEST_CASE(segment_capacity_packs_blocks_under_one_padded_footer) {
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    std::array<encoded_assigned_batch, 3> input{
      co_await child(work, false, 100),
      co_await child(work, false, 101),
      co_await child(work, false, 102)};
    for (const std::uint64_t unit : {512U, 4096U}) {
        auto description = descriptor();
        description.alignment = alignment(unit);
        const runtime::file_position start{unit};
        const segment_writer_position empty{
          model::range_logical_end{100}, {}, start};
        for (std::size_t k = 1; k <= input.size(); ++k) {
            const auto plan = plan_segment_capacity(
                                description,
                                start,
                                empty,
                                std::span{input}.first(k),
                                {},
                                work.policy(),
                                charge,
                                alignment(4096),
                                byte_count{256_KiB})
                                .value();
            BOOST_REQUIRE(plan.decision == segment_capacity_decision::fits);
            const auto blocks = k * 4463U;
            const auto span = (blocks + 248U + unit - 1U) / unit * unit;
            BOOST_CHECK_EQUAL(plan.blocks.value(), blocks);
            BOOST_CHECK_EQUAL(plan.footer.value(), span - blocks);
            BOOST_REQUIRE(plan.end.has_value());
            BOOST_CHECK_EQUAL(plan.end->bytes.value(), unit + span);
            BOOST_CHECK_EQUAL(plan.end->blocks, k);
            BOOST_CHECK_EQUAL(plan.end->footers, 1U);
        }
    }
}

// A block is at least 399 bytes: 32 + 144 around a child of one record with
// no key, value or header (32 + 184 + 7). Blocks pack, so a segment of D
// bytes holds at most D / 399 facts, and its disk bound keeps room for the
// retry bundle of that many, as the plan of the group that reaches that
// count projects it.
SEASTAR_TEST_CASE(segment_disk_bound_counts_minimal_packed_blocks) {
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    const auto description = descriptor();
    segment_admission_limits limits;
    limits.metadata_bytes = byte_count{1_MiB};
    const auto bound
      = segment_disk_bound(
          description, limits, work.policy(), charge, byte_count{256_KiB})
          .value();
    const std::uint32_t facts = 1_MiB / 399;
    const std::array input{co_await child(work, false, 100U + facts - 1U)};
    const segment_writer_position current{
      model::range_logical_end{100U + facts - 1U},
      model::segment_relative_end{facts - 1U},
      runtime::file_position{512},
      facts - 1U,
      facts - 1U,
      facts - 1U};
    const auto plan = plan_segment_capacity(
                        description,
                        runtime::file_position{512},
                        current,
                        input,
                        limits,
                        work.policy(),
                        charge,
                        alignment(4096),
                        byte_count{256_KiB})
                        .value();
    BOOST_REQUIRE(plan.decision == segment_capacity_decision::fits);
    BOOST_CHECK_EQUAL(bound.value(), 1_MiB + plan.disk.retry_bundle.value());
}

SEASTAR_TEST_CASE(
  segment_capacity_rejects_relocation_and_intersects_counts_and_metadata) {
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    const std::array input{co_await child(work)};
    const std::array sparse{co_await child(work, true)};
    auto description = descriptor();
    const segment_writer_position empty{
      model::range_logical_end{100}, {}, runtime::file_position{512}};
    const auto relocated = plan_segment_capacity(
      description,
      runtime::file_position{512},
      empty,
      sparse,
      {},
      work.policy(),
      charge,
      alignment(4096),
      byte_count{256_KiB});
    BOOST_REQUIRE(!relocated);
    BOOST_CHECK(relocated.error().code() == errc::invalid_argument);
    segment_admission_limits limits;
    limits.maximum_retry_entries = 1;
    auto full = empty;
    full.retry_entries = 1;
    auto plan = plan_segment_capacity(
                  description,
                  runtime::file_position{512},
                  full,
                  input,
                  limits,
                  work.policy(),
                  charge,
                  alignment(4096),
                  byte_count{256_KiB})
                  .value();
    BOOST_CHECK(plan.decision == segment_capacity_decision::roll_required);
    BOOST_CHECK(
      plan.reasons == segment_roll_reasons{segment_roll_reason::retry_state});
    full = empty;
    full.blocks = UINT32_MAX;
    plan = plan_segment_capacity(
             description,
             runtime::file_position{512},
             full,
             input,
             limits,
             work.policy(),
             charge,
             alignment(4096),
             byte_count{256_KiB})
             .value();
    BOOST_CHECK(plan.decision == segment_capacity_decision::roll_required);
    BOOST_CHECK(
      plan.reasons == segment_roll_reasons{segment_roll_reason::count});
    full = empty;
    full.footers = UINT32_MAX;
    plan = plan_segment_capacity(
             description,
             runtime::file_position{512},
             full,
             input,
             limits,
             work.policy(),
             charge,
             alignment(4096),
             byte_count{256_KiB})
             .value();
    BOOST_CHECK(plan.decision == segment_capacity_decision::roll_required);
    BOOST_CHECK(
      plan.reasons == segment_roll_reasons{segment_roll_reason::count});
    // Reasons that hold together are each given.
    full = empty;
    full.blocks = UINT32_MAX;
    full.retry_entries = 1;
    plan = plan_segment_capacity(
             description,
             runtime::file_position{512},
             full,
             input,
             limits,
             work.policy(),
             charge,
             alignment(4096),
             byte_count{256_KiB})
             .value();
    BOOST_CHECK(plan.decision == segment_capacity_decision::roll_required);
    BOOST_CHECK(
      plan.reasons
      == segment_roll_reasons{segment_roll_reason::count}.add(
        segment_roll_reason::retry_state));
    full = empty;
    full.blocks = UINT32_MAX;
    full.bytes = runtime::file_position{1_MiB - 512};
    plan = plan_segment_capacity(
             description,
             runtime::file_position{512},
             full,
             input,
             limits,
             work.policy(),
             charge,
             alignment(4096),
             byte_count{256_KiB})
             .value();
    BOOST_CHECK(plan.decision == segment_capacity_decision::roll_required);
    BOOST_CHECK(
      plan.reasons
      == segment_roll_reasons{segment_roll_reason::size}.add(
        segment_roll_reason::count));
    limits.metadata_bytes = byte_count{1};
    plan = plan_segment_capacity(
             description,
             runtime::file_position{512},
             empty,
             input,
             limits,
             work.policy(),
             charge,
             alignment(4096),
             byte_count{256_KiB})
             .value();
    BOOST_CHECK(plan.decision == segment_capacity_decision::impossible);
    auto config = work.policy().config();
    config.max_page_bytes = byte_count{128};
    const auto narrow = codec::limits::make(config).value();
    plan = plan_segment_capacity(
             description,
             runtime::file_position{512},
             empty,
             input,
             {},
             narrow,
             charge,
             alignment(4096),
             byte_count{256_KiB})
             .value();
    BOOST_CHECK(plan.decision == segment_capacity_decision::impossible);
}

SEASTAR_TEST_CASE(segment_capacity_honors_page_count_and_terminal_logical_end) {
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    const std::array next{co_await child(work, false, 508)};
    const auto description = descriptor();
    segment_admission_limits limits;
    limits.maximum_retry_pages = 1;
    limits.metadata_bytes = byte_count{1_MiB};
    const segment_writer_position current{
      model::range_logical_end{508},
      model::segment_relative_end{408},
      runtime::file_position{212992},
      408,
      7,
      408};
    const auto full = plan_segment_capacity(
                        description,
                        runtime::file_position{512},
                        current,
                        next,
                        limits,
                        work.policy(),
                        charge,
                        alignment(4096),
                        byte_count{256_KiB})
                        .value();
    BOOST_CHECK(full.decision == segment_capacity_decision::roll_required);
    BOOST_CHECK(
      full.reasons == segment_roll_reasons{segment_roll_reason::retry_state});
    limits.maximum_retry_pages = 2;
    const auto fits = plan_segment_capacity(
                        description,
                        runtime::file_position{512},
                        current,
                        next,
                        limits,
                        work.policy(),
                        charge,
                        alignment(4096),
                        byte_count{256_KiB})
                        .value();
    BOOST_CHECK(fits.decision == segment_capacity_decision::fits);
    BOOST_CHECK(fits.reasons.empty());
    BOOST_CHECK_EQUAL(fits.retry_pages, 2U);
    const std::array terminal{co_await child(work, false, UINT64_MAX - 1)};
    const segment_writer_position empty{
      model::range_logical_end{UINT64_MAX - 1},
      {},
      runtime::file_position{512}};
    const auto end = plan_segment_capacity(
                       description,
                       runtime::file_position{512},
                       empty,
                       terminal,
                       limits,
                       work.policy(),
                       charge,
                       alignment(4096),
                       byte_count{256_KiB})
                       .value();
    BOOST_REQUIRE(end.decision == segment_capacity_decision::fits);
    BOOST_CHECK_EQUAL(end.end->logical.value(), UINT64_MAX);
    BOOST_CHECK_EQUAL(end.end->physical.value(), 1U);
}

SEASTAR_TEST_CASE(
  segment_capacity_intersects_finalization_workspace_before_admission) {
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    const std::array input{co_await child(work, false, 508)};
    const auto description = descriptor();
    segment_admission_limits limits;
    limits.metadata_bytes = byte_count{1_MiB};
    const segment_writer_position current{
      model::range_logical_end{508},
      model::segment_relative_end{408},
      runtime::file_position{212992},
      408,
      7,
      408};
    const auto wide = plan_segment_capacity(
                        description,
                        runtime::file_position{512},
                        current,
                        input,
                        limits,
                        work.policy(),
                        charge,
                        alignment(4096),
                        byte_count{256_KiB})
                        .value();
    const auto narrow = plan_segment_capacity(
                          description,
                          runtime::file_position{512},
                          current,
                          input,
                          limits,
                          work.policy(),
                          charge,
                          alignment(4096),
                          byte_count{64_KiB})
                          .value();
    BOOST_REQUIRE(wide.decision == segment_capacity_decision::fits);
    BOOST_REQUIRE(narrow.decision == segment_capacity_decision::fits);
    BOOST_CHECK_LT(narrow.retry_page_entries, wide.retry_page_entries);
    BOOST_CHECK_GT(narrow.retry_pages, wide.retry_pages);
    const auto impossible = plan_segment_capacity(
                              description,
                              runtime::file_position{512},
                              current,
                              input,
                              limits,
                              work.policy(),
                              charge,
                              alignment(4096),
                              byte_count{4_KiB})
                              .value();
    BOOST_CHECK(impossible.decision == segment_capacity_decision::impossible);
}

SEASTAR_TEST_CASE(segment_capacity_full_summary_and_ref_memory_intersections) {
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    auto description = descriptor();
    description.maximum_data_bytes = byte_count{128_MiB};
    segment_admission_limits limits;
    limits.metadata_bytes = byte_count{1_MiB};
    const segment_writer_position current{
      model::range_logical_end{100 + maximum_object_entries - 1},
      model::segment_relative_end{maximum_object_entries - 1},
      runtime::file_position{512U + (maximum_object_entries - 1ULL) * 1024U},
      maximum_object_entries - 1,
      maximum_object_entries - 1,
      maximum_object_entries - 1};
    const std::array input{
      co_await child(work, false, current.logical.value())};
    const auto full = plan_segment_capacity(
      description,
      runtime::file_position{512},
      current,
      input,
      limits,
      work.policy(),
      charge,
      alignment(4096),
      byte_count{256_KiB});
    BOOST_REQUIRE(full.has_value());
    BOOST_REQUIRE(full->decision == segment_capacity_decision::fits);
    BOOST_REQUIRE(full->end.has_value());
    BOOST_CHECK_EQUAL(full->end->retry_entries, maximum_object_entries);
    BOOST_CHECK(
      full->retry_pages > 1 && full->retry_pages <= maximum_object_pages);
    BOOST_CHECK_GT(full->disk.retry_bundle.value(), 65536U);
    BOOST_CHECK_GT(full->sealed_root.value(), 512U);
    auto exhausted = current;
    exhausted.retry_entries = maximum_object_entries;
    const auto over = plan_segment_capacity(
      description,
      runtime::file_position{512},
      exhausted,
      input,
      limits,
      work.policy(),
      charge,
      alignment(4096),
      byte_count{256_KiB});
    BOOST_REQUIRE(over.has_value());
    BOOST_CHECK(over->decision == segment_capacity_decision::roll_required);
    BOOST_CHECK(
      over->reasons == segment_roll_reasons{segment_roll_reason::retry_state});
    // A batch whose stream already holds its depth of entries takes none, so
    // the segment still takes it.
    const auto held = plan_segment_capacity(
      description,
      runtime::file_position{512},
      exhausted,
      input,
      limits,
      work.policy(),
      charge,
      alignment(4096),
      byte_count{256_KiB},
      0);
    BOOST_REQUIRE(held.has_value());
    BOOST_REQUIRE(held->decision == segment_capacity_decision::fits);
    BOOST_CHECK_EQUAL(held->end->retry_entries, maximum_object_entries);
    limits.metadata_bytes = byte_count{8_KiB};
    const auto refs = plan_segment_capacity(
      description,
      runtime::file_position{512},
      current,
      input,
      limits,
      work.policy(),
      charge,
      alignment(4096),
      byte_count{256_KiB});
    BOOST_REQUIRE(refs.has_value());
    BOOST_CHECK(refs->decision == segment_capacity_decision::roll_required);
    BOOST_CHECK(
      refs->reasons == segment_roll_reasons{segment_roll_reason::retry_state});
    limits.metadata_bytes = byte_count{1_MiB};
    limits.maximum_retry_pages = 1;
    const auto pages = plan_segment_capacity(
      description,
      runtime::file_position{512},
      current,
      input,
      limits,
      work.policy(),
      charge,
      alignment(4096),
      byte_count{256_KiB});
    BOOST_REQUIRE(pages.has_value());
    BOOST_CHECK(pages->decision == segment_capacity_decision::roll_required);
    BOOST_CHECK(
      pages->reasons == segment_roll_reasons{segment_roll_reason::retry_state});
}

// Every footer pads from where its group's blocks end to the next boundary,
// so at a segment alignment A the largest one takes A - 1 bytes of padding.
// At every power of two from 512 B to 32 KiB that footer fits its cap and a
// segment of that alignment is planned; above, the alignment is refused before
// anything is planned, while the same 64 KiB stays a valid metadata alignment.
SEASTAR_TEST_CASE(segment_alignment_bounded_by_the_largest_footer) {
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    segment_admission_limits limits;
    limits.metadata_bytes = byte_count{1_MiB};
    const auto spec = store_contract::specification(
      runtime::file_path::make("/kwaque/store").value(), {1, 1}, 0x33);
    for (std::uint64_t unit = 512; unit <= 64_KiB; unit *= 2) {
        BOOST_TEST_CONTEXT("alignment " << unit) {
            auto description = descriptor();
            description.segment = segment_context::make(
                                    spec.owner.cluster(),
                                    id<model::topic_id>(0x10),
                                    id<model::range_id>(0x20),
                                    id<model::segment_id>(0x30),
                                    model::segment_generation::make(1).value())
                                    .value();
            description.alignment = alignment(unit);
            // A footer whose fixed part ends a byte past a boundary pads the
            // most.
            const auto worst = aligned_envelope_layout::make(
              {byte_count{codec::envelope_prefix_bytes},
               durable_footer_fixed_bytes,
               {}},
              runtime::file_position{
                unit + 1 - codec::envelope_prefix_bytes
                - durable_footer_fixed_bytes.value()},
              envelope_placement::ends_span,
              description.alignment,
              work.policy(),
              durable_footer_limits);
            const auto bound = segment_disk_bound(
              description, limits, work.policy(), charge, byte_count{256_KiB});
            const auto admits = empty_segment_admits(
              description,
              limits,
              work.policy(),
              charge,
              alignment(4096),
              byte_count{256_KiB});
            const auto header = segment_header::make(
                                  description.segment, description.alignment)
                                  .value();
            const auto valid = validate_local_segment(
              spec, 0, description, header);
            if (unit <= maximum_segment_alignment_bytes.value()) {
                BOOST_REQUIRE(worst.has_value());
                BOOST_CHECK_EQUAL(
                  worst->encoded_bytes().value(),
                  codec::envelope_prefix_bytes
                    + durable_footer_fixed_bytes.value() + unit - 1);
                BOOST_CHECK(segment_alignment_fits(description.alignment));
                BOOST_CHECK(bound.has_value());
                BOOST_CHECK(admits.has_value());
                BOOST_CHECK(valid.has_value());
            } else {
                BOOST_CHECK(!worst.has_value());
                BOOST_CHECK(!segment_alignment_fits(description.alignment));
                BOOST_REQUIRE(!bound.has_value());
                BOOST_CHECK(bound.error().code() == errc::invalid_argument);
                BOOST_REQUIRE(!admits.has_value());
                BOOST_CHECK(admits.error().code() == errc::invalid_argument);
                BOOST_REQUIRE(!valid.has_value());
                BOOST_CHECK(valid.error().code() == errc::invalid_argument);
            }
        }
    }
    // The metadata alignment shares the type and keeps 64 KiB.
    BOOST_CHECK(storage_alignment::make(byte_count{64_KiB}).has_value());
    auto largest = descriptor();
    largest.alignment = alignment(maximum_segment_alignment_bytes.value());
    const std::array input{co_await child(work)};
    const segment_writer_position empty{
      model::range_logical_end{100},
      {},
      runtime::file_position{maximum_segment_alignment_bytes.value()}};
    const auto plan = plan_segment_capacity(
      largest,
      runtime::file_position{maximum_segment_alignment_bytes.value()},
      empty,
      input,
      limits,
      work.policy(),
      charge,
      alignment(64_KiB),
      byte_count{256_KiB});
    BOOST_REQUIRE(plan.has_value());
    BOOST_CHECK(plan->decision == segment_capacity_decision::fits);
}

// A child whose envelope header is `header` bytes, for the record at
// `logical`: its block packs to 367 bytes more than its header.
seastar::future<encoded_assigned_batch> sized_child(
  codec::cooperative_work& work, std::size_t header, std::uint64_t logical) {
    auto wire = assigned_wire(false, header, false);
    put(wire, header + 168, logical, 8);
    put(wire, header + 176, logical + 1, 8);
    repair(wire);
    auto raw = co_await installation_contract::buffer_async(std::move(wire));
    auto value = co_await validate_encoded_assigned_batch(
      std::move(raw), batch_expected(), budget(), work);
    if (!value)
        throw std::runtime_error("independent capacity child fixture rejected");
    co_return std::move(*value);
}

// The children of a sweep, made once each: one for each header size and
// logical position the sweep asks for.
using sized_key = std::pair<std::uint64_t, std::uint64_t>;
seastar::future<const encoded_assigned_batch*> sized_child_once(
  std::map<sized_key, encoded_assigned_batch>& made,
  codec::cooperative_work& work,
  std::size_t header,
  std::uint64_t logical) {
    const sized_key key{header, logical};
    if (const auto found = made.find(key); found != made.end())
        co_return &found->second;
    auto value = co_await sized_child(work, header, logical);
    co_return &made.emplace(key, std::move(value)).first->second;
}

// At the largest segment alignment, under a policy whose pages are no larger
// than that alignment, a group is planned wherever its blocks end: at every
// offset within one block of a boundary, on either side, its footer is priced
// as the encoder lays it out, from the footer's own cap, never the policy's
// page bound. Each group is one block of what is left first, at the first
// logical position, then blocks of 4,463 bytes, then of 399, so that only the
// first block's child differs from one end to the next.
SEASTAR_TEST_CASE(planner_prices_footers_as_the_encoder_does) {
    seastar::abort_source abort;
    auto narrowed = codec::limits::defaults().config();
    narrowed.max_page_bytes = maximum_segment_alignment_bytes;
    const auto policy = codec::limits::make(narrowed).value();
    codec::cooperative_work work{policy, abort};
    auto description = descriptor();
    description.alignment = alignment(maximum_segment_alignment_bytes.value());
    const auto unit = maximum_segment_alignment_bytes.value();
    const runtime::file_position data_start{unit};
    // The plan's constants, made once as a writer makes them.
    auto fixed = storage::detail::segment_capacity_constants::make(
                   description,
                   data_start,
                   {},
                   policy,
                   charge,
                   alignment(4096),
                   byte_count{256_KiB})
                   .value();
    // A block packs its child's header and 367 bytes more: 399 bytes with
    // the smallest header and 4,463 with a 4 KiB one.
    constexpr std::uint64_t smallest = 399, largest = 4463, overhead = 367;
    const std::uint64_t boundary = 2 * unit;
    std::map<sized_key, encoded_assigned_batch> made;
    std::vector<const encoded_assigned_batch*> group;
    std::uint64_t planned = 0;
    for (std::uint64_t end = boundary - largest; end <= boundary + largest;
         ++end) {
        const auto span = end - data_start.value();
        const auto big = span > 2 * largest ? (span - largest) / largest : 0;
        auto rest = span - big * largest;
        const auto small = rest > largest
                             ? (rest - largest + smallest - 1) / smallest
                             : 0;
        rest -= small * smallest;
        BOOST_REQUIRE(rest >= smallest && rest <= largest);
        group.clear();
        std::uint64_t logical = 100;
        group.push_back(
          co_await sized_child_once(made, work, rest - overhead, logical++));
        for (std::uint64_t i = 0; i != big; ++i)
            group.push_back(
              co_await sized_child_once(
                made, work, largest - overhead, logical++));
        for (std::uint64_t i = 0; i != small; ++i)
            group.push_back(
              co_await sized_child_once(
                made, work, smallest - overhead, logical++));
        const segment_writer_position empty{
          model::range_logical_end{100}, {}, data_start};
        const auto plan = storage::detail::plan_segment_capacity(
          fixed, empty, std::span<const encoded_assigned_batch* const>{group});
        const auto encoder = aligned_envelope_layout::make(
          {byte_count{codec::envelope_prefix_bytes},
           durable_footer_fixed_bytes,
           {}},
          runtime::file_position{end},
          envelope_placement::ends_span,
          description.alignment,
          policy,
          durable_footer_limits);
        if (
          !plan || plan->decision != segment_capacity_decision::fits
          || plan->blocks.value() != span || !encoder
          || plan->footer != encoder->encoded_bytes()
          || (end + plan->footer.value()) % unit != 0) {
            BOOST_FAIL(
              "a footer was planned other than it is encoded: end "
              << end << " planned "
              << (plan ? static_cast<int>(plan->decision)
                       : -100 - static_cast<int>(plan.error().code()))
              << " blocks " << (plan ? plan->blocks.value() : 0) << " footer "
              << (plan ? plan->footer.value() : 0) << " encoder "
              << (encoder ? encoder->encoded_bytes().value() : 0));
        }
        ++planned;
    }
    BOOST_CHECK_EQUAL(planned, 2 * largest + 1);
    BOOST_TEST_MESSAGE("children made: " << made.size());
}

// A footer's body is capped by the policy's body bound as well as by its
// own: under a bound narrowed below the body of the footer that pads the
// most, the segment alignment is refused wherever the policy meets it, as
// one above the largest is, never planned impossible. At each device
// alignment, a bound one byte short of that body refuses the disk bound,
// the empty segment's bound and the plan's constants; at that body, all
// three take it and the constants price the closing footer. At 4 KiB, one
// block whose footer pads the most is refused with the constants under the
// shorter bound and planned under the other.
SEASTAR_TEST_CASE(segment_alignment_bounded_by_the_policy_footer) {
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    segment_admission_limits limits;
    limits.metadata_bytes = byte_count{1_MiB};
    constexpr std::uint64_t worst_padding_header = 4096 - 614;
    auto padded = co_await sized_child(work, worst_padding_header, 100);
    for (std::uint64_t unit = 4_KiB;
         unit <= maximum_segment_alignment_bytes.value();
         unit *= 2) {
        const auto worst = durable_footer_fixed_bytes.value() + unit - 1;
        for (const auto cap : {worst - 1, worst}) {
            BOOST_TEST_CONTEXT("alignment " << unit << " body bound " << cap) {
                auto narrowed = codec::limits::defaults().config();
                narrowed.max_encoded_body_bytes = byte_count{cap};
                const auto policy = codec::limits::make(narrowed).value();
                auto description = descriptor();
                description.alignment = alignment(unit);
                const runtime::file_position data_start{unit};
                const auto bound = segment_disk_bound(
                  description, limits, policy, charge, byte_count{256_KiB});
                const auto admits = empty_segment_admits(
                  description,
                  limits,
                  policy,
                  charge,
                  alignment(4096),
                  byte_count{256_KiB});
                const auto fixed
                  = storage::detail::segment_capacity_constants::make(
                    description,
                    data_start,
                    limits,
                    policy,
                    charge,
                    alignment(4096),
                    byte_count{256_KiB});
                if (cap < worst) {
                    BOOST_CHECK_MESSAGE(
                      !bound && bound.error().code() == errc::invalid_argument,
                      "the disk bound took an alignment whose footer the "
                      "policy refuses");
                    BOOST_CHECK_MESSAGE(
                      !admits
                        && admits.error().code() == errc::invalid_argument,
                      "the empty segment's bound took an alignment whose "
                      "footer the policy refuses");
                    BOOST_CHECK_MESSAGE(
                      !fixed && fixed.error().code() == errc::invalid_argument,
                      "the plan's constants took an alignment whose footer "
                      "the policy refuses");
                } else {
                    BOOST_CHECK(bound.has_value());
                    BOOST_CHECK(admits.has_value());
                    BOOST_REQUIRE(fixed.has_value());
                    BOOST_CHECK(fixed->footer_bytes.has_value());
                    BOOST_CHECK(fixed->closing_staging.has_value());
                }
                if (unit != 4_KiB) continue;
                const segment_writer_position empty{
                  model::range_logical_end{100}, {}, data_start};
                const auto plan = plan_segment_capacity(
                  description,
                  data_start,
                  empty,
                  std::span<const encoded_assigned_batch>{&padded, 1},
                  limits,
                  policy,
                  charge,
                  alignment(4096),
                  byte_count{256_KiB});
                if (cap < worst) {
                    if (plan)
                        BOOST_FAIL(
                          "a group whose footer pads the most was planned "
                          "under a body bound that refuses that footer: "
                          "decision "
                          << static_cast<int>(plan->decision));
                    BOOST_CHECK(plan.error().code() == errc::invalid_argument);
                } else {
                    BOOST_REQUIRE(plan.has_value());
                    BOOST_CHECK(
                      plan->decision == segment_capacity_decision::fits);
                    BOOST_CHECK_EQUAL(
                      plan->footer.value(),
                      codec::envelope_prefix_bytes + worst);
                }
            }
        }
    }
}

// A join's retry projection begins its search below every capacity whose
// page references or page memory did not fit a smaller count's: what it
// plans is exactly what a search from the top plans. Under metadata limits
// from the default down to where little fits, from several counts already in
// the segment, a run of counts that grows, then one that falls and grows
// again, then the smallest counts again, is planned twice for each count:
// with constants that planned every count before it, and with fresh ones.
SEASTAR_TEST_CASE(join_projection_begins_where_smaller_counts_failed) {
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    const auto one = co_await sized_child(work, 32, 100);
    const runtime::file_position data_start{4096};
    std::vector<std::uint32_t> counts;
    for (std::uint32_t k = 1; k <= 600; ++k)
        counts.push_back(k);
    for (std::uint32_t k = 300; k <= 420; k += 7)
        counts.push_back(k);
    // Below every count a search left the start at: each is a search from
    // the top again.
    for (std::uint32_t k = 1; k <= 64; ++k)
        counts.push_back(k);
    std::uint64_t compared = 0;
    for (const std::uint64_t metadata : {64_KiB, 16_KiB, 8_KiB, 6_KiB}) {
        segment_admission_limits limits;
        limits.metadata_bytes = byte_count{metadata};
        auto description = descriptor();
        description.alignment = alignment(4096);
        description.maximum_data_bytes = byte_count{64_MiB};
        const auto made = storage::detail::segment_capacity_constants::make(
          description,
          data_start,
          limits,
          work.policy(),
          charge,
          alignment(4096),
          byte_count{256_KiB});
        BOOST_REQUIRE(made.has_value());
        for (const std::uint32_t existing : {0U, 4000U}) {
            BOOST_TEST_CONTEXT(
              "metadata " << metadata << " existing " << existing) {
                auto joined = *made;
                const segment_writer_position current{
                  model::range_logical_end{100},
                  {},
                  data_start,
                  0,
                  0,
                  existing};
                auto cursor = storage::detail::plan_start(
                  joined, current, false);
                BOOST_REQUIRE(cursor.has_value());
                BOOST_REQUIRE(
                  storage::detail::plan_block(joined, *cursor, one).value());
                for (const auto entries : counts) {
                    auto fresh = *made;
                    const auto hinted = storage::detail::plan_tail(
                      joined, *cursor, entries);
                    const auto searched = storage::detail::plan_tail(
                      fresh, *cursor, entries);
                    if (
                      hinted.decision != searched.decision
                      || hinted.reasons != searched.reasons
                      || hinted.end != searched.end
                      || hinted.sealed_root != searched.sealed_root
                      || hinted.retry_pages != searched.retry_pages
                      || hinted.retry_page_entries
                           != searched.retry_page_entries
                      || hinted.disk.retry_bundle != searched.disk.retry_bundle
                      || hinted.disk.data != searched.disk.data)
                        BOOST_FAIL(
                          "a join planned other than a search from the top: "
                          "entries "
                          << entries << " decision "
                          << static_cast<int>(hinted.decision) << " against "
                          << static_cast<int>(searched.decision)
                          << " entries per page " << hinted.retry_page_entries
                          << " against " << searched.retry_page_entries);
                    ++compared;
                }
            }
        }
    }
    BOOST_CHECK_EQUAL(compared, 8 * counts.size());
}
