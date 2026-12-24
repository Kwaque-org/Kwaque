#include "src/base/allocation.h"
#include "src/observability/event.h"
#include "src/observability/event_codec.h"
#include "src/observability/event_log.h"
#include "src/observability/event_sequence.h"
#include "src/observability/testing/event_sequence_test_access.h"

#include <seastar/core/coroutine.hh>
#include <seastar/core/preempt.hh>
#include <seastar/testing/test_case.hh>
#include <seastar/util/alloc_failure_injector.hh>
#include <seastar/util/later.hh>

#include <boost/test/unit_test.hpp>

#include <algorithm>
#include <array>
#include <bit>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <span>
#include <string_view>
#include <utility>
#include <vector>

namespace {

using kwaque::observability::canonical_event_fixed_encoded_size;
using kwaque::observability::canonical_event_log_header_encoded_size;
using kwaque::observability::canonical_event_log_record_prefix_size;
using kwaque::observability::decode_event;
using kwaque::observability::encode_event;
using kwaque::observability::event;
using kwaque::observability::event_configuration_digest;
using kwaque::observability::event_field;
using kwaque::observability::event_field_key;
using kwaque::observability::event_field_type;
using kwaque::observability::event_field_value;
using kwaque::observability::event_kind;
using kwaque::observability::event_log;
using kwaque::observability::event_log_limit_values;
using kwaque::observability::event_log_limits;
using kwaque::observability::event_object_id;
using kwaque::observability::event_public_text;
using kwaque::observability::event_request;
using kwaque::observability::event_request_context;
using kwaque::observability::event_schema_version;
using kwaque::observability::event_sequence;
using kwaque::observability::event_sequence_test_access;
using kwaque::observability::event_severity;
using kwaque::observability::event_sink_epoch;
using kwaque::observability::event_sink_identity;
using kwaque::observability::event_stable_id;
using kwaque::observability::event_text;

void require_pending_preemption() {
    const auto preemption_deadline = std::chrono::steady_clock::now()
                                     + std::chrono::seconds(2);
    while (!seastar::need_preempt()
           && std::chrono::steady_clock::now() < preemption_deadline) {
    }
    BOOST_REQUIRE(seastar::need_preempt());
}

event_text text(event_public_text value) {
    auto made = event_text::make(value);
    BOOST_REQUIRE(made.has_value());
    return *made;
}

event_stable_id stable_id(std::uint64_t value = 17) {
    auto made = event_stable_id::make(value);
    BOOST_REQUIRE(made.has_value());
    return *made;
}

event_sink_identity
identity(std::uint64_t epoch_value = 1, std::uint8_t digest_seed = 0x10) {
    auto epoch = event_sink_epoch::make(epoch_value);
    BOOST_REQUIRE(epoch.has_value());
    event_configuration_digest digest{};
    for (std::size_t index = 0; index < digest.size(); ++index) {
        digest[index] = static_cast<std::uint8_t>(digest_seed + index);
    }
    return event_sink_identity{
      .epoch = *epoch,
      .configuration_digest = digest,
    };
}

event stamp(event_sequence& sequence, const event_request& request) {
    auto prepared = event_sequence_test_access::prepare(sequence, request);
    BOOST_REQUIRE(prepared.has_value());
    auto value = prepared->value();
    prepared->commit();
    return value;
}

event_request make_file_request() {
    const std::array fields{
      event_field{
        .key = event_field_key::stable_id,
        .value = event_field_value::from_stable_id(stable_id())},
      event_field{
        .key = event_field_key::bytes,
        .value = event_field_value::from_unsigned(
          UINT64_C(0x0102030405060708))},
      event_field{
        .key = event_field_key::operation,
        .value = event_field_value::from_text(
          text(event_public_text::operation_file_write))},
      event_field{
        .key = event_field_key::outcome,
        .value = event_field_value::from_text(
          text(event_public_text::outcome_completed))},
    };
    auto made = event_request::make(
      event_request_context{
        .kind = event_kind::file_completion,
        .severity = event_severity::info,
        .monotonic = kwaque::runtime::monotonic_time{UINT64_C(
          0x1112131415161718)},
        .wall = kwaque::runtime::wall_time{-4},
        .workload = kwaque::resource::workload_class::metadata,
      },
      fields);
    BOOST_REQUIRE(made.has_value());
    return *made;
}

event make_file_event() {
    auto sequence = event_sequence_test_access::make(identity());
    return stamp(*sequence, make_file_request());
}

event_request make_large_fault_request() {
    const auto maximum = std::numeric_limits<std::uint64_t>::max();
    const std::array fields{
      event_field{
        .key = event_field_key::outcome,
        .value = event_field_value::from_text(
          text(event_public_text::outcome_applied))},
      event_field{
        .key = event_field_key::operation,
        .value = event_field_value::from_text(
          text(event_public_text::operation_fault_evaluate))},
      event_field{
        .key = event_field_key::reason,
        .value = event_field_value::from_text(
          text(event_public_text::reason_fault_injected))},
      event_field{
        .key = event_field_key::duration_ns,
        .value = event_field_value::from_unsigned(maximum)},
      event_field{
        .key = event_field_key::stable_id,
        .value = event_field_value::from_stable_id(stable_id(maximum))},
      event_field{
        .key = event_field_key::occurrence,
        .value = event_field_value::from_unsigned(maximum)},
      event_field{
        .key = event_field_key::delta,
        .value = event_field_value::from_signed(
          std::numeric_limits<std::int64_t>::min())},
      event_field{
        .key = event_field_key::enabled,
        .value = event_field_value::from_boolean(true)},
    };
    auto made = event_request::make(
      event_request_context{
        .kind = event_kind::fault_decision,
        .severity = event_severity::warning,
        .monotonic = kwaque::runtime::monotonic_time{maximum},
        .wall
        = kwaque::runtime::wall_time{std::numeric_limits<std::int64_t>::min()},
        .workload = kwaque::resource::workload_class::maintenance,
      },
      fields);
    BOOST_REQUIRE(made.has_value());
    return *made;
}

event make_large_fault_event() {
    auto sequence = event_sequence_test_access::make(identity());
    return stamp(*sequence, make_large_fault_request());
}

event_log_limits limits(std::uint32_t entries, std::uint64_t encoded_bytes) {
    auto made = event_log_limits::make(
      event_log_limit_values{
        .entries = entries,
        .encoded_bytes = encoded_bytes,
      });
    BOOST_REQUIRE(made.has_value());
    return *made;
}

template<typename Integer>
Integer
read_little_endian(std::span<const std::uint8_t> bytes, std::size_t offset) {
    Integer result = 0;
    for (std::size_t index = 0; index < sizeof(Integer); ++index) {
        result |= static_cast<Integer>(bytes[offset + index]) << (index * 8U);
    }
    return result;
}

} // namespace

SEASTAR_TEST_CASE(event_codec_is_exact_canonical_and_allocation_free) {
    const auto source = make_file_event();
    const auto encoded = encode_event(source);
    BOOST_REQUIRE(encoded.has_value());
    BOOST_CHECK(encoded->size() == source.encoded_size());
    BOOST_REQUIRE(encoded->size() > canonical_event_fixed_encoded_size);
    BOOST_CHECK(
      read_little_endian<std::uint32_t>(encoded->bytes(), 0)
      == event_schema_version);
    BOOST_CHECK(
      read_little_endian<std::uint16_t>(encoded->bytes(), 4)
      == static_cast<std::uint16_t>(event_kind::file_completion));
    BOOST_CHECK(
      encoded->bytes()[6] == static_cast<std::uint8_t>(source.name().size()));
    const auto name_size = encoded->bytes()[6];
    const auto severity_offset = 7U + name_size;
    const std::string_view encoded_name{
      reinterpret_cast<const char*>(encoded->bytes().data() + 7U), name_size};
    BOOST_CHECK(encoded_name == source.name());
    BOOST_CHECK(
      encoded->bytes()[severity_offset]
      == static_cast<std::uint8_t>(source.severity()));
    BOOST_CHECK(
      read_little_endian<std::uint64_t>(encoded->bytes(), severity_offset + 1U)
      == source.monotonic().nanoseconds());
    BOOST_CHECK(
      read_little_endian<std::uint64_t>(encoded->bytes(), severity_offset + 9U)
      == std::bit_cast<std::uint64_t>(source.wall().unix_nanoseconds()));
    BOOST_CHECK(
      read_little_endian<std::uint32_t>(encoded->bytes(), severity_offset + 17U)
      == source.shard().value());
    BOOST_CHECK(
      encoded->bytes()[severity_offset + 21U]
      == static_cast<std::uint8_t>(source.workload()));
    BOOST_CHECK(
      read_little_endian<std::uint64_t>(encoded->bytes(), severity_offset + 22U)
      == source.sequence());
    BOOST_CHECK(
      encoded->bytes()[severity_offset + 30U]
      == static_cast<std::uint8_t>(source.fields().size()));

    const auto decoded = decode_event(encoded->bytes());
    BOOST_REQUIRE(decoded.has_value());
    BOOST_CHECK(*decoded == source);
    const auto reencoded = encode_event(*decoded);
    BOOST_REQUIRE(reencoded.has_value());
    BOOST_CHECK(*reencoded == *encoded);

    const auto extreme_source = make_large_fault_event();
    const auto extreme_encoded = encode_event(extreme_source);
    BOOST_REQUIRE(extreme_encoded.has_value());
    const auto extreme_decoded = decode_event(extreme_encoded->bytes());
    BOOST_REQUIRE(extreme_decoded.has_value());
    BOOST_CHECK(*extreme_decoded == extreme_source);
    const auto extreme_reencoded = encode_event(*extreme_decoded);
    BOOST_REQUIRE(extreme_reencoded.has_value());
    BOOST_CHECK(*extreme_reencoded == *extreme_encoded);

    std::size_t encode_attempts = 0;
    bool encode_succeeded = false;
    seastar::memory::with_allocation_failures([&] {
        ++encode_attempts;
        encode_succeeded = encode_event(source).has_value();
    });
    BOOST_CHECK(encode_succeeded);
    BOOST_CHECK(encode_attempts == 1U);
    std::size_t decode_attempts = 0;
    bool decode_succeeded = false;
    seastar::memory::with_allocation_failures([&] {
        ++decode_attempts;
        decode_succeeded = decode_event(encoded->bytes()).has_value();
    });
    BOOST_CHECK(decode_succeeded);
    BOOST_CHECK(decode_attempts == 1U);
    co_return;
}

SEASTAR_TEST_CASE(event_codec_rejects_noncanonical_and_malformed_bytes) {
    const auto source = make_file_event();
    const auto encoded = encode_event(source);
    BOOST_REQUIRE(encoded.has_value());
    const std::vector<std::uint8_t> canonical(
      encoded->bytes().begin(), encoded->bytes().end());
    const auto event_name_size = canonical[6];
    const auto severity_offset = 7U + event_name_size;
    const auto workload_offset = severity_offset + 1U + 8U + 8U + 4U;
    const auto sequence_offset = workload_offset + 1U;
    const auto field_count_offset = sequence_offset + 8U;
    const auto first_field_offset = field_count_offset + 1U;

    const auto rejected = [&](std::vector<std::uint8_t> bytes) {
        const auto result = decode_event(std::span<const std::uint8_t>{bytes});
        BOOST_CHECK(!result.has_value());
    };

    rejected({});
    auto truncated = canonical;
    truncated.pop_back();
    rejected(std::move(truncated));
    auto mutation = canonical;
    mutation[0] = 2;
    rejected(mutation);
    mutation = canonical;
    mutation[4] = 0;
    rejected(mutation);
    mutation = canonical;
    mutation[7] = 'x';
    rejected(mutation);
    mutation = canonical;
    mutation[severity_offset] = 0;
    rejected(mutation);
    mutation = canonical;
    mutation[workload_offset] = 255;
    rejected(mutation);
    mutation = canonical;
    auto sequence_bytes = std::span{mutation}.subspan(sequence_offset, 8U);
    std::fill(sequence_bytes.begin(), sequence_bytes.end(), std::uint8_t{0});
    rejected(mutation);
    mutation = canonical;
    mutation[field_count_offset] = 9;
    rejected(mutation);
    mutation = canonical;
    mutation[first_field_offset] = static_cast<std::uint8_t>(
      event_field_key::state);
    rejected(mutation);
    mutation = canonical;
    mutation[first_field_offset + 2U] = 1;
    rejected(mutation);
    mutation = canonical;
    mutation[first_field_offset + 3U] = static_cast<std::uint8_t>(
      event_field_type::unsigned_integer);
    rejected(mutation);
    mutation = canonical;
    mutation[first_field_offset + 4U] = 0;
    mutation[first_field_offset + 5U] = 0;
    rejected(mutation);
    mutation = canonical;
    const auto first_field_name_size = mutation[first_field_offset + 2U];
    mutation[first_field_offset + 6U + first_field_name_size] = 'x';
    rejected(mutation);
    mutation = canonical;
    const auto first_field_size = 6U + first_field_name_size
                                  + read_little_endian<std::uint16_t>(
                                    mutation, first_field_offset + 4U);
    mutation[first_field_offset + first_field_size]
      = mutation[first_field_offset];
    mutation[first_field_offset + first_field_size + 1U]
      = mutation[first_field_offset + 1U];
    rejected(mutation);
    mutation = canonical;
    mutation.push_back(0);
    rejected(mutation);
    mutation.assign(kwaque::observability::event_encoded_bytes_max + 1U, 0);
    const auto oversized = decode_event(
      std::span<const std::uint8_t>{mutation});
    BOOST_REQUIRE(!oversized.has_value());
    BOOST_CHECK(oversized.error().code() == kwaque::errc::out_of_range);

    const auto boolean_encoding = encode_event(make_large_fault_event());
    BOOST_REQUIRE(boolean_encoding.has_value());
    mutation.assign(
      boolean_encoding->bytes().begin(), boolean_encoding->bytes().end());
    std::size_t field_offset = canonical_event_fixed_encoded_size + mutation[6];
    bool boolean_found = false;
    for (std::uint8_t index = 0; index < mutation[field_offset - 1U]; ++index) {
        const auto key = read_little_endian<std::uint16_t>(
          mutation, field_offset);
        const auto name_size = mutation[field_offset + 2U];
        const auto payload_size = read_little_endian<std::uint16_t>(
          mutation, field_offset + 4U);
        if (key == static_cast<std::uint16_t>(event_field_key::enabled)) {
            mutation[field_offset + 6U + name_size] = 2;
            boolean_found = true;
            break;
        }
        field_offset += 6U + name_size + payload_size;
    }
    BOOST_REQUIRE(boolean_found);
    rejected(mutation);
    co_return;
}

SEASTAR_TEST_CASE(event_log_matches_complete_golden_bytes) {
    // The complete two-record schema-1 artifact fixes the log header, record
    // boundaries, sequence progression, and all five field representations.
    static constexpr std::array<std::uint8_t, 438> expected_bytes{
      0x4b, 0x51, 0x45, 0x4c, 0x01, 0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00,
      0x00, 0x00, 0x00, 0x00, 0x10, 0x11, 0x12, 0x13, 0x14, 0x15, 0x16, 0x17,
      0x18, 0x19, 0x1a, 0x1b, 0x1c, 0x1d, 0x1e, 0x1f, 0x20, 0x21, 0x22, 0x23,
      0x24, 0x25, 0x26, 0x27, 0x28, 0x29, 0x2a, 0x2b, 0x2c, 0x2d, 0x2e, 0x2f,
      0x02, 0x00, 0x00, 0x00, 0x7a, 0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
      0x8e, 0x00, 0x01, 0x00, 0x00, 0x00, 0x05, 0x00, 0x0f, 0x66, 0x69, 0x6c,
      0x65, 0x5f, 0x63, 0x6f, 0x6d, 0x70, 0x6c, 0x65, 0x74, 0x69, 0x6f, 0x6e,
      0x03, 0x18, 0x17, 0x16, 0x15, 0x14, 0x13, 0x12, 0x11, 0xfc, 0xff, 0xff,
      0xff, 0xff, 0xff, 0xff, 0xff, 0x00, 0x00, 0x00, 0x00, 0x03, 0x01, 0x00,
      0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x04, 0x02, 0x00, 0x07, 0x04, 0x09,
      0x00, 0x6f, 0x75, 0x74, 0x63, 0x6f, 0x6d, 0x65, 0x63, 0x6f, 0x6d, 0x70,
      0x6c, 0x65, 0x74, 0x65, 0x64, 0x03, 0x00, 0x09, 0x04, 0x0a, 0x00, 0x6f,
      0x70, 0x65, 0x72, 0x61, 0x74, 0x69, 0x6f, 0x6e, 0x66, 0x69, 0x6c, 0x65,
      0x5f, 0x77, 0x72, 0x69, 0x74, 0x65, 0x05, 0x00, 0x05, 0x02, 0x08, 0x00,
      0x62, 0x79, 0x74, 0x65, 0x73, 0x08, 0x07, 0x06, 0x05, 0x04, 0x03, 0x02,
      0x01, 0x08, 0x00, 0x09, 0x05, 0x08, 0x00, 0x73, 0x74, 0x61, 0x62, 0x6c,
      0x65, 0x5f, 0x69, 0x64, 0x11, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
      0xe8, 0x00, 0x01, 0x00, 0x00, 0x00, 0x08, 0x00, 0x0e, 0x66, 0x61, 0x75,
      0x6c, 0x74, 0x5f, 0x64, 0x65, 0x63, 0x69, 0x73, 0x69, 0x6f, 0x6e, 0x04,
      0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x00, 0x00, 0x00, 0x00,
      0x00, 0x00, 0x00, 0x80, 0x00, 0x00, 0x00, 0x00, 0x07, 0x02, 0x00, 0x00,
      0x00, 0x00, 0x00, 0x00, 0x00, 0x08, 0x02, 0x00, 0x07, 0x04, 0x07, 0x00,
      0x6f, 0x75, 0x74, 0x63, 0x6f, 0x6d, 0x65, 0x61, 0x70, 0x70, 0x6c, 0x69,
      0x65, 0x64, 0x03, 0x00, 0x09, 0x04, 0x0e, 0x00, 0x6f, 0x70, 0x65, 0x72,
      0x61, 0x74, 0x69, 0x6f, 0x6e, 0x66, 0x61, 0x75, 0x6c, 0x74, 0x5f, 0x65,
      0x76, 0x61, 0x6c, 0x75, 0x61, 0x74, 0x65, 0x04, 0x00, 0x06, 0x04, 0x0e,
      0x00, 0x72, 0x65, 0x61, 0x73, 0x6f, 0x6e, 0x66, 0x61, 0x75, 0x6c, 0x74,
      0x5f, 0x69, 0x6e, 0x6a, 0x65, 0x63, 0x74, 0x65, 0x64, 0x07, 0x00, 0x0b,
      0x02, 0x08, 0x00, 0x64, 0x75, 0x72, 0x61, 0x74, 0x69, 0x6f, 0x6e, 0x5f,
      0x6e, 0x73, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x08, 0x00,
      0x09, 0x05, 0x08, 0x00, 0x73, 0x74, 0x61, 0x62, 0x6c, 0x65, 0x5f, 0x69,
      0x64, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x09, 0x00, 0x0a,
      0x02, 0x08, 0x00, 0x6f, 0x63, 0x63, 0x75, 0x72, 0x72, 0x65, 0x6e, 0x63,
      0x65, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x0d, 0x00, 0x05,
      0x01, 0x08, 0x00, 0x64, 0x65, 0x6c, 0x74, 0x61, 0x00, 0x00, 0x00, 0x00,
      0x00, 0x00, 0x00, 0x80, 0x0e, 0x00, 0x07, 0x03, 0x01, 0x00, 0x65, 0x6e,
      0x61, 0x62, 0x6c, 0x65, 0x64, 0x01,
    };
    const auto sink_identity = identity();
    const auto fixture_limits = limits(2, expected_bytes.size());
    event_log source{sink_identity, fixture_limits};
    auto sequence = event_sequence_test_access::make(sink_identity);
    BOOST_REQUIRE(
      source.append(stamp(*sequence, make_file_request())).has_value());
    BOOST_REQUIRE(
      source.append(stamp(*sequence, make_large_fault_request())).has_value());

    const auto encoded = source.encode();
    BOOST_REQUIRE(encoded.has_value());
    BOOST_REQUIRE_EQUAL(encoded->size(), expected_bytes.size());
    std::array<std::uint8_t, expected_bytes.size()> actual_bytes{};
    BOOST_REQUIRE(encoded->copy_to(0, actual_bytes));
    BOOST_CHECK(actual_bytes == expected_bytes);

    const auto decoded = event_log::decode(
      std::span<const std::uint8_t>{expected_bytes}, fixture_limits);
    BOOST_REQUIRE(decoded.has_value());
    BOOST_CHECK((*decoded)->identity() == sink_identity);
    BOOST_REQUIRE_EQUAL((*decoded)->entries().size(), 2U);
    const auto& file_event = (*decoded)->entries()[0];
    BOOST_CHECK(file_event.kind() == event_kind::file_completion);
    BOOST_CHECK(file_event.severity() == event_severity::info);
    BOOST_CHECK_EQUAL(file_event.sequence(), 1U);
    BOOST_CHECK_EQUAL(file_event.shard().value(), 0U);
    BOOST_CHECK_EQUAL(
      file_event.monotonic().nanoseconds(), UINT64_C(0x1112131415161718));
    BOOST_CHECK_EQUAL(file_event.wall().unix_nanoseconds(), -4);
    BOOST_CHECK(
      file_event.workload() == kwaque::resource::workload_class::metadata);
    BOOST_REQUIRE_EQUAL(file_event.fields().size(), 4U);
    BOOST_CHECK(file_event.fields()[0].value.as_text() == "completed");
    BOOST_CHECK(file_event.fields()[1].value.as_text() == "file_write");
    BOOST_CHECK(
      file_event.fields()[2].value.as_unsigned()
      == UINT64_C(0x0102030405060708));
    BOOST_REQUIRE(file_event.fields()[3].value.as_stable_id().has_value());
    BOOST_CHECK_EQUAL(
      file_event.fields()[3].value.as_stable_id()->value(), 17U);

    const auto& fault_event = (*decoded)->entries()[1];
    BOOST_CHECK(fault_event.kind() == event_kind::fault_decision);
    BOOST_CHECK(fault_event.severity() == event_severity::warning);
    BOOST_CHECK_EQUAL(fault_event.sequence(), 2U);
    BOOST_CHECK_EQUAL(fault_event.shard().value(), 0U);
    BOOST_CHECK_EQUAL(
      fault_event.monotonic().nanoseconds(),
      std::numeric_limits<std::uint64_t>::max());
    BOOST_CHECK_EQUAL(
      fault_event.wall().unix_nanoseconds(),
      std::numeric_limits<std::int64_t>::min());
    BOOST_CHECK(
      fault_event.workload() == kwaque::resource::workload_class::maintenance);
    BOOST_REQUIRE_EQUAL(fault_event.fields().size(), 8U);
    BOOST_CHECK(fault_event.fields()[0].value.as_text() == "applied");
    BOOST_CHECK(fault_event.fields()[1].value.as_text() == "fault_evaluate");
    BOOST_CHECK(fault_event.fields()[2].value.as_text() == "fault_injected");
    BOOST_CHECK(
      fault_event.fields()[3].value.as_unsigned()
      == std::numeric_limits<std::uint64_t>::max());
    BOOST_REQUIRE(fault_event.fields()[4].value.as_stable_id().has_value());
    BOOST_CHECK_EQUAL(
      fault_event.fields()[4].value.as_stable_id()->value(),
      std::numeric_limits<std::uint64_t>::max());
    BOOST_CHECK(
      fault_event.fields()[5].value.as_unsigned()
      == std::numeric_limits<std::uint64_t>::max());
    BOOST_CHECK(
      fault_event.fields()[6].value.as_signed()
      == std::numeric_limits<std::int64_t>::min());
    BOOST_CHECK(fault_event.fields()[7].value.as_boolean() == true);
    co_return;
}

SEASTAR_TEST_CASE(event_log_is_reserved_bounded_and_canonical) {
    BOOST_CHECK(!event_log_limits::make(
                   event_log_limit_values{
                     .entries = 0,
                     .encoded_bytes = canonical_event_log_header_encoded_size})
                   .has_value());
    BOOST_CHECK(
      event_log_limits::make(
        event_log_limit_values{
          .entries = event_log_limits::entries_absolute,
          .encoded_bytes = event_log_limits::encoded_bytes_absolute})
        .has_value());
    BOOST_CHECK(!event_log_limits::make(
                   event_log_limit_values{
                     .entries = event_log_limits::entries_absolute + 1U,
                     .encoded_bytes = event_log_limits::encoded_bytes_absolute})
                   .has_value());
    BOOST_CHECK(
      !event_log_limits::make(
         event_log_limit_values{
           .entries = 1,
           .encoded_bytes = canonical_event_log_header_encoded_size - 1U})
         .has_value());

    const auto sink_identity = identity();
    event_log empty{
      sink_identity, limits(1, canonical_event_log_header_encoded_size)};
    const auto empty_encoding = empty.encode();
    BOOST_REQUIRE(empty_encoding.has_value());
    BOOST_CHECK(
      empty_encoding->size() == canonical_event_log_header_encoded_size);
    const auto empty_decoded = event_log::decode(
      *empty_encoding, empty.limits());
    BOOST_REQUIRE(empty_decoded.has_value());
    BOOST_CHECK((*empty_decoded)->identity() == sink_identity);
    BOOST_CHECK((*empty_decoded)->entries().empty());

    const auto request = make_file_request();
    event_log ordered{sink_identity, limits(2, 4'096)};
    const auto first_ordered = make_file_event();
    BOOST_REQUIRE(ordered.append(first_ordered).has_value());
    const auto duplicate_sequence = ordered.append(first_ordered);
    BOOST_REQUIRE(!duplicate_sequence.has_value());
    BOOST_CHECK(
      duplicate_sequence.error().code() == kwaque::errc::invalid_argument);

    auto count_sequence = event_sequence_test_access::make(sink_identity);
    const auto first = stamp(*count_sequence, request);
    const auto second = stamp(*count_sequence, request);
    const auto third = stamp(*count_sequence, request);
    const auto record_bytes = canonical_event_log_record_prefix_size
                              + first.encoded_size();
    event_log count_limited{
      sink_identity,
      limits(2, canonical_event_log_header_encoded_size + 2U * record_bytes)};
    BOOST_REQUIRE(count_limited.append(first).has_value());
    std::size_t append_attempts = 0;
    bool append_succeeded = false;
    seastar::memory::with_allocation_failures([&] {
        ++append_attempts;
        append_succeeded = count_limited.append(second).has_value();
    });
    BOOST_CHECK(append_succeeded);
    BOOST_CHECK(append_attempts == 1U);
    const auto saturated = count_limited.append(third);
    BOOST_REQUIRE(!saturated.has_value());
    BOOST_CHECK(saturated.error().code() == kwaque::errc::resource_exhausted);
    BOOST_CHECK(count_limited.entries().size() == 2U);

    auto byte_sequence = event_sequence_test_access::make(sink_identity);
    const auto byte_first = stamp(*byte_sequence, request);
    const auto byte_second = stamp(*byte_sequence, request);
    event_log byte_limited{
      sink_identity,
      limits(2, canonical_event_log_header_encoded_size + record_bytes)};
    BOOST_REQUIRE(byte_limited.append(byte_first).has_value());
    const auto byte_saturated = byte_limited.append(byte_second);
    BOOST_REQUIRE(!byte_saturated.has_value());
    BOOST_CHECK(
      byte_saturated.error().code() == kwaque::errc::resource_exhausted);
    BOOST_CHECK(byte_limited.entries().size() == 1U);

    const auto encoded = count_limited.encode();
    BOOST_REQUIRE(encoded.has_value());
    BOOST_CHECK(encoded->size() == count_limited.encoded_bytes());
    const auto flat = encoded->to_vector();
    BOOST_REQUIRE(flat.has_value());
    BOOST_REQUIRE(flat->size() >= canonical_event_log_header_encoded_size);
    BOOST_CHECK((*flat)[0] == 'K');
    BOOST_CHECK((*flat)[1] == 'Q');
    BOOST_CHECK((*flat)[2] == 'E');
    BOOST_CHECK((*flat)[3] == 'L');
    BOOST_CHECK(
      read_little_endian<std::uint32_t>(*flat, 4) == event_schema_version);
    BOOST_CHECK(
      read_little_endian<std::uint64_t>(*flat, 8)
      == sink_identity.epoch.value());
    const auto encoded_digest = std::span{*flat}.subspan(
      16, sink_identity.configuration_digest.size());
    BOOST_CHECK(
      std::equal(
        sink_identity.configuration_digest.begin(),
        sink_identity.configuration_digest.end(),
        encoded_digest.begin()));
    BOOST_CHECK(read_little_endian<std::uint32_t>(*flat, 48) == 2U);
    BOOST_CHECK(
      read_little_endian<std::uint64_t>(*flat, 52)
      == encoded->size() - canonical_event_log_header_encoded_size);

    const auto decoded = event_log::decode(*encoded, count_limited.limits());
    BOOST_REQUIRE(decoded.has_value());
    BOOST_CHECK((*decoded)->identity() == sink_identity);
    BOOST_CHECK((*decoded)->entries().size() == 2U);
    BOOST_CHECK((*decoded)->entries()[0] == first);
    BOOST_CHECK((*decoded)->entries()[1] == second);
    const auto reencoded = (*decoded)->encode();
    BOOST_REQUIRE(reencoded.has_value());
    const auto reencoded_flat = reencoded->to_vector();
    BOOST_REQUIRE(reencoded_flat.has_value());
    BOOST_CHECK(*reencoded_flat == *flat);

    const auto invalid_batch = co_await count_limited.encode_cooperatively(
      kwaque::observability::cooperative_event_log_entries_per_yield_max + 1U);
    BOOST_REQUIRE(!invalid_batch.has_value());
    BOOST_CHECK(invalid_batch.error().code() == kwaque::errc::invalid_argument);

    auto cooperative = co_await count_limited.encode_cooperatively(1);
    BOOST_REQUIRE(cooperative.has_value());
    auto decoded_cooperatively = co_await event_log::decode_cooperatively(
      std::move(*cooperative), count_limited.limits(), 1);
    BOOST_REQUIRE(decoded_cooperatively.has_value());
    BOOST_CHECK((*decoded_cooperatively)->entries().size() == 2U);
    co_return;
}

SEASTAR_TEST_CASE(event_log_decode_rejects_malformed_artifacts) {
    const auto source = make_file_event();
    const auto sink_identity = identity();
    event_log log{sink_identity, limits(2, 4'096)};
    BOOST_REQUIRE(log.append(source).has_value());
    const auto encoded = log.encode();
    BOOST_REQUIRE(encoded.has_value());
    const auto flat = encoded->to_vector();
    BOOST_REQUIRE(flat.has_value());

    const auto rejected = [&](std::vector<std::uint8_t> bytes) {
        auto result = event_log::decode(
          std::span<const std::uint8_t>{bytes}, log.limits());
        BOOST_CHECK(!result.has_value());
    };
    rejected({});
    auto mutation = *flat;
    mutation[0] = 'X';
    rejected(mutation);
    mutation = *flat;
    mutation[4] = 2;
    rejected(mutation);
    mutation = *flat;
    auto epoch_bytes = std::span{mutation}.subspan(8, 8);
    std::fill(epoch_bytes.begin(), epoch_bytes.end(), std::uint8_t{0});
    rejected(mutation);
    mutation = *flat;
    mutation[48] = 2;
    rejected(mutation);
    mutation = *flat;
    mutation[52] = static_cast<std::uint8_t>(mutation[52] + 1U);
    rejected(mutation);
    mutation = *flat;
    mutation[canonical_event_log_header_encoded_size] = 0;
    mutation[canonical_event_log_header_encoded_size + 1U] = 0;
    rejected(mutation);
    mutation = *flat;
    mutation.pop_back();
    rejected(mutation);
    mutation = *flat;
    mutation.push_back(0);
    rejected(mutation);
    co_return;
}

SEASTAR_TEST_CASE(event_log_artifact_underestimated_hint_stays_chunk_bounded) {
    kwaque::observability::event_log_artifact artifact{64};
    const std::array<std::uint8_t, 32> prefix{};
    BOOST_REQUIRE(artifact.append(prefix).has_value());
    const std::vector<std::uint8_t> remaining(
      kwaque::maximum_contiguous_allocation_bytes, std::uint8_t{0x5a});
    BOOST_REQUIRE(artifact.append(remaining).has_value());
    BOOST_CHECK(
      artifact.size()
      == kwaque::maximum_contiguous_allocation_bytes + prefix.size());
    BOOST_REQUIRE_GT(artifact.chunks().size(), 1U);
    for (const auto& chunk : artifact.chunks()) {
        BOOST_CHECK_LE(
          chunk.capacity(), kwaque::maximum_contiguous_allocation_bytes);
        BOOST_CHECK_LE(chunk.size(), chunk.capacity());
    }
    co_return;
}

SEASTAR_TEST_CASE(large_event_logs_require_cooperative_codec_paths) {
    constexpr std::uint32_t entries{1'025};
    const auto request = make_large_fault_request();
    auto sizing_sequence = event_sequence_test_access::make(identity());
    const auto source = stamp(*sizing_sequence, request);
    const auto record_bytes = canonical_event_log_record_prefix_size
                              + source.encoded_size();
    const auto sink_identity = identity();
    event_log log{
      sink_identity,
      limits(
        entries,
        canonical_event_log_header_encoded_size
          + static_cast<std::uint64_t>(entries) * record_bytes)};
    auto log_sequence = event_sequence_test_access::make(sink_identity);
    for (std::uint32_t index = 0; index < entries; ++index) {
        BOOST_REQUIRE(log.append(stamp(*log_sequence, request)).has_value());
    }
    const auto synchronous = log.encode();
    BOOST_REQUIRE(!synchronous.has_value());
    BOOST_CHECK(synchronous.error().code() == kwaque::errc::resource_exhausted);

    auto encoded = co_await log.encode_cooperatively(64);
    BOOST_REQUIRE(encoded.has_value());
    BOOST_CHECK(encoded->chunks().size() > 1U);
    auto decoded = co_await event_log::decode_cooperatively(
      std::move(*encoded), log.limits(), 64);
    BOOST_REQUIRE(decoded.has_value());
    BOOST_CHECK((*decoded)->entries().size() == entries);
    co_return;
}

SEASTAR_TEST_CASE(
  decoded_event_history_allocates_for_content_and_preserves_limits) {
    const auto parser = limits(
      event_log_limits::entries_absolute,
      event_log_limits::encoded_bytes_absolute);
    event_log empty{identity(), limits(1, 4'096)};
    auto artifact = empty.encode();
    BOOST_REQUIRE(artifact.has_value());
    auto decoded = event_log::decode(*artifact, parser);
    BOOST_REQUIRE(decoded.has_value());
    BOOST_CHECK((*decoded)->entries().empty());
    BOOST_CHECK((*decoded)->limits() == parser);
    auto sequence = event_sequence_test_access::make(identity());
    auto value = stamp(*sequence, make_file_request());
    const auto bytes = canonical_event_log_record_prefix_size
                       + value.encoded_size();
    auto reserved = (*decoded)->reserve(1, bytes);
    BOOST_REQUIRE(reserved.has_value());
    BOOST_REQUIRE((*decoded)->append(value, *reserved).has_value());
    auto extended = (*decoded)->encode();
    BOOST_REQUIRE(extended.has_value());
    auto cooperative = co_await event_log::decode_cooperatively(
      std::move(*extended), parser, 1);
    BOOST_REQUIRE(cooperative.has_value());
    BOOST_CHECK_EQUAL((*cooperative)->entries().size(), 1U);
    BOOST_CHECK((*cooperative)->entries()[0] == value);
    auto malformed = artifact->to_vector();
    BOOST_REQUIRE(malformed.has_value());
    // The count prefix cannot claim an entry without any record bytes.
    (*malformed)[48] = 1;
    auto rejected = event_log::decode(*malformed, parser);
    BOOST_REQUIRE(!rejected.has_value());
    BOOST_CHECK(rejected.error().code() == kwaque::errc::malformed_data);
}

SEASTAR_TEST_CASE(
  cooperative_event_artifact_comparison_handles_chunk_boundaries) {
    kwaque::observability::event_log_artifact left;
    kwaque::observability::event_log_artifact equal;
    kwaque::observability::event_log_artifact different;
    std::array<std::uint8_t, 4'096> bytes{};
    for (std::size_t index = 0; index < 65; ++index) {
        bytes.fill(static_cast<std::uint8_t>(index));
        BOOST_REQUIRE(left.append(bytes).has_value());
        BOOST_REQUIRE(equal.append(bytes).has_value());
        if (index == 64) {
            bytes.back() ^= 1U;
        }
        BOOST_REQUIRE(different.append(bytes).has_value());
    }
    const auto same = co_await left.equals_cooperatively(equal);
    const auto changed = co_await left.equals_cooperatively(different);
    BOOST_CHECK(same);
    BOOST_CHECK(!changed);
    BOOST_REQUIRE(equal.push_back(0).has_value());
    const auto longer = co_await left.equals_cooperatively(equal);
    BOOST_CHECK(!longer);
}

SEASTAR_TEST_CASE(
  cooperative_event_encoding_keeps_a_prefix_during_live_append) {
    constexpr std::uint32_t count = 1'025;
    event_log log{identity(), limits(count + 1U, 1'048'576)};
    auto sequence = event_sequence_test_access::make(identity());
    const auto request = make_file_request();
    for (std::uint32_t index = 0; index < count; ++index) {
        BOOST_REQUIRE(log.append(stamp(*sequence, request)).has_value());
    }
    const auto prefix_bytes = log.encoded_bytes();
    require_pending_preemption();
    bool appended = false;
    auto observer = seastar::yield().then([&] {
        BOOST_REQUIRE(log.append(stamp(*sequence, request)).has_value());
        appended = true;
    });
    auto encoding = log.encode_cooperatively(1);
    co_await std::move(observer);
    BOOST_REQUIRE(appended);
    auto encoded = co_await std::move(encoding);
    BOOST_REQUIRE(encoded.has_value());
    BOOST_CHECK_EQUAL(encoded->size(), prefix_bytes);
    auto decoded = co_await event_log::decode_cooperatively(
      std::move(*encoded), log.limits());
    BOOST_REQUIRE(decoded.has_value());
    BOOST_CHECK_EQUAL((*decoded)->entries().size(), count);
    BOOST_CHECK_EQUAL(log.entries().size(), count + 1U);
    auto final = co_await log.encode_cooperatively();
    BOOST_REQUIRE(final.has_value());
    BOOST_CHECK_EQUAL(final->size(), log.encoded_bytes());
}

SEASTAR_TEST_CASE(
  cooperative_event_decoding_yields_while_growing_validated_history) {
    constexpr std::uint32_t count = 1'025;
    event_log log{identity(), limits(count, 1'048'576)};
    auto sequence = event_sequence_test_access::make(identity());
    for (std::uint32_t index = 0; index < count; ++index) {
        BOOST_REQUIRE(
          log.append(stamp(*sequence, make_file_request())).has_value());
    }
    auto encoded = co_await log.encode_cooperatively();
    BOOST_REQUIRE(encoded.has_value());
    const auto parser = limits(
      event_log_limits::entries_absolute,
      event_log_limits::encoded_bytes_absolute);
    require_pending_preemption();
    bool observed = false;
    auto observer = seastar::yield().then([&] { observed = true; });
    auto decoding = event_log::decode_cooperatively(
      std::move(*encoded), parser, 128);
    BOOST_CHECK(!decoding.available());
    co_await std::move(observer);
    BOOST_CHECK(observed);
    auto decoded = co_await std::move(decoding);
    BOOST_REQUIRE(decoded.has_value());
    BOOST_CHECK_EQUAL((*decoded)->entries().size(), count);
    BOOST_CHECK((*decoded)->entries()[count - 1U] == log.entries()[count - 1U]);
}

namespace {

event_object_id object_id(std::uint8_t first) {
    event_object_id::octets_type octets{};
    for (std::size_t index = 0; index < octets.size(); ++index) {
        octets[index] = static_cast<std::uint8_t>(first + index);
    }
    auto made = event_object_id::make(octets);
    BOOST_REQUIRE(made.has_value());
    return *made;
}

event_request make_readiness_request() {
    const std::array fields{
      event_field{
        .key = event_field_key::reasons,
        .value = event_field_value::from_unsigned(3)},
      event_field{
        .key = event_field_key::state,
        .value = event_field_value::from_text(
          text(event_public_text::state_not_ready))},
    };
    auto made = event_request::make(
      event_request_context{
        .kind = event_kind::readiness_changed,
        .severity = event_severity::warning,
        .monotonic = kwaque::runtime::monotonic_time{UINT64_C(
          0x2122232425262728)},
        .wall = kwaque::runtime::wall_time{7},
        .workload = kwaque::resource::workload_class::maintenance,
      },
      fields);
    BOOST_REQUIRE(made.has_value());
    return *made;
}

event_request make_refusal_request(std::uint64_t monotonic) {
    const std::array fields{
      event_field{
        .key = event_field_key::range_id,
        .value = event_field_value::from_object_id(object_id(0x20))},
      event_field{
        .key = event_field_key::topic_id,
        .value = event_field_value::from_object_id(object_id(0x10))},
      event_field{
        .key = event_field_key::items,
        .value = event_field_value::from_unsigned(12)},
      event_field{
        .key = event_field_key::bytes,
        .value = event_field_value::from_unsigned(4'096)},
      event_field{
        .key = event_field_key::operation,
        .value = event_field_value::from_text(
          text(event_public_text::operation_forwarded_traffic))},
      event_field{
        .key = event_field_key::outcome,
        .value = event_field_value::from_text(
          text(event_public_text::outcome_stale_route))},
    };
    auto made = event_request::make(
      event_request_context{
        .kind = event_kind::append_refused,
        .severity = event_severity::warning,
        .monotonic = kwaque::runtime::monotonic_time{monotonic},
        .wall = kwaque::runtime::wall_time{8},
        .workload = kwaque::resource::workload_class::foreground_protocol,
      },
      fields);
    BOOST_REQUIRE(made.has_value());
    return *made;
}

} // namespace

SEASTAR_TEST_CASE(event_log_of_readiness_and_refusals_matches_golden_bytes) {
    // Written by an encoder independent of this one, from the format: a
    // readiness change, a refusal, and after five dropped refusals one that
    // carries the count. Object identities are sixteen octets as they are.
    static constexpr std::array<std::uint8_t, 598> expected_bytes{
      0x4b, 0x51, 0x45, 0x4c, 0x01, 0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00,
      0x00, 0x00, 0x00, 0x00, 0x10, 0x11, 0x12, 0x13, 0x14, 0x15, 0x16, 0x17,
      0x18, 0x19, 0x1a, 0x1b, 0x1c, 0x1d, 0x1e, 0x1f, 0x20, 0x21, 0x22, 0x23,
      0x24, 0x25, 0x26, 0x27, 0x28, 0x29, 0x2a, 0x2b, 0x2c, 0x2d, 0x2e, 0x2f,
      0x03, 0x00, 0x00, 0x00, 0x1a, 0x02, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
      0x60, 0x00, 0x01, 0x00, 0x00, 0x00, 0x09, 0x00, 0x11, 0x72, 0x65, 0x61,
      0x64, 0x69, 0x6e, 0x65, 0x73, 0x73, 0x5f, 0x63, 0x68, 0x61, 0x6e, 0x67,
      0x65, 0x64, 0x04, 0x28, 0x27, 0x26, 0x25, 0x24, 0x23, 0x22, 0x21, 0x07,
      0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x07,
      0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x02, 0x01, 0x00, 0x05,
      0x04, 0x09, 0x00, 0x73, 0x74, 0x61, 0x74, 0x65, 0x6e, 0x6f, 0x74, 0x5f,
      0x72, 0x65, 0x61, 0x64, 0x79, 0x12, 0x00, 0x07, 0x02, 0x08, 0x00, 0x72,
      0x65, 0x61, 0x73, 0x6f, 0x6e, 0x73, 0x03, 0x00, 0x00, 0x00, 0x00, 0x00,
      0x00, 0x00, 0xce, 0x00, 0x01, 0x00, 0x00, 0x00, 0x0a, 0x00, 0x0e, 0x61,
      0x70, 0x70, 0x65, 0x6e, 0x64, 0x5f, 0x72, 0x65, 0x66, 0x75, 0x73, 0x65,
      0x64, 0x04, 0x00, 0xf2, 0x05, 0x2a, 0x01, 0x00, 0x00, 0x00, 0x08, 0x00,
      0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x02,
      0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x06, 0x02, 0x00, 0x07, 0x04,
      0x0b, 0x00, 0x6f, 0x75, 0x74, 0x63, 0x6f, 0x6d, 0x65, 0x73, 0x74, 0x61,
      0x6c, 0x65, 0x5f, 0x72, 0x6f, 0x75, 0x74, 0x65, 0x03, 0x00, 0x09, 0x04,
      0x11, 0x00, 0x6f, 0x70, 0x65, 0x72, 0x61, 0x74, 0x69, 0x6f, 0x6e, 0x66,
      0x6f, 0x72, 0x77, 0x61, 0x72, 0x64, 0x65, 0x64, 0x5f, 0x74, 0x72, 0x61,
      0x66, 0x66, 0x69, 0x63, 0x05, 0x00, 0x05, 0x02, 0x08, 0x00, 0x62, 0x79,
      0x74, 0x65, 0x73, 0x00, 0x10, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x06,
      0x00, 0x05, 0x02, 0x08, 0x00, 0x69, 0x74, 0x65, 0x6d, 0x73, 0x0c, 0x00,
      0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x10, 0x00, 0x08, 0x06, 0x10, 0x00,
      0x74, 0x6f, 0x70, 0x69, 0x63, 0x5f, 0x69, 0x64, 0x10, 0x11, 0x12, 0x13,
      0x14, 0x15, 0x16, 0x17, 0x18, 0x19, 0x1a, 0x1b, 0x1c, 0x1d, 0x1e, 0x1f,
      0x11, 0x00, 0x08, 0x06, 0x10, 0x00, 0x72, 0x61, 0x6e, 0x67, 0x65, 0x5f,
      0x69, 0x64, 0x20, 0x21, 0x22, 0x23, 0x24, 0x25, 0x26, 0x27, 0x28, 0x29,
      0x2a, 0x2b, 0x2c, 0x2d, 0x2e, 0x2f, 0xe6, 0x00, 0x01, 0x00, 0x00, 0x00,
      0x0a, 0x00, 0x0e, 0x61, 0x70, 0x70, 0x65, 0x6e, 0x64, 0x5f, 0x72, 0x65,
      0x66, 0x75, 0x73, 0x65, 0x64, 0x04, 0x00, 0xbc, 0xa0, 0x65, 0x01, 0x00,
      0x00, 0x00, 0x08, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
      0x00, 0x00, 0x00, 0x03, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x07,
      0x02, 0x00, 0x07, 0x04, 0x0b, 0x00, 0x6f, 0x75, 0x74, 0x63, 0x6f, 0x6d,
      0x65, 0x73, 0x74, 0x61, 0x6c, 0x65, 0x5f, 0x72, 0x6f, 0x75, 0x74, 0x65,
      0x03, 0x00, 0x09, 0x04, 0x11, 0x00, 0x6f, 0x70, 0x65, 0x72, 0x61, 0x74,
      0x69, 0x6f, 0x6e, 0x66, 0x6f, 0x72, 0x77, 0x61, 0x72, 0x64, 0x65, 0x64,
      0x5f, 0x74, 0x72, 0x61, 0x66, 0x66, 0x69, 0x63, 0x05, 0x00, 0x05, 0x02,
      0x08, 0x00, 0x62, 0x79, 0x74, 0x65, 0x73, 0x00, 0x10, 0x00, 0x00, 0x00,
      0x00, 0x00, 0x00, 0x06, 0x00, 0x05, 0x02, 0x08, 0x00, 0x69, 0x74, 0x65,
      0x6d, 0x73, 0x0c, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x0f, 0x00,
      0x0a, 0x02, 0x08, 0x00, 0x73, 0x75, 0x70, 0x70, 0x72, 0x65, 0x73, 0x73,
      0x65, 0x64, 0x05, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x10, 0x00,
      0x08, 0x06, 0x10, 0x00, 0x74, 0x6f, 0x70, 0x69, 0x63, 0x5f, 0x69, 0x64,
      0x10, 0x11, 0x12, 0x13, 0x14, 0x15, 0x16, 0x17, 0x18, 0x19, 0x1a, 0x1b,
      0x1c, 0x1d, 0x1e, 0x1f, 0x11, 0x00, 0x08, 0x06, 0x10, 0x00, 0x72, 0x61,
      0x6e, 0x67, 0x65, 0x5f, 0x69, 0x64, 0x20, 0x21, 0x22, 0x23, 0x24, 0x25,
      0x26, 0x27, 0x28, 0x29, 0x2a, 0x2b, 0x2c, 0x2d, 0x2e, 0x2f,
    };
    constexpr std::uint64_t second = 1'000'000'000;
    const auto sink_identity = identity();
    const auto fixture_limits = limits(3, expected_bytes.size());
    event_log source{sink_identity, fixture_limits};
    auto sequence = event_sequence_test_access::make(sink_identity);
    BOOST_REQUIRE(
      source.append(stamp(*sequence, make_readiness_request())).has_value());
    const auto admit = [&](std::uint64_t at) {
        auto prepared = event_sequence_test_access::prepare_bounded(
          *sequence, make_refusal_request(at));
        BOOST_REQUIRE(prepared.has_value());
        if (!*prepared) {
            return false;
        }
        BOOST_REQUIRE(source.append((*prepared)->value()).has_value());
        (*prepared)->commit();
        return true;
    };
    BOOST_CHECK(admit(5 * second));
    for (int dropped = 0; dropped < 5; ++dropped) {
        BOOST_CHECK(!admit(5 * second + 1'000U));
    }
    BOOST_CHECK(admit(6 * second));
    BOOST_CHECK_EQUAL(sequence->suppressed_total(), 5U);

    const auto encoded = source.encode();
    BOOST_REQUIRE(encoded.has_value());
    BOOST_REQUIRE_EQUAL(encoded->size(), expected_bytes.size());
    std::array<std::uint8_t, expected_bytes.size()> actual_bytes{};
    BOOST_REQUIRE(encoded->copy_to(0, actual_bytes));
    BOOST_CHECK(actual_bytes == expected_bytes);

    const auto decoded = event_log::decode(
      std::span<const std::uint8_t>{expected_bytes}, fixture_limits);
    BOOST_REQUIRE(decoded.has_value());
    BOOST_REQUIRE_EQUAL((*decoded)->entries().size(), 3U);
    const auto& carried = (*decoded)->entries()[2];
    BOOST_CHECK_EQUAL(carried.sequence(), 3U);
    BOOST_REQUIRE_EQUAL(carried.fields().size(), 7U);
    BOOST_CHECK(carried.fields()[4].key == event_field_key::suppressed);
    BOOST_CHECK(carried.fields()[4].value.as_unsigned() == 5U);
    BOOST_CHECK(carried.fields()[5].value.as_object_id() == object_id(0x10));
    BOOST_CHECK(carried.fields()[6].value.as_object_id() == object_id(0x20));
    BOOST_CHECK((*decoded)->entries()[0] == source.entries()[0]);
    BOOST_CHECK((*decoded)->entries()[2] == source.entries()[2]);
    co_return;
}

// A storage device's state change carries every field its kind allows: its
// state and its cause as closed texts and the device's configured index.
// Written by an encoder independent of this one, from the format.
SEASTAR_TEST_CASE(event_log_of_a_device_state_change_matches_golden_bytes) {
    static constexpr std::array<std::uint8_t, 172> expected_bytes{
      0x4b, 0x51, 0x45, 0x4c, 0x01, 0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00,
      0x00, 0x00, 0x00, 0x00, 0x10, 0x11, 0x12, 0x13, 0x14, 0x15, 0x16, 0x17,
      0x18, 0x19, 0x1a, 0x1b, 0x1c, 0x1d, 0x1e, 0x1f, 0x20, 0x21, 0x22, 0x23,
      0x24, 0x25, 0x26, 0x27, 0x28, 0x29, 0x2a, 0x2b, 0x2c, 0x2d, 0x2e, 0x2f,
      0x01, 0x00, 0x00, 0x00, 0x70, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
      0x6e, 0x00, 0x01, 0x00, 0x00, 0x00, 0x0b, 0x00, 0x14, 0x64, 0x65, 0x76,
      0x69, 0x63, 0x65, 0x5f, 0x73, 0x74, 0x61, 0x74, 0x65, 0x5f, 0x63, 0x68,
      0x61, 0x6e, 0x67, 0x65, 0x64, 0x04, 0x28, 0x27, 0x26, 0x25, 0x24, 0x23,
      0x22, 0x21, 0x07, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
      0x00, 0x00, 0x07, 0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x03,
      0x01, 0x00, 0x05, 0x04, 0x04, 0x00, 0x73, 0x74, 0x61, 0x74, 0x65, 0x66,
      0x75, 0x6c, 0x6c, 0x04, 0x00, 0x06, 0x04, 0x05, 0x00, 0x72, 0x65, 0x61,
      0x73, 0x6f, 0x6e, 0x71, 0x75, 0x6f, 0x74, 0x61, 0x13, 0x00, 0x06, 0x02,
      0x08, 0x00, 0x64, 0x65, 0x76, 0x69, 0x63, 0x65, 0x03, 0x00, 0x00, 0x00,
      0x00, 0x00, 0x00, 0x00,
    };
    const std::array fields{
      event_field{
        .key = event_field_key::device,
        .value = event_field_value::from_unsigned(3)},
      event_field{
        .key = event_field_key::reason,
        .value = event_field_value::from_text(
          text(event_public_text::reason_quota))},
      event_field{
        .key = event_field_key::state,
        .value = event_field_value::from_text(
          text(event_public_text::state_full))},
    };
    auto request = event_request::make(
      event_request_context{
        .kind = event_kind::device_state_changed,
        .severity = event_severity::warning,
        .monotonic = kwaque::runtime::monotonic_time{UINT64_C(
          0x2122232425262728)},
        .wall = kwaque::runtime::wall_time{7},
        .workload = kwaque::resource::workload_class::maintenance,
      },
      fields);
    BOOST_REQUIRE(request.has_value());
    const auto sink_identity = identity();
    const auto fixture_limits = limits(1, expected_bytes.size());
    event_log source{sink_identity, fixture_limits};
    auto sequence = event_sequence_test_access::make(sink_identity);
    BOOST_REQUIRE(source.append(stamp(*sequence, *request)).has_value());
    const auto encoded = source.encode();
    BOOST_REQUIRE(encoded.has_value());
    BOOST_REQUIRE_EQUAL(encoded->size(), expected_bytes.size());
    std::array<std::uint8_t, expected_bytes.size()> actual_bytes{};
    BOOST_REQUIRE(encoded->copy_to(0, actual_bytes));
    BOOST_CHECK(actual_bytes == expected_bytes);
    const auto decoded = event_log::decode(
      std::span<const std::uint8_t>{expected_bytes}, fixture_limits);
    BOOST_REQUIRE(decoded.has_value());
    BOOST_REQUIRE_EQUAL((*decoded)->entries().size(), 1U);
    BOOST_CHECK((*decoded)->entries()[0] == source.entries()[0]);
    co_return;
}

// A sequence writes a suppressed count only when it dropped something.
SEASTAR_TEST_CASE(a_suppressed_count_decodes_only_when_it_is_not_zero) {
    constexpr std::uint64_t second = 1'000'000'000;
    auto sequence = event_sequence_test_access::make(identity());
    const auto take = [&](std::uint64_t at) {
        auto prepared = event_sequence_test_access::prepare_bounded(
          *sequence, make_refusal_request(at));
        BOOST_REQUIRE(prepared.has_value());
        return std::move(*prepared);
    };
    take(0)->commit();
    BOOST_REQUIRE(!take(1).has_value());
    auto carrying = take(second);
    BOOST_REQUIRE(carrying.has_value());
    const auto value = carrying->value();
    carrying->commit();
    const auto encoded = encode_event(value);
    BOOST_REQUIRE(encoded.has_value());
    const auto bytes = encoded->bytes();
    const std::vector<std::uint8_t> original(bytes.begin(), bytes.end());
    BOOST_REQUIRE(decode_event(original).has_value());

    std::size_t offset = 0;
    for (; offset + 3U < original.size(); ++offset) {
        if (
          original[offset]
            == static_cast<std::uint8_t>(event_field_key::suppressed)
          && original[offset + 1U] == 0
          && original[offset + 3U]
               == static_cast<std::uint8_t>(
                 event_field_type::unsigned_integer)) {
            break;
        }
    }
    BOOST_REQUIRE(offset + 3U < original.size());
    const auto payload = offset + 6U + std::string_view{"suppressed"}.size();
    BOOST_REQUIRE_EQUAL(original[payload], 1U);
    auto zero = original;
    zero[payload] = 0;
    BOOST_CHECK(!decode_event(zero).has_value());
    co_return;
}

SEASTAR_TEST_CASE(object_identities_decode_only_as_sixteen_nonzero_octets) {
    auto sequence = event_sequence_test_access::make(identity());
    auto prepared = event_sequence_test_access::prepare_bounded(
      *sequence, make_refusal_request(1));
    BOOST_REQUIRE(prepared.has_value() && prepared->has_value());
    const auto value = (*prepared)->value();
    (*prepared)->commit();
    const auto encoded = encode_event(value);
    BOOST_REQUIRE(encoded.has_value());
    const auto bytes = encoded->bytes();
    const std::vector<std::uint8_t> original(bytes.begin(), bytes.end());
    BOOST_REQUIRE(decode_event(original).has_value());

    std::size_t offset = 0;
    for (; offset + 1U < original.size(); ++offset) {
        if (
          original[offset]
            == static_cast<std::uint8_t>(event_field_key::topic_id)
          && original[offset + 1U] == 0
          && original[offset + 3U]
               == static_cast<std::uint8_t>(event_field_type::object_id)) {
            break;
        }
    }
    BOOST_REQUIRE(offset + 1U < original.size());
    const auto payload = offset + 6U + std::string_view{"topic_id"}.size();

    auto nil = original;
    for (std::size_t index = 0; index < 16; ++index) {
        nil[payload + index] = 0;
    }
    BOOST_CHECK(!decode_event(nil).has_value());

    for (const std::uint8_t size : {std::uint8_t{15}, std::uint8_t{17}}) {
        auto resized = original;
        resized[offset + 4U] = size;
        BOOST_CHECK(!decode_event(resized).has_value());
    }
    co_return;
}
