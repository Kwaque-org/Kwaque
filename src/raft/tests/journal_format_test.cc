#include "src/base/error.h"
#include "src/base/units.h"
#include "src/bytes/fragmented_buffer.h"
#include "src/codec/cooperative.h"
#include "src/codec/limits.h"
#include "src/raft/journal_format.h"
#include "src/raft/tests/journal_fixture.h"
#include "src/runtime/file_position.h"

#include <seastar/core/abort_source.hh>

#include <gtest/gtest.h>

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <variant>
#include <vector>

namespace kwaque::raft {
namespace {
using namespace testing;
using bytes::fragmented_buffer_parser;

constexpr std::size_t header = journal_record_overhead.value();
constexpr std::size_t kind_at = 32, flags_at = 34, shard_at = 36, file_at = 40,
                      position_at = 56, certified_at = 64, payload_at = 72,
                      padding_at = 76, chain_at = 80;

struct account final {
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
};

journal_expectation expect(
  journal_incarnation_id file,
  std::uint64_t position,
  std::uint64_t unit = 4096,
  std::uint32_t shard = 0) {
    return {
      .owner = owner(shard),
      .file = file,
      .alignment = alignment(unit),
      .position = runtime::file_position{position},
      .group = std::nullopt};
}
codec::result<decoded_journal_record> decode(
  const std::string& wire,
  const journal_expectation& expected,
  std::size_t width = 4096,
  codec::input_boundary boundary = codec::input_boundary::complete) {
    account account;
    fragmented_buffer_parser input{buffer(wire, width)};
    auto decoded = decode_journal_record(
                     input,
                     expected,
                     reserve(input, account.work),
                     account.work,
                     {},
                     boundary)
                     .get();
    EXPECT_EQ(
      input.bytes_consumed().value(), decoded ? wire.size() : std::size_t{0});
    return decoded;
}
errc refusal(const std::string& wire, const journal_expectation& expected) {
    const auto decoded = decode(wire, expected);
    return decoded ? errc::success : decoded.error().code();
}
std::string encoded(
  const journal_fixed_record& record,
  const journal_file_context& file,
  std::uint64_t position,
  journal_stamps stamps) {
    bytes::fragmented_buffer_builder out;
    append_journal_record(
      out,
      record,
      file,
      runtime::file_position{position},
      stamps,
      codec::limits::defaults())
      .value();
    return flat(out.finish().value());
}
errc encode_refusal(
  const journal_fixed_record& record,
  std::uint64_t position = 4096,
  journal_stamps stamps = stamped(true, 0),
  const journal_file_context& file = file_context()) {
    bytes::fragmented_buffer_builder out;
    const auto done = append_journal_record(
      out,
      record,
      file,
      runtime::file_position{position},
      stamps,
      codec::limits::defaults());
    EXPECT_TRUE(done || out.empty());
    return done ? errc::success : done.error().code();
}

struct owned_entries final {
    std::vector<std::unique_ptr<bytes::fragmented_buffer>> data;
    std::vector<journal_entry_view> views;
    void add(
      log_term term,
      entry_kind kind,
      const std::string& bytes,
      std::size_t width = 4096) {
        data.push_back(
          std::make_unique<bytes::fragmented_buffer>(
            bytes.empty() ? bytes::fragmented_buffer{} : buffer(bytes, width)));
        views.push_back({term, kind, data.back().get()});
    }
};
owned_entries views_of(
  const std::string& wire, const std::vector<journal_entry_head>& heads) {
    owned_entries entries;
    const auto data = entry_data(wire, heads);
    for (std::size_t i = 0; i != heads.size(); ++i)
        entries.add(heads[i].term, heads[i].kind, data[i], 7);
    return entries;
}
codec::result<std::pair<std::string, entry_chain>> encode_entries(
  const owned_entries& entries,
  std::uint64_t first,
  entry_chain before,
  std::uint64_t position,
  journal_stamps stamps,
  const journal_file_context& file = file_context()) {
    account account;
    bytes::fragmented_buffer_builder out;
    const auto chain = append_journal_entries(
                         out,
                         vnode_zero,
                         log_index{first},
                         before,
                         entries.views,
                         file,
                         runtime::file_position{position},
                         stamps,
                         account.work)
                         .get();
    if (!chain) {
        EXPECT_TRUE(out.empty());
        return codec::failure(chain.error());
    }
    return std::pair{flat(out.finish().value()), *chain};
}

TEST(JournalFormatTest, EachRecordIsItsStatedBytes) {
    for (const auto& test : placed_records()) {
        SCOPED_TRACE(test.name);
        const auto wire = fixture(test.name);
        const auto file = file_context(test.file);
        EXPECT_EQ(encoded(test.value, file, test.position, test.stamps), wire);
        EXPECT_EQ(
          journal_record_bytes(
            test.value,
            file,
            runtime::file_position{test.position},
            test.stamps.ends_write)
            .value()
            .value(),
          wire.size());
        for (const std::size_t width : {7U, 67U, 4096U}) {
            const auto decoded = decode(
              wire, expect(test.file, test.position), width);
            ASSERT_TRUE(decoded.has_value());
            EXPECT_EQ(decoded->file, test.file);
            EXPECT_EQ(decoded->stamps, test.stamps);
            EXPECT_EQ(decoded->extent.begin().value(), test.position);
            EXPECT_EQ(
              decoded->extent.end().value(), test.position + wire.size());
            std::visit(
              [&]<typename T>(const T& value) {
                  if constexpr (
                    std::constructible_from<journal_fixed_record, T>)
                      EXPECT_TRUE(journal_fixed_record{value} == test.value);
                  else
                      ADD_FAILURE() << "entries";
              },
              decoded->value);
        }
    }
}

TEST(JournalFormatTest, EntriesAreTheirStatedBytesAndChain) {
    for (const auto& test : placed_entry_records()) {
        SCOPED_TRACE(test.name);
        const auto wire = fixture(test.name);
        const auto entries = views_of(wire, test.heads);
        const auto made = encode_entries(
          entries, test.first, test.before, test.position, test.stamps);
        ASSERT_TRUE(made.has_value());
        EXPECT_EQ(made->first, wire);
        EXPECT_EQ(made->second, test.after);
        EXPECT_EQ(
          journal_entries_bytes(
            entries.views,
            file_context(),
            runtime::file_position{test.position},
            true)
            .value()
            .value(),
          wire.size());

        const auto data = entry_data(wire, test.heads);
        for (const std::size_t width : {7U, 67U, 4096U}) {
            auto decoded = decode(
              wire, expect(first_file(), test.position), width);
            ASSERT_TRUE(decoded.has_value());
            auto& value = std::get<journal_entries>(decoded->value);
            EXPECT_EQ(value.group(), vnode_zero);
            EXPECT_EQ(value.first_index().value(), test.first);
            EXPECT_EQ(
              value.last_index().value(), test.first + test.heads.size() - 1);
            EXPECT_EQ(value.chain(), test.after);
            ASSERT_EQ(value.entries().size(), test.heads.size());
            for (std::size_t i = 0; i != data.size(); ++i) {
                const auto& place = value.entries()[i];
                EXPECT_EQ(place.head, test.heads[i]);
                EXPECT_EQ(flat(value.data(place).value()), data[i]);
            }
            // The chain can be taken up at any entry of the record.
            account account;
            auto chain = test.before;
            for (std::size_t i = 0; i != data.size(); ++i) {
                EXPECT_EQ(
                  fold_journal_entries(
                    value, i, data.size() - i, chain, account.work)
                    .get()
                    .value(),
                  test.after);
                owned_entries one;
                one.add(test.heads[i].term, test.heads[i].kind, data[i]);
                chain = encode_entries(
                          one, test.first + i, chain, 4096, stamped(true, 0))
                          ->second;
                // Or left there, for a record that replaces what follows.
                EXPECT_EQ(
                  fold_journal_entries(
                    value, 0, i + 1, test.before, account.work)
                    .get()
                    .value(),
                  chain);
            }
            EXPECT_EQ(chain, test.after);
            EXPECT_EQ(
              fold_journal_entries(value, data.size(), 0, chain, account.work)
                .get()
                .value(),
              chain);
            EXPECT_EQ(
              fold_journal_entries(value, 1, data.size(), chain, account.work)
                .get()
                .error()
                .code(),
              errc::invalid_argument);
        }
    }
}

// A file's second write begins where its first ended, and one write holds
// several records.
TEST(JournalFormatTest, OneWriteHoldsItsRecordsOneAfterAnother) {
    const auto records = placed_records();
    const auto& next = records[5];
    const auto& summary = records[6];
    bytes::fragmented_buffer_builder out;
    const auto digest = append_journal_file_header(
      out,
      std::get<journal_file_header>(next.value),
      file_context(next.file),
      runtime::file_position{0},
      next.stamps,
      codec::limits::defaults());
    ASSERT_TRUE(digest.has_value());
    // What the predecessor's seal names it by.
    EXPECT_EQ(
      *digest, std::get<journal_seal>(records[4].value).successor_header);
    append_journal_record(
      out,
      summary.value,
      file_context(summary.file),
      runtime::file_position{out.size().value()},
      summary.stamps,
      codec::limits::defaults())
      .value();
    const auto write = flat(out.finish().value());
    EXPECT_EQ(write, fixture(next.name) + fixture(summary.name));
    EXPECT_EQ(write.size() % 4096, 0U);

    account account;
    fragmented_buffer_parser input{buffer(write, 67)};
    const auto memory = reserve(input, account.work);
    auto expected = expect(second_file(), 0);
    expected.file.reset();
    const auto first
      = decode_journal_record(input, expected, memory, account.work).get();
    ASSERT_TRUE(first.has_value());
    EXPECT_EQ(first->file, second_file());
    EXPECT_FALSE(first->stamps.ends_write);
    const auto second = decode_journal_record(
                          input,
                          expect(first->file, first->extent.end().value()),
                          memory,
                          account.work,
                          {.origin = 0})
                          .get();
    ASSERT_TRUE(second.has_value());
    EXPECT_TRUE(second->stamps.ends_write);
    EXPECT_TRUE(input.at_end());

    // A digest takes the padding in.
    bytes::fragmented_buffer_builder alone;
    const auto padded = append_journal_file_header(
      alone,
      std::get<journal_file_header>(records[0].value),
      file_context(),
      runtime::file_position{0},
      records[0].stamps,
      codec::limits::defaults());
    ASSERT_TRUE(padded.has_value());
    EXPECT_EQ(
      *padded, std::get<journal_file_header>(next.value).predecessor->header);
}

TEST(JournalFormatTest, EveryFlippedBitIsRefused) {
    auto names
      = std::vector<std::pair<std::string_view, journal_expectation>>{};
    for (const auto& test : placed_records())
        names.emplace_back(test.name, expect(test.file, test.position));
    for (const auto& test : placed_entry_records())
        names.emplace_back(test.name, expect(first_file(), test.position));
    for (const auto& [name, expected] : names) {
        SCOPED_TRACE(name);
        auto wire = fixture(name);
        for (std::size_t at = 0; at < wire.size(); ++at) {
            // Every bit of what is not padding, and one of each byte of it.
            for (unsigned bit = 0; bit != (at < 512 ? 8U : 1U); ++bit) {
                const auto flip = static_cast<char>(1U << bit);
                wire[at] ^= flip;
                EXPECT_NE(refusal(wire, expected), errc::success) << at;
                wire[at] ^= flip;
            }
        }
    }
}

struct changed_field final {
    std::string_view name;
    std::size_t at;
    std::uint64_t value;
    std::size_t width;
    errc reason;
};
journal_expectation expectation_of(std::string_view name) {
    for (const auto& test : placed_records())
        if (test.name == name) return expect(test.file, test.position);
    for (const auto& test : placed_entry_records())
        if (test.name == name) return expect(first_file(), test.position);
    throw std::invalid_argument("no such fixture");
}
void refuses(std::span<const changed_field> cases) {
    for (const auto& test : cases) {
        SCOPED_TRACE(test.name);
        auto wire = fixture(test.name);
        storage::testing::put(wire, test.at, test.value, test.width);
        repair(wire);
        EXPECT_EQ(refusal(wire, expectation_of(test.name)), test.reason)
          << test.at << " = " << test.value;
    }
}

TEST(JournalFormatTest, CommonHeaderBoundsAreRefused) {
    const std::string_view name = "journal_hard_state_no_vote";
    const std::vector<changed_field> cases{
      {name, kind_at, 0, 2, errc::malformed_data},
      {name, kind_at, 11, 2, errc::unsupported_format},
      {name, kind_at, 65535, 2, errc::unsupported_format},
      // Of another kind, and so of another size.
      {name, kind_at, 7, 2, errc::malformed_data},
      {"journal_compact", kind_at, 5, 2, errc::malformed_data},
      {name, flags_at, 0, 2, errc::malformed_data},
      {name, flags_at, 3, 2, errc::malformed_data},
      {name, flags_at, 0x8001, 2, errc::malformed_data},
      // Nothing certifies past itself, or in the middle of a unit.
      {name, certified_at, 8192, 8, errc::malformed_data},
      {name, certified_at, 512, 8, errc::malformed_data},
      {name, payload_at, 64, 4, errc::malformed_data},
      {name, payload_at, 80, 4, errc::malformed_data},
      {name, payload_at, (1U << 20U) + 1U, 4, errc::malformed_data},
      {name, padding_at, 3904, 4, errc::malformed_data},
      {name, padding_at, 0, 4, errc::malformed_data},
      // Only records of a group's log state a chain.
      {name, chain_at, 1, 8, errc::malformed_data},
      {name, chain_at + 16, 1, 8, errc::malformed_data},
      {name, chain_at + 31, 1, 1, errc::malformed_data},
      {"journal_compact", chain_at + 16, 1, 1, errc::malformed_data},
      {"journal_file_header", chain_at, 1, 1, errc::malformed_data},
      {"journal_sealed", chain_at, 1, 1, errc::malformed_data},
      {"journal_footer", chain_at, 1, 1, errc::malformed_data},
      // A record of the middle of a write pads nothing.
      {"journal_hard_state", padding_at, 8, 4, errc::malformed_data},
      {"journal_hard_state", flags_at, 1, 2, errc::malformed_data}};
    refuses(cases);

    // No file.
    auto wire = fixture(name);
    std::fill_n(wire.begin() + file_at, 16, '\0');
    repair(wire);
    EXPECT_EQ(refusal(wire, expectation_of(name)), errc::malformed_data);
    // A chain where one must stand.
    for (const auto* of :
         {"journal_compact",
          "journal_snapshot_marker",
          "journal_entries_create"}) {
        wire = fixture(of);
        std::fill_n(wire.begin() + chain_at, 16, '\0');
        repair(wire);
        EXPECT_EQ(refusal(wire, expectation_of(of)), errc::malformed_data)
          << of;
    }
}

TEST(JournalFormatTest, PayloadBoundsAreRefused) {
    constexpr auto top = std::numeric_limits<std::uint64_t>::max();
    constexpr auto malformed = errc::malformed_data;
    constexpr auto unsupported = errc::unsupported_format;
    const std::vector<changed_field> cases{
      // file_header
      {"journal_file_header", header + 48, 0, 8, malformed},
      {"journal_file_header", header + 48, 2, 8, malformed},
      {"journal_file_header", header + 56, 0, 4, malformed},
      {"journal_file_header", header + 56, 4095, 4, malformed},
      {"journal_file_header", header + 56, 131072, 4, malformed},
      {"journal_file_header", header + 60, 1, 1, malformed},
      {"journal_file_header", header + 63, 1, 1, malformed},
      {"journal_file_header", header + 64, 0, 8, malformed},
      {"journal_file_header", header + 64, 4097, 8, malformed},
      {"journal_file_header", header + 72, 1, 1, malformed},
      {"journal_file_header", header + 88, 4096, 8, malformed},
      {"journal_file_header", header + 96, 0, 8, malformed},
      {"journal_file_header", header + 104, 1, 1, malformed},
      {"journal_file_header", header + 120, 1, 1, malformed},
      {"journal_next_file_header", header + 48, 1, 8, malformed},
      {"journal_next_file_header", header + 88, 0, 8, malformed},
      {"journal_next_file_header", header + 88, 20481, 8, malformed},
      {"journal_group_summary", certified_at, 0, 8, errc::success},
      // group
      {"journal_compact", header, 0, 2, malformed},
      {"journal_compact", header, 3, 2, unsupported},
      {"journal_compact", header + 2, 1, 1, malformed},
      {"journal_compact", header + 3, 1, 1, malformed},
      {"journal_compact", header + 4, 4096, 4, malformed},
      {"journal_entries_create", header, 0, 2, malformed},
      {"journal_entries_create", header, 3, 2, unsupported},
      // hard_state
      {"journal_hard_state", header + 8, 0, 8, malformed},
      {"journal_hard_state_no_vote", header + 16, 1, 1, malformed},
      // compact, clean's twin and the seal
      {"journal_compact", header + 8, 0, 8, malformed},
      {"journal_compact", header + 16, 0, 8, malformed},
      {"journal_sealed", header, 1, 8, malformed},
      {"journal_sealed", header + 24, 1, 1, malformed},
      {"journal_sealed", header + 39, 1, 1, malformed},
      {"journal_footer", header, 0, 8, malformed},
      // snapshot_marker: its reference, kind and configuration
      {"journal_snapshot_marker", header + 8, 0, 8, malformed},
      {"journal_snapshot_marker", header + 16, 0, 8, malformed},
      {"journal_snapshot_marker", header + 24, 0, 4, malformed},
      {"journal_snapshot_marker", header + 24, 1025, 4, malformed},
      {"journal_snapshot_marker", header + 28, 0, 4, malformed},
      {"journal_snapshot_marker", header + 28, 4095, 4, malformed},
      {"journal_snapshot_marker", header + 28, 69632, 4, malformed},
      {"journal_snapshot_marker", header + 32, 20479, 8, malformed},
      {"journal_snapshot_marker", header + 32, 24576, 8, malformed},
      {"journal_snapshot_marker", header + 56, 1, 1, malformed},
      {"journal_snapshot_marker", header + 71, 1, 1, malformed},
      {"journal_snapshot_marker", header + 72, 24577, 8, malformed},
      {"journal_snapshot_marker", header + 72, 20480, 8, malformed},
      {"journal_snapshot_marker", header + 80, 0, 2, malformed},
      {"journal_snapshot_marker", header + 80, 3, 2, unsupported},
      {"journal_snapshot_marker", header + 82, 1, 1, malformed},
      {"journal_snapshot_marker", header + 87, 1, 1, malformed},
      {"journal_snapshot_marker", header + 88, 0, 2, malformed},
      {"journal_snapshot_marker", header + 88, 2, 2, malformed},
      {"journal_snapshot_marker", header + 88, 17, 2, malformed},
      {"journal_snapshot_marker", header + 90, 1, 2, malformed},
      {"journal_snapshot_marker", header + 96, 1, 1, malformed},
      {"journal_snapshot_marker", header + 96, 2, 1, malformed},
      {"journal_snapshot_marker", header + 97, 1, 1, malformed},
      {"journal_snapshot_marker", header + 103, 1, 1, malformed},
      // group_summary
      {"journal_group_summary", header + 8, 0, 8, malformed},
      {"journal_group_summary", header + 48, 7, 8, malformed},
      {"journal_group_summary", header + 48, 5, 8, malformed},
      {"journal_group_summary", header + 72, 0, 8, malformed},
      {"journal_group_summary", header + 72, 8, 8, malformed},
      {"journal_group_summary", header + 80, 5, 8, malformed},
      {"journal_group_summary", header + 88, 2, 8, malformed},
      {"journal_group_summary", header + 96, 0, 8, malformed},
      {"journal_group_summary", header + 104, 1, 1, malformed},
      {"journal_group_summary", header + 120, 1, 1, malformed},
      {"journal_group_summary", header + 208, 0, 2, malformed},
      {"journal_group_summary", header + 217, 1, 1, malformed},
      // entries: head, then the first entry's
      {"journal_entries_create", header + 8, 0, 8, malformed},
      {"journal_entries_create", header + 8, top - 2, 8, malformed},
      {"journal_entries_create", header + 16, 0, 4, malformed},
      {"journal_entries_create", header + 16, 3, 4, malformed},
      {"journal_entries_create", header + 16, 5, 4, malformed},
      {"journal_entries_create", header + 16, 1025, 4, malformed},
      {"journal_entries_create", header + 20, 1, 1, malformed},
      {"journal_entries_create", header + 23, 1, 1, malformed},
      {"journal_entries_create", header + 24, 0, 8, malformed},
      // The next entry's term is below it.
      {"journal_entries_create", header + 24, 2, 8, malformed},
      {"journal_entries_create", header + 32, 0, 2, malformed},
      {"journal_entries_create", header + 32, 4, 2, unsupported},
      {"journal_entries_create", header + 34, 1, 1, malformed},
      {"journal_entries_create", header + 35, 1, 1, malformed},
      {"journal_entries_create", header + 36, 39, 4, malformed},
      {"journal_entries_create", header + 36, 65537, 4, malformed},
      {"journal_entries_create", header + 36, 1024, 4, malformed},
      {"journal_entries_create", header + 32, 3, 2, malformed},
      {"journal_entries_bootstrap", header + 36, 47, 4, malformed},
      {"journal_entries_bootstrap", header + 36, 2096, 4, malformed}};
    refuses(cases);

    // The largest last index stands, and the one past it does not.
    auto wire = fixture("journal_entries_create");
    storage::testing::put(wire, header + 8, top - 3, 8);
    repair(wire);
    EXPECT_EQ(
      refusal(wire, expectation_of("journal_entries_create")), errc::success);

    // A nil name is no other store's.
    for (const std::size_t at : {0U, 16U, 32U}) {
        auto nil = fixture("journal_file_header");
        std::fill_n(
          nil.begin() + static_cast<std::ptrdiff_t>(header + at), 16, '\0');
        repair(nil);
        EXPECT_EQ(
          refusal(nil, expectation_of("journal_file_header")), malformed);
    }
    // A marker always names a snapshot.
    auto unnamed = fixture("journal_snapshot_marker");
    std::fill_n(unnamed.begin() + header + 8, 72, '\0');
    repair(unnamed);
    EXPECT_EQ(
      refusal(unnamed, expectation_of("journal_snapshot_marker")), malformed);

    // Neither a key's nil half nor a nil replica.
    for (const std::size_t at : {16U, 32U, 56U}) {
        auto half = fixture("journal_hard_state");
        std::fill_n(
          half.begin() + static_cast<std::ptrdiff_t>(header + at), 16, '\0');
        repair(half);
        EXPECT_EQ(
          refusal(half, expectation_of("journal_hard_state")), malformed)
          << at;
    }
}

// A record that states its own size rightly, whatever it holds.
std::string
framed(journal_record_kind kind, std::string payload, bool chained = false) {
    std::string body(80, '\0');
    const auto bytes = payload.size();
    const auto padding = (4096 - (header + bytes) % 4096) % 4096;
    storage::testing::put(body, 0, static_cast<std::uint16_t>(kind), 2);
    storage::testing::put(body, 2, 1, 2);
    body.replace(8, 16, fixture("journal_compact").substr(file_at, 16));
    storage::testing::put(body, 24, 4096, 8);
    storage::testing::put(body, 40, bytes, 4);
    storage::testing::put(body, 44, padding, 4);
    if (chained) body[48] = '\1';
    body += std::move(payload);
    body.append(padding, '\0');
    return storage::testing::frame(std::move(body), 12);
}
std::string framed_entries(std::uint32_t count, const std::string& entries) {
    std::string payload(24, '\0');
    storage::testing::put(payload, 0, 1, 2);
    storage::testing::put(payload, 8, 1, 8);
    storage::testing::put(payload, 16, count, 4);
    return framed(journal_record_kind::entries, payload + entries, true);
}
std::string no_op_head(std::uint32_t bytes = 0) {
    std::string head(16, '\0');
    storage::testing::put(head, 0, 1, 8);
    storage::testing::put(head, 8, bytes == 0 ? 3 : 1, 2);
    storage::testing::put(head, 12, bytes, 4);
    return head;
}
TEST(JournalFormatTest, APayloadOfAnotherLengthIsRefused) {
    const auto expected = expect(first_file(), 4096);
    constexpr auto malformed = errc::malformed_data;
    std::string hard_state = fixture("journal_hard_state").substr(header, 72);
    EXPECT_EQ(
      refusal(framed(journal_record_kind::hard_state, hard_state), expected),
      errc::success);
    for (const std::size_t bytes : {0U, 8U, 64U, 80U, 2272U}) {
        hard_state.resize(bytes, '\0');
        EXPECT_EQ(
          refusal(
            framed(journal_record_kind::hard_state, hard_state), expected),
          malformed)
          << bytes;
    }
    const auto marker = fixture("journal_snapshot_marker").substr(header, 136);
    EXPECT_EQ(
      refusal(
        framed(journal_record_kind::snapshot_marker, marker, true), expected),
      errc::success);
    for (const std::size_t bytes : {96U, 104U, 128U, 144U, 2160U}) {
        auto changed = marker;
        changed.resize(bytes, '\0');
        EXPECT_EQ(
          refusal(
            framed(journal_record_kind::snapshot_marker, changed, true),
            expected),
          malformed)
          << bytes;
    }
    // A summary with no snapshot has no configuration, nor a word of one.
    const auto fresh = [](std::size_t bytes, std::uint8_t leaves) {
        std::string payload(224, '\0');
        storage::testing::put(payload, 0, 1, 2);
        storage::testing::put(payload, 8, 1, 8);
        payload[56] = '\7';
        storage::testing::put(payload, 72, 1, 8);
        storage::testing::put(payload, 216, leaves, 1);
        payload.resize(bytes, '\0');
        return framed(journal_record_kind::group_summary, payload);
    };
    EXPECT_EQ(refusal(fresh(224, 0), expected), errc::success);
    EXPECT_EQ(refusal(fresh(224, 1), expected), malformed);
    EXPECT_EQ(refusal(fresh(256, 0), expected), malformed);
    EXPECT_EQ(refusal(fresh(216, 0), expected), malformed);
    // More members than a configuration can have.
    EXPECT_EQ(refusal(fresh(224 + 65 * 32, 0), expected), malformed);

    EXPECT_EQ(
      refusal(framed_entries(1, no_op_head()), expected), errc::success);
    EXPECT_EQ(refusal(framed_entries(0, ""), expected), malformed);
    EXPECT_EQ(
      refusal(
        framed(journal_record_kind::entries, std::string(16, '\0'), true),
        expected),
      malformed);
    // Half a head, a head without its data, and more than the count.
    EXPECT_EQ(
      refusal(framed_entries(2, no_op_head() + std::string(8, '\1')), expected),
      malformed);
    EXPECT_EQ(
      refusal(
        framed_entries(1, no_op_head(64) + std::string(56, 'x')), expected),
      malformed);
    EXPECT_EQ(
      refusal(framed_entries(1, no_op_head() + no_op_head()), expected),
      malformed);
    std::string many;
    for (std::size_t i = 0; i != 1024; ++i)
        many += no_op_head();
    EXPECT_EQ(refusal(framed_entries(1024, many), expected), errc::success);
    many += no_op_head();
    EXPECT_EQ(refusal(framed_entries(1025, many), expected), malformed);
    // One entry more than the largest payload.
    std::string large;
    for (std::size_t i = 0; i != 16; ++i)
        large += no_op_head(65536) + std::string(65536, 'x');
    ASSERT_GT(24 + large.size(), std::size_t{1_MiB});
    EXPECT_EQ(refusal(framed_entries(16, large), expected), malformed);
}

TEST(JournalFormatTest, PaddingIsZeros) {
    for (const auto& test : placed_records()) {
        SCOPED_TRACE(test.name);
        const auto wire = fixture(test.name);
        const auto padding = storage::testing::get(wire, padding_at, 4);
        for (std::size_t back = 1; back <= padding; back += 97) {
            auto dirty = wire;
            dirty[dirty.size() - back] = '\1';
            repair(dirty);
            EXPECT_EQ(
              refusal(dirty, expect(test.file, test.position)),
              errc::malformed_data);
        }
    }
    // Between two entries as after the last.
    owned_entries entries;
    entries.add(log_term{1}, entry_kind::command, std::string(41, 'a'));
    entries.add(log_term{1}, entry_kind::command, std::string(47, 'b'));
    const auto made = encode_entries(
      entries, 3, chain_at_two(), 4096, stamped(true, 0));
    ASSERT_TRUE(made.has_value());
    const auto first = header + 24 + 16 + 41;
    for (std::size_t i = 0; i != 7; ++i) {
        auto dirty = made->first;
        ASSERT_EQ(dirty[first + i], '\0');
        dirty[first + i] = '\1';
        repair(dirty);
        EXPECT_EQ(
          refusal(dirty, expect(first_file(), 4096)), errc::malformed_data);
    }
}

TEST(JournalFormatTest, ARecordOfAnotherPlaceIsWrongContext) {
    constexpr auto wrong = errc::wrong_context;
    for (const auto& test : placed_records()) {
        SCOPED_TRACE(test.name);
        const auto wire = fixture(test.name);
        const auto right = expect(test.file, test.position);
        auto other = right;
        other.position = runtime::file_position{test.position + 4096};
        EXPECT_EQ(refusal(wire, other), wrong);
        other = right;
        other.file = test.file == first_file() ? second_file() : first_file();
        EXPECT_EQ(refusal(wire, other), wrong);
        other = right;
        other.owner = owner(1);
        EXPECT_EQ(refusal(wire, other), wrong);
    }
    for (const auto* name : {"journal_compact", "journal_entries_create"}) {
        const auto wire = fixture(name);
        auto other = expectation_of(name);
        other.group = vnode_zero;
        EXPECT_EQ(refusal(wire, other), errc::success);
        other.group = group_id{group_kind::vnode, 1};
        EXPECT_EQ(refusal(wire, other), wrong);
        other.group = group_id{group_kind::shard_catalog, 0};
        EXPECT_EQ(refusal(wire, other), wrong);
        // A vnode past the ring is read: a changed ring is not a stale record.
        auto beyond = wire;
        storage::testing::put(beyond, header + 4, 4095, 4);
        repair(beyond);
        EXPECT_EQ(refusal(beyond, expectation_of(name)), errc::success);
        // Another shard's catalog contradicts the record that holds it.
        auto catalog = wire;
        storage::testing::put(catalog, header, 2, 2);
        repair(catalog);
        EXPECT_EQ(refusal(catalog, expectation_of(name)), errc::success);
        storage::testing::put(catalog, header + 4, 1, 4);
        repair(catalog);
        EXPECT_EQ(refusal(catalog, expectation_of(name)), errc::malformed_data);
    }
    // A file header names its store, and the unit its file was cut to.
    for (const std::size_t at : {0U, 16U, 32U}) {
        auto wire = fixture("journal_file_header");
        wire[header + at] ^= 1;
        repair(wire);
        EXPECT_EQ(refusal(wire, expectation_of("journal_file_header")), wrong);
    }
    auto wire = fixture("journal_next_file_header");
    storage::testing::put(wire, header + 56, 512, 4);
    repair(wire);
    EXPECT_EQ(refusal(wire, expectation_of("journal_next_file_header")), wrong);
    // A file of its own is no journal's record, nor the other way.
    EXPECT_EQ(
      refusal(fixture("operator_request"), expect(first_file(), 0)), wrong);
}

// A file given back begins with a seal, in its header's place.
TEST(JournalFormatTest, OnlyAHeaderOrASealBeginsAFile) {
    const journal_seal seal{
      3,
      digest_of<codec::immutable_object_digest>(
        "b1204419138ff4316b92e3dcbb0b1ca9")};
    const auto wire = encoded(seal, file_context(), 0, stamped(true, 0));
    auto expected = expect(first_file(), 0);
    expected.file.reset();
    const auto decoded = decode(wire, expected);
    ASSERT_TRUE(decoded.has_value());
    EXPECT_EQ(std::get<journal_seal>(decoded->value), seal);
    EXPECT_EQ(decoded->file, first_file());

    for (const auto& test : placed_records()) {
        SCOPED_TRACE(test.name);
        const bool begins = std::holds_alternative<journal_file_header>(
                              test.value)
                            || std::holds_alternative<journal_seal>(test.value);
        EXPECT_EQ(
          encode_refusal(
            test.value, 0, stamped(true, 0), file_context(test.file)),
          begins ? errc::success : errc::invalid_argument);
    }
    EXPECT_EQ(
      encode_refusal(placed_records()[0].value, 4096), errc::invalid_argument);
    // Only a file's first record names the file.
    expected.position = runtime::file_position{4096};
    EXPECT_EQ(refusal(wire, expected), errc::invalid_argument);
    // A seal and a footer are alone in their writes.
    EXPECT_EQ(
      encode_refusal(seal, 4096, stamped(false, 0)), errc::invalid_argument);
    EXPECT_EQ(
      encode_refusal(seal, 4096 + 184, stamped(true, 0)),
      errc::invalid_argument);
    EXPECT_EQ(
      encode_refusal(journal_footer{1}, 4096, stamped(false, 0)),
      errc::invalid_argument);
}

TEST(JournalFormatTest, WhatCannotBeReadIsNotWritten) {
    const auto records = placed_records();
    constexpr auto invalid = errc::invalid_argument;
    const auto summary = std::get<group_summary>(records[6].value);
    const auto wrong_summary = [&](auto change) {
        auto value = summary;
        change(value);
        return encode_refusal(value);
    };
    EXPECT_EQ(wrong_summary([](auto&) {}), errc::success);
    // It stands in its file's first write, which proves nothing durable.
    EXPECT_EQ(encode_refusal(summary, 8192, stamped(true, 4096)), invalid);
    const auto wrong_header = [&](auto change) {
        auto value = std::get<journal_file_header>(records[5].value);
        change(value);
        return encode_refusal(value, 0);
    };
    EXPECT_EQ(wrong_header([](auto&) {}), errc::success);
    EXPECT_EQ(
      wrong_header([](auto& h) {
          h.predecessor->header = codec::immutable_object_digest{
            codec::content_digest{}};
      }),
      invalid);
    EXPECT_EQ(wrong_header([](auto& h) { h.predecessor->file = {}; }), invalid);
    // A group of no kind, or beyond every ring.
    for (const auto& group :
         {group_id{},
          group_id{group_kind{3}, 0},
          group_id{group_kind::vnode, 4096}})
        EXPECT_EQ(
          encode_refusal(
            group_clean{group},
            4096,
            stamped(true, 0),
            {owner(), first_file(), alignment(4096), 8192}),
          invalid);
    EXPECT_EQ(wrong_summary([](auto& s) { s.configuration.reset(); }), invalid);
    EXPECT_EQ(wrong_summary([](auto& s) { s.snapshot.reset(); }), invalid);
    // Entries before the first are in a snapshot.
    EXPECT_EQ(
      wrong_summary([](auto& s) {
          s.snapshot.reset();
          s.configuration.reset();
      }),
      invalid);
    EXPECT_EQ(
      wrong_summary([](auto& s) { s.snapshot->last_index = log_index{5}; }),
      invalid);
    EXPECT_EQ(
      wrong_summary([](auto& s) {
          s.snapshot->last_term = log_term{1};
          s.state.term = s.last_term = s.prior_term = log_term{2};
      }),
      invalid);
    // With entries after it, the last chain is theirs and the prior another's.
    EXPECT_EQ(
      wrong_summary([](auto& s) {
          s.last_index = log_index{9};
          s.last_chain = chain_at_two();
      }),
      errc::success);
    EXPECT_EQ(
      wrong_summary([](auto& s) { s.last_chain = chain_at_two(); }), invalid);
    EXPECT_EQ(
      wrong_summary([](auto& s) { s.last_term = s.state.term = log_term{2}; }),
      invalid);
    EXPECT_EQ(
      wrong_summary([](auto& s) { s.snapshot->file_count = 0; }), invalid);
    const auto with_entries = [&](auto change) {
        return wrong_summary([&](auto& s) {
            s.last_index = log_index{9};
            s.last_chain = chain_at_two();
            s.state.commit = s.snapshot->last_index = log_index{8};
            change(s);
        });
    };
    EXPECT_EQ(with_entries([](auto&) {}), errc::success);
    EXPECT_EQ(
      with_entries([](auto& s) { s.last_term = log_term{2}; }), invalid);
    // A log's terms do not go back, nor does one index have two.
    const auto terms = [&](
                         std::uint64_t prior,
                         std::uint64_t snapshot,
                         std::uint64_t last,
                         std::uint64_t at = 8) {
        return with_entries([&](auto& s) {
            s.prior_term = log_term{prior};
            s.snapshot->last_term = log_term{snapshot};
            s.last_term = log_term{last};
            s.state.term = log_term{5};
            s.state.commit = s.snapshot->last_index = log_index{at};
        });
    };
    EXPECT_EQ(terms(2, 3, 4), errc::success);
    EXPECT_EQ(terms(3, 2, 4), invalid);
    EXPECT_EQ(terms(2, 5, 4), invalid);
    EXPECT_EQ(terms(2, 4, 4, 9), errc::success);
    EXPECT_EQ(terms(2, 3, 4, 9), invalid);
    EXPECT_EQ(terms(2, 2, 4, 6), errc::success);
    EXPECT_EQ(terms(2, 3, 4, 6), invalid);
    EXPECT_EQ(
      with_entries([](auto& s) { s.prior_term = log_term{2}; }), invalid);
    EXPECT_EQ(
      with_entries([](auto& s) { s.snapshot->last_term = log_term{2}; }),
      invalid);
    // A group with nothing yet.
    const group_summary fresh{
      .group = vnode_zero,
      .state = {log_term{3}, std::nullopt, log_index{0}, self().replica},
      .first_index = log_index{1},
      .last_index = log_index{0},
      .last_term = {},
      .last_chain = empty_chain,
      .prior_term = {},
      .prior_chain = empty_chain,
      .snapshot = std::nullopt,
      .configuration = std::nullopt};
    EXPECT_EQ(encode_refusal(fresh), errc::success);
    const auto decoded = decode(
      encoded(fresh, file_context(), 4096, stamped(true, 0)),
      expect(first_file(), 4096));
    ASSERT_TRUE(decoded.has_value());
    EXPECT_EQ(std::get<group_summary>(decoded->value), fresh);

    const auto wrong_fresh = [&](auto change) {
        auto value = fresh;
        change(value);
        return encode_refusal(value);
    };
    EXPECT_EQ(wrong_fresh([](auto& s) { s.state.term = {}; }), invalid);
    EXPECT_EQ(wrong_fresh([](auto& s) { s.last_term = log_term{1}; }), invalid);
    EXPECT_EQ(
      wrong_fresh([](auto& s) { s.last_term = s.prior_term = log_term{1}; }),
      invalid);
    EXPECT_EQ(
      wrong_fresh(
        [](auto& s) { s.last_chain = s.prior_chain = chain_at_two(); }),
      invalid);
    // Entries have a last term and a last chain.
    EXPECT_EQ(
      wrong_fresh([](auto& s) {
          s.last_index = log_index{1};
          s.last_term = log_term{1};
          s.last_chain = chain_at_two();
      }),
      errc::success);
    EXPECT_EQ(
      wrong_fresh([](auto& s) {
          s.last_index = log_index{1};
          s.last_chain = chain_at_two();
      }),
      invalid);
    EXPECT_EQ(
      wrong_fresh([](auto& s) {
          s.last_index = log_index{1};
          s.last_term = log_term{1};
      }),
      invalid);
    const auto wrong_state = [&](auto change) {
        auto value = std::get<hard_state_record>(records[1].value);
        change(value.state);
        return encode_refusal(value);
    };
    EXPECT_EQ(wrong_state([](auto&) {}), errc::success);
    EXPECT_EQ(wrong_state([](auto& s) { s.replica = {}; }), invalid);
    EXPECT_EQ(wrong_state([](auto& s) { s.vote->broker = {}; }), invalid);
    EXPECT_EQ(wrong_state([](auto& s) { s.vote->replica = {}; }), invalid);
    const auto wrong_marker = [&](auto change) {
        auto value = std::get<snapshot_marker>(records[2].value);
        change(value);
        return encode_refusal(value);
    };
    EXPECT_EQ(wrong_marker([](auto&) {}), errc::success);
    EXPECT_EQ(
      wrong_marker([](auto& m) { m.kind = snapshot_marker_kind{3}; }), invalid);
    EXPECT_EQ(
      wrong_marker([](auto& m) { m.snapshot.file_count = 0; }), invalid);
    EXPECT_EQ(
      encode_refusal(
        group_clean{vnode_zero}, 4096, stamped(true, 0), file_context({})),
      invalid);

    EXPECT_EQ(encode_refusal(group_clean{{group_kind::vnode, 1}}), invalid);
    EXPECT_EQ(
      encode_refusal(group_clean{{group_kind::shard_catalog, 1}}), invalid);
    EXPECT_EQ(
      encode_refusal(group_clean{{group_kind::shard_catalog, 0}}),
      errc::success);
    EXPECT_EQ(
      encode_refusal(group_clean{vnode_zero}, 4096, stamped(true, 8192)),
      invalid);
    EXPECT_EQ(
      encode_refusal(group_clean{vnode_zero}, 4096, stamped(true, 100)),
      invalid);
    EXPECT_EQ(
      encode_refusal(
        group_clean{vnode_zero},
        4096,
        stamped(true, 0),
        {whole_store(), first_file(), alignment(4096), 1}),
      invalid);
    // Past the last position a file can have.
    EXPECT_EQ(
      encode_refusal(
        group_clean{vnode_zero},
        std::numeric_limits<std::uint64_t>::max() - 8,
        stamped(true, 0)),
      errc::out_of_range);

    const auto refuse_entries = [&](
                                  const owned_entries& entries,
                                  std::uint64_t first = 3,
                                  entry_chain before = chain_at_two()) {
        const auto made = encode_entries(
          entries, first, before, 4096, stamped(true, 0));
        return made ? errc::success : made.error().code();
    };
    const auto one = [](log_term term, entry_kind kind, std::size_t bytes) {
        owned_entries entries;
        entries.add(term, kind, std::string(bytes, 'x'));
        return entries;
    };
    EXPECT_EQ(refuse_entries({}), invalid);
    EXPECT_EQ(
      journal_entries_bytes(
        {}, file_context(), runtime::file_position{4096}, true)
        .error()
        .code(),
      invalid);
    owned_entries absent;
    absent.views.push_back({log_term{1}, entry_kind::no_op, nullptr});
    EXPECT_EQ(refuse_entries(absent), invalid);
    EXPECT_EQ(refuse_entries(one({}, entry_kind::command, 40)), invalid);
    EXPECT_EQ(
      refuse_entries(one(log_term{1}, entry_kind::command, 39)), invalid);
    EXPECT_EQ(
      refuse_entries(one(log_term{1}, entry_kind::command, 40)), errc::success);
    EXPECT_EQ(
      refuse_entries(one(log_term{1}, entry_kind::command, 65536)),
      errc::success);
    EXPECT_EQ(
      refuse_entries(one(log_term{1}, entry_kind::command, 65537)), invalid);
    EXPECT_EQ(
      refuse_entries(one(log_term{1}, entry_kind::no_op, 0)), errc::success);
    EXPECT_EQ(refuse_entries(one(log_term{1}, entry_kind::no_op, 8)), invalid);
    for (const std::size_t bytes : {16U, 47U, 64U})
        EXPECT_EQ(
          refuse_entries(one(log_term{1}, entry_kind::configuration, bytes)),
          invalid);
    // Of a configuration's length, and none.
    EXPECT_EQ(
      refuse_entries(one(log_term{1}, entry_kind::configuration, 2064)),
      invalid);
    EXPECT_EQ(
      refuse_entries(one(log_term{1}, entry_kind::configuration, 2096)),
      invalid);
    const auto no_op = one(log_term{1}, entry_kind::no_op, 0);
    EXPECT_EQ(refuse_entries(no_op, 0), invalid);
    const auto placed_wrongly =
      [&](std::uint64_t position, const journal_file_context& file) {
          const auto made = encode_entries(
            no_op, 3, chain_at_two(), position, stamped(true, 0), file);
          return made ? errc::success : made.error().code();
      };
    EXPECT_EQ(placed_wrongly(4096, file_context()), errc::success);
    EXPECT_EQ(placed_wrongly(0, file_context()), invalid);
    EXPECT_EQ(
      placed_wrongly(4096, {whole_store(), first_file(), alignment(4096), 1}),
      invalid);
    EXPECT_EQ(
      placed_wrongly(4096, {owner(), first_file(), alignment(4096), 0}),
      invalid);
    // The first entry follows nothing, and every other something.
    EXPECT_EQ(refuse_entries(no_op, 1), invalid);
    EXPECT_EQ(refuse_entries(no_op, 1, empty_chain), errc::success);
    EXPECT_EQ(refuse_entries(no_op, 3, empty_chain), invalid);
    auto two = one(log_term{2}, entry_kind::no_op, 0);
    two.add(log_term{1}, entry_kind::no_op, "");
    EXPECT_EQ(refuse_entries(two), invalid);
    constexpr auto top = std::numeric_limits<std::uint64_t>::max();
    EXPECT_EQ(refuse_entries(no_op, top), errc::success);
    auto pair = one(log_term{1}, entry_kind::no_op, 0);
    pair.add(log_term{1}, entry_kind::no_op, "");
    EXPECT_EQ(refuse_entries(pair, top), invalid);
    owned_entries many;
    for (std::size_t i = 0; i != 1025; ++i)
        many.add(log_term{1}, entry_kind::no_op, "");
    EXPECT_EQ(refuse_entries(many), invalid);
    owned_entries large;
    for (std::size_t i = 0; i != 16; ++i)
        large.add(log_term{1}, entry_kind::command, std::string(65536, 'y'));
    EXPECT_EQ(refuse_entries(large), errc::out_of_range);

    bytes::fragmented_buffer_builder finished;
    static_cast<void>(finished.finish().value());
    EXPECT_EQ(
      append_journal_record(
        finished,
        group_clean{vnode_zero},
        file_context(),
        runtime::file_position{4096},
        stamped(true, 0),
        codec::limits::defaults())
        .error()
        .code(),
      errc::closed);

    // A write with no room left is told so before its first byte.
    bytes::fragmented_buffer_builder small{
      {.initial_fragment_bytes = byte_count{512},
       .max_fragment_bytes = byte_count{512},
       .max_total_bytes = byte_count{4095}}};
    EXPECT_EQ(
      append_journal_record(
        small,
        group_clean{vnode_zero},
        file_context(),
        runtime::file_position{4096},
        stamped(true, 0),
        codec::limits::defaults())
        .error()
        .code(),
      errc::resource_exhausted);
    EXPECT_TRUE(small.empty());
}

TEST(JournalFormatTest, EveryRemainingKindAndUnitRoundTrips) {
    std::vector<voter_key> keys;
    for (std::uint8_t i = 1; i <= 64; ++i) {
        const auto replica = storage::testing::id<replica_incarnation_id>(i);
        keys.push_back({storage::testing::id<model::broker_id>(i), replica});
    }
    const auto part = [&](std::size_t from, std::size_t count) {
        return std::vector<voter_key>(
          keys.begin() + static_cast<std::ptrdiff_t>(from),
          keys.begin() + static_cast<std::ptrdiff_t>(from + count));
    };
    const auto widest = group_configuration::make(
                          {.voters = part(0, 16),
                           .outgoing = part(16, 16),
                           .learners = part(32, 16),
                           .learners_next = part(16, 16),
                           .auto_leave = true})
                          .value();
    auto summary = std::get<group_summary>(placed_records()[6].value);
    summary.configuration = widest;
    const std::vector<journal_fixed_record> records{
      group_clean{{group_kind::shard_catalog, 3}},
      snapshot_marker{
        vnode_zero,
        snapshot_marker_kind::installed,
        snapshot_at_six(),
        chain_at_six(),
        widest},
      summary};
    for (const std::uint64_t unit : {512U, 4096U, 65536U}) {
        for (const auto& record : records) {
            for (const std::uint64_t position : {65536U, 65536U + 248U}) {
                const auto file = file_context(first_file(), unit, 3);
                const auto wire = encoded(
                  record,
                  file,
                  position,
                  stamped(
                    true,
                    std::holds_alternative<group_summary>(record) ? 0 : 65536));
                EXPECT_EQ((position + wire.size()) % unit, 0U);
                const auto decoded = decode(
                  wire, expect(first_file(), position, unit, 3), 137);
                ASSERT_TRUE(decoded.has_value());
                std::visit(
                  [&]<typename T>(const T& value) {
                      if constexpr (
                        std::constructible_from<journal_fixed_record, T>)
                          EXPECT_TRUE(journal_fixed_record{value} == record);
                  },
                  decoded->value);
                if (std::holds_alternative<snapshot_marker>(record)) {
                    auto unclear = wire;
                    unclear[header + 96] = '\2';
                    repair(unclear);
                    EXPECT_EQ(
                      refusal(unclear, expect(first_file(), position, unit, 3)),
                      errc::malformed_data);
                }
                // The same bytes under another unit do not pad to it.
                EXPECT_NE(
                  refusal(
                    wire,
                    expect(
                      first_file(), position, unit == 65536 ? 4096 : 65536, 3)),
                  errc::success);
            }
        }
    }
}

// What the common envelope lets a later writer put before its body, a record
// does not have: one value has one encoding.
TEST(JournalFormatTest, AnExtendedHeaderIsRefused) {
    for (const auto& test : placed_records()) {
        SCOPED_TRACE(test.name);
        const auto plain = fixture(test.name);
        auto body = plain.substr(codec::envelope_prefix_bytes);
        const auto padding = storage::testing::get(plain, padding_at, 4);
        if (padding != 0) {
            body.resize(body.size() - 16);
            storage::testing::put(body, padding_at - 32, padding - 16, 4);
        }
        const auto wire = storage::testing::frame(std::move(body), 12, 48);
        const auto decoded = decode(wire, expect(test.file, test.position));
        ASSERT_FALSE(decoded.has_value());
        EXPECT_EQ(decoded.error().code(), errc::unsupported_format);
    }
}

// Each list of members stands where the format says, in the order it was given.
TEST(JournalFormatTest, AJointConfigurationIsItsStatedBytes) {
    const auto member = [](std::uint8_t of) {
        return voter_key{
          storage::testing::id<model::broker_id>(of),
          storage::testing::id<replica_incarnation_id>(of)};
    };
    const auto joint = group_configuration::make(
                         {.voters = {member(1), member(2)},
                          .outgoing = {member(3)},
                          .learners = {member(4)},
                          .learners_next = {member(3)},
                          .auto_leave = true})
                         .value();
    std::string stated(16, '\0');
    storage::testing::put(stated, 0, 2, 2);
    storage::testing::put(stated, 2, 1, 2);
    storage::testing::put(stated, 4, 1, 2);
    storage::testing::put(stated, 6, 1, 2);
    storage::testing::put(stated, 8, 1, 1);
    for (const auto of : std::to_array<std::uint8_t>({1, 2, 3, 4, 3})) {
        const auto key = member(of);
        for (const auto byte : key.broker.bytes())
            stated.push_back(static_cast<char>(byte));
        for (const auto byte : key.replica.bytes())
            stated.push_back(static_cast<char>(byte));
    }
    const auto encoded = encode_configuration_entry(joint);
    ASSERT_TRUE(encoded.has_value());
    EXPECT_EQ(flat(*encoded), stated);
    EXPECT_EQ(decode_configuration_entry(*encoded).value(), joint);
}

TEST(JournalFormatTest, ARefusalOfRoomOrAnAbortRestoresTheInput) {
    const auto wire = fixture("journal_entries_create");
    const auto expected = expectation_of("journal_entries_create");
    account account;
    fragmented_buffer_parser input{buffer(wire, 67)};
    const auto memory = reserve(input, account.work);
    bool refused = false, decoded = false;
    for (std::uint64_t metadata = 0; metadata < 65536 && !decoded;
         metadata += 256) {
        auto tight = memory;
        tight.metadata_remaining = byte_count{metadata};
        const auto one
          = decode_journal_record(input, expected, tight, account.work).get();
        decoded = one.has_value();
        if (!decoded) {
            refused = true;
            EXPECT_EQ(one.error().code(), errc::resource_exhausted);
            EXPECT_EQ(input.bytes_consumed().value(), 0U);
            EXPECT_EQ(input.checkpoint_depth(), 0U);
        } else {
            EXPECT_LE(one->remaining.metadata_remaining.value(), metadata);
        }
    }
    EXPECT_TRUE(refused);
    EXPECT_TRUE(decoded);

    account.abort.request_abort();
    fragmented_buffer_parser again{buffer(wire, 67)};
    const auto stopped
      = decode_journal_record(again, expected, memory, account.work).get();
    ASSERT_FALSE(stopped.has_value());
    EXPECT_EQ(stopped.error().code(), errc::aborted);
    EXPECT_EQ(again.bytes_consumed().value(), 0U);
}

// The bytes a clean is stated to have, which no fixture holds.
TEST(JournalFormatTest, ACleanIsItsStatedBytes) {
    std::string payload(16, '\0');
    storage::testing::put(payload, 0, 1, 2);
    storage::testing::put(payload, 8, 1, 2);
    const auto wire = framed(journal_record_kind::clean, payload);
    EXPECT_EQ(
      encoded(group_clean{vnode_zero}, file_context(), 4096, stamped(true, 0)),
      wire);
    const auto refused = [&](std::size_t at, char value) {
        auto changed = payload;
        changed.at(at) = value;
        return refusal(
          framed(journal_record_kind::clean, changed),
          expect(first_file(), 4096));
    };
    EXPECT_EQ(refused(8, 1), errc::success);
    EXPECT_EQ(refused(8, 0), errc::malformed_data);
    EXPECT_EQ(refused(8, 2), errc::unsupported_format);
    for (std::size_t at = 10; at != 16; ++at)
        EXPECT_EQ(refused(at, 1), errc::malformed_data) << at;
}

TEST(JournalFormatTest, AConfigurationEntryIsAConfiguration) {
    const auto wire = fixture("journal_entries_bootstrap");
    const auto stated = wire.substr(header + 24 + 16, 48);
    const auto encoded_one = encode_configuration_entry(one_voter());
    ASSERT_TRUE(encoded_one.has_value());
    EXPECT_EQ(flat(*encoded_one), stated);
    for (const std::size_t width : {5U, 48U})
        EXPECT_EQ(
          decode_configuration_entry(buffer(stated, width)).value(),
          one_voter());

    // Every bit of it that is no part of a name, in the entry and by itself.
    const auto place = expectation_of("journal_entries_bootstrap");
    for (std::size_t at = 0; at != 16; ++at) {
        for (unsigned bit = 0; bit != 8; ++bit) {
            const auto flip = static_cast<char>(1U << bit);
            auto changed = wire;
            changed[header + 24 + 16 + at] ^= flip;
            repair(changed);
            EXPECT_EQ(refusal(changed, place), errc::malformed_data)
              << at << '.' << bit;
            auto data = stated;
            data[at] ^= flip;
            EXPECT_FALSE(
              decode_configuration_entry(buffer(data, 48)).has_value());
        }
    }
    for (const std::size_t bytes : {1U, 15U, 16U, 47U, 80U, 2064U, 2065U}) {
        auto data = stated;
        data.resize(bytes, '\0');
        EXPECT_FALSE(decode_configuration_entry(buffer(data, 4096)).has_value())
          << bytes;
    }
    EXPECT_FALSE(
      decode_configuration_entry(bytes::fragmented_buffer{}).has_value());
}

// The write is abandoned when a record is left in it half-way, and its size is
// what says so.
TEST(JournalFormatTest, AFailureHalfWayLeavesTheWriteLonger) {
    owned_entries entries;
    for (std::size_t i = 0; i != 15; ++i)
        entries.add(log_term{1}, entry_kind::command, std::string(65536, 'e'));
    entries.add(log_term{1}, entry_kind::command, std::string(60904, 'e'));
    const auto append =
      [&](bytes::fragmented_buffer_builder& out, account& account) {
          return append_journal_entries(
            out,
            vnode_zero,
            log_index{3},
            chain_at_two(),
            entries.views,
            file_context(),
            runtime::file_position{4096},
            stamped(true, 0),
            account.work);
      };
    // Admitted by the bytes it may present, and stopped by those it may keep.
    bytes::fragmented_buffer_builder narrow{
      {.initial_fragment_bytes = byte_count{4_KiB},
       .max_fragment_bytes = byte_count{64_KiB},
       .max_total_bytes = byte_count{1_MiB},
       .max_retained_bytes = byte_count{1_MiB}}};
    account first;
    const auto kept = append(narrow, first).get();
    ASSERT_FALSE(kept.has_value());
    EXPECT_EQ(kept.error().code(), errc::resource_exhausted);
    EXPECT_GT(narrow.size().value(), 0U);

    bytes::fragmented_buffer_builder out;
    account second;
    second.abort.request_abort();
    const auto stopped = append(out, second).get();
    ASSERT_FALSE(stopped.has_value());
    EXPECT_EQ(stopped.error().code(), errc::aborted);
    EXPECT_EQ(out.size().value(), 0U);
}

codec::result<decoded_operator_request> read_request(
  const std::string& wire,
  const storage::local_store_context& store = whole_store()) {
    account account;
    fragmented_buffer_parser input{buffer(wire, 67)};
    return decode_operator_request(
             input, store, reserve(input, account.work), account.work)
      .get();
}
TEST(JournalFormatTest, AnOperatorRequestIsItsStatedBytes) {
    const auto wire = fixture("operator_request");
    const auto request = request_of_fixture();
    const auto encoded = encode_operator_request(
      request, whole_store(), codec::limits::defaults());
    ASSERT_TRUE(encoded.has_value());
    EXPECT_EQ(flat(*encoded), wire);
    const auto decoded = read_request(wire);
    ASSERT_TRUE(decoded.has_value());
    EXPECT_EQ(decoded->value, request);

    const auto refused = [&](
                           std::size_t at, std::uint64_t value, std::size_t n) {
        auto changed = wire;
        storage::testing::put(changed, at, value, n);
        repair(changed);
        const auto read = read_request(changed);
        return read ? errc::success : read.error().code();
    };
    constexpr auto malformed = errc::malformed_data;
    // Of another length, stated rightly.
    const auto resized = [&](std::size_t payload) {
        auto body = wire.substr(32, 80 + 136);
        body.resize(80 + payload, '\0');
        storage::testing::put(body, 40, payload, 4);
        const auto read = read_request(
          storage::testing::frame(std::move(body), 12));
        return read ? errc::success : read.error().code();
    };
    EXPECT_EQ(resized(136), errc::success);
    for (const std::size_t payload : {0U, 88U, 96U, 128U, 144U, 360U, 368U})
        EXPECT_EQ(resized(payload), malformed) << payload;
    EXPECT_EQ(refused(payload_at, 128, 4), malformed);
    EXPECT_EQ(refused(padding_at, 8, 4), malformed);
    EXPECT_EQ(refused(flags_at, 1, 2), malformed);
    EXPECT_EQ(refused(shard_at, 0, 4), malformed);
    EXPECT_EQ(refused(file_at, 1, 1), malformed);
    EXPECT_EQ(refused(position_at, 4096, 8), malformed);
    EXPECT_EQ(refused(certified_at, 4096, 8), malformed);
    EXPECT_EQ(refused(chain_at, 1, 1), malformed);
    EXPECT_EQ(refused(header + 64, 0, 2), malformed);
    EXPECT_EQ(refused(header + 64, 4, 2), errc::unsupported_format);
    EXPECT_EQ(refused(header + 66, 1, 1), malformed);
    EXPECT_EQ(refused(header + 71, 1, 1), malformed);
    EXPECT_EQ(refused(header + 96, 257, 2), malformed);
    EXPECT_EQ(refused(header + 96, 40, 2), malformed);
    EXPECT_EQ(refused(header + 96, 31, 2), malformed);
    // Not text, and what pads it not zero.
    EXPECT_EQ(refused(header + 98, 0xff, 1), malformed);
    EXPECT_EQ(refused(header + 130, 1, 1), malformed);
    // Another store's, and a journal's record.
    EXPECT_EQ(refused(header, 0x91, 1), errc::wrong_context);
    EXPECT_EQ(
      read_request(fixture("journal_file_header")).error().code(),
      errc::wrong_context);
    EXPECT_EQ(
      read_request(wire, owner()).error().code(), errc::invalid_argument);

    const auto encode_code = [&](auto change) {
        auto value = request;
        change(value);
        const auto done = encode_operator_request(
          value, whole_store(), codec::limits::defaults());
        if (!done) return done.error().code();
        const auto back = read_request(flat(*done));
        EXPECT_TRUE(back.has_value() && back->value == value);
        return errc::success;
    };
    EXPECT_EQ(
      encode_code([](auto& r) { r.reason = std::string(256, 'r'); }),
      errc::success);
    EXPECT_EQ(encode_code([](auto& r) { r.reason.clear(); }), errc::success);
    EXPECT_EQ(
      encode_code([](auto& r) { r.reason = std::string(257, 'r'); }),
      errc::invalid_argument);
    EXPECT_EQ(
      encode_code([](auto& r) { r.reason = "\xc0\x80"; }),
      errc::invalid_argument);
    EXPECT_EQ(
      encode_code(
        [](auto& r) { r.action = operator_action::quarantine_device; }),
      errc::invalid_argument);
    EXPECT_EQ(
      encode_code([](auto& r) {
          r.action = operator_action::quarantine_device;
          r.target = owner().device();
      }),
      errc::success);
    EXPECT_FALSE(
      encode_operator_request(request, owner(), codec::limits::defaults()));
}
} // namespace
} // namespace kwaque::raft
