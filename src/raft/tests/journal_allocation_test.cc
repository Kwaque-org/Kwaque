#include "src/base/allocation.h"
#include "src/base/units.h"
#include "src/bytes/fragmented_buffer.h"
#include "src/bytes/fragmented_buffer_builder.h"
#include "src/codec/cooperative.h"
#include "src/codec/limits.h"
#include "src/codec/tests/allocation_observer.h"
#include "src/raft/tests/journal_fixture.h"
#include "src/runtime/file_position.h"

#include <seastar/core/abort_source.hh>

#include <gtest/gtest.h>

#include <cstddef>
#include <cstdint>
#include <string>
#include <utility>
#include <vector>

namespace kwaque::raft {
namespace {
using namespace testing;

// The largest record: its entries are read once for the sums and copied once
// into the write, and no allocation passes the contiguous bound.
TEST(JournalAllocationTest, ALargestRecordIsCopiedOnceIntoItsWrite) {
    constexpr std::size_t count = journal_record_entries_max;
    constexpr std::size_t size = (journal_payload_bytes_max.value() - 24)
                                   / count / 8 * 8
                                 - 16;
    std::vector<bytes::fragmented_buffer> data;
    data.reserve(count);
    std::vector<journal_entry_view> entries;
    entries.reserve(count);
    for (std::size_t i = 0; i != count; ++i) {
        data.push_back(
          buffer(std::string(size, static_cast<char>('a' + i % 26)), 512));
        entries.push_back({log_term{1}, entry_kind::command, &data.back()});
    }
    const auto file = file_context();
    const runtime::file_position position{4096};
    const auto encoded
      = journal_entries_bytes(entries, file, position, true).value();
    EXPECT_GT(encoded.value(), (1_MiB) - (16_KiB));

    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    bytes::fragmented_buffer_builder out;
    const auto append = [&](bytes::fragmented_buffer_builder& to) {
        return append_journal_entries(
                 to,
                 vnode_zero,
                 log_index{1},
                 empty_chain,
                 entries,
                 file,
                 position,
                 stamped(true, 0),
                 work)
          .get();
    };
    codec::testing::begin_allocation_observation();
    const auto chain = append(out);
    const auto seen = codec::testing::end_allocation_observation();
    ASSERT_TRUE(chain.has_value());
    EXPECT_EQ(out.size(), encoded);
    if (seen.observed) {
        EXPECT_TRUE(seen.complete);
        EXPECT_LE(seen.largest_allocation, maximum_contiguous_allocation_bytes);
        // The write's own fragments, with less room in the last than one of
        // them, and the frames of the calls that ran.
        EXPECT_LT(seen.peak_upper_bound, encoded.value() + (256_KiB));
        // Nothing is made for an entry.
        EXPECT_LT(seen.allocations, count / 4);
    }

    // Read back in pieces that every allocation profile serves whole.
    bytes::fragmented_buffer_builder pieces{
      {.max_fragment_bytes = byte_count{64_KiB}}};
    ASSERT_TRUE(append(pieces).has_value());
    bytes::fragmented_buffer_parser input{pieces.finish().value()};
    auto decoded = decode_journal_record(
                     input,
                     {.owner = owner(),
                      .file = first_file(),
                      .alignment = alignment(4096),
                      .position = position,
                      .group = vnode_zero},
                     reserve(input, work),
                     work)
                     .get();
    ASSERT_TRUE(decoded.has_value());
    auto& value = std::get<journal_entries>(decoded->value);
    EXPECT_EQ(value.entries().size(), count);
    EXPECT_EQ(value.chain(), *chain);
    EXPECT_EQ(
      fold_journal_entries(value, 0, count, empty_chain, work).get().value(),
      *chain);
    const auto& last = value.entries().back();
    EXPECT_EQ(
      flat(value.data(last).value()),
      std::string(size, static_cast<char>('a' + (count - 1) % 26)));
}
} // namespace
} // namespace kwaque::raft
