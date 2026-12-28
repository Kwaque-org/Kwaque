#include "src/raft/record_read.h"

#include "src/base/error.h"
#include "src/bytes/fragmented_buffer_builder.h"
#include "src/bytes/fragmented_buffer_parser.h"
#include "src/codec/transaction.h"

#include <seastar/core/coroutine.hh>

#include <algorithm>
#include <utility>
#include <variant>

namespace kwaque::raft {
namespace {
std::unexpected<runtime::operation_error> refused(errc code) noexcept {
    return runtime::failure(
      runtime::operation_error{code, runtime::operation_kind::journal});
}

// What reading a record holds beside its bytes and its entries' places: the
// lists of its pieces and the counts their shares keep.
constexpr byte_count read_lists{8_KiB};
} // namespace

runtime::result<record_read_size> record_read_size::of(
  const storage::workload_budget& budget,
  std::uint64_t position,
  std::uint64_t bytes,
  byte_count whole_piece,
  storage::storage_alignment alignment) {
    const auto piece = whole_piece.value(), unit = alignment.bytes().value();
    record_read_size size;
    const auto end = position + bytes;
    std::uint64_t data = 0;
    for (auto at = position; at != end; ++size.pieces) {
        const auto next = std::min(end, (at / piece + 1) * piece);
        const auto read = budget.allocation_charge(
          byte_count{(next + unit - 1) / unit * unit - at / unit * unit});
        if (!read) return runtime::failure(read.error());
        data += read->value();
        at = next;
    }
    size.data = byte_count{data};
    size.entries = std::min<std::uint64_t>(
      journal_record_entries_max, bytes / journal_entry_head_bytes);
    const auto places = budget.allocation_charge(
      byte_count{
        std::max<std::uint64_t>(size.entries, 1)
        * sizeof(journal_entry_place)});
    if (!places) return runtime::failure(places.error());
    size.metadata = byte_count{places->value() + read_lists.value()};
    return size;
}

seastar::future<runtime::result<journal_entries>> read_entries_record(
  runtime::file& file,
  journal_file_context from,
  group_id group,
  record_place place,
  record_read_size size,
  byte_count piece,
  codec::cooperative_work& work) {
    const auto window = piece.value();
    const auto end = place.position.value() + place.bytes;
    bytes::fragmented_buffer_builder whole{
      {.initial_fragment_bytes = byte_count{1},
       .max_fragment_bytes = byte_count{1},
       .max_total_bytes = byte_count{place.bytes},
       .max_retained_bytes = byte_count{size.pieces * window},
       .max_fragments = static_cast<std::size_t>(size.pieces)}};
    if (!whole.reserve_fragments(item_count{size.pieces}))
        co_return refused(errc::resource_exhausted);
    for (auto at = place.position.value(); at != end;) {
        const auto length = std::min(end, (at / window + 1) * window) - at;
        auto read = co_await file.read(
          runtime::file_position{at}, byte_count{length});
        if (!read) co_return runtime::failure(read.error());
        if (read->data().size().value() != length)
            co_return refused(errc::truncated_data);
        if (!whole.append_buffer(std::move(*read).take_data()))
            co_return refused(errc::resource_exhausted);
        at += length;
    }
    auto data = whole.finish();
    if (!data) co_return refused(errc::resource_exhausted);
    bytes::fragmented_buffer_parser input{std::move(*data)};
    const auto admitted = codec::reserve_decode_input(
      input, work.policy(), {size.bytes(), size.metadata, bytes::charge});
    if (!admitted) co_return refused(admitted.error().code());
    auto decoded = co_await decode_journal_record(
      input,
      {.owner = from.owner,
       .file = from.file,
       .alignment = from.alignment,
       .position = place.position,
       .group = group},
      *admitted,
      work);
    if (!decoded) co_return refused(decoded.error().code());
    auto* entries = std::get_if<journal_entries>(&decoded->value);
    if (!entries) co_return refused(errc::corrupt_data);
    co_return std::move(*entries);
}

} // namespace kwaque::raft
