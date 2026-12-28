#include "src/raft/record_io.h"

#include "src/base/error.h"
#include "src/bytes/fragmented_buffer_builder.h"
#include "src/bytes/fragmented_buffer_parser.h"
#include "src/codec/limits.h"
#include "src/codec/transaction.h"
#include "src/raft/journal_error.h"

#include <seastar/core/coroutine.hh>

#include <algorithm>
#include <cstddef>
#include <utility>
#include <variant>

namespace kwaque::raft {
namespace {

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

seastar::future<runtime::result<entry_chain>> read_chain_before(
  runtime::file& file,
  journal_file_context from,
  group_id group,
  const record_history::place& record,
  log_index index,
  storage::workload_budget& budget,
  byte_count piece,
  codec::cooperative_work& work) {
    const auto first = record.from;
    const auto place = record.value;
    const auto size = record_read_size::of(
      budget, place.position.value(), place.bytes, piece, from.alignment);
    if (!size) co_return runtime::failure(size.error());
    const auto held = budget.try_reserve(size->bytes());
    if (!held) co_return runtime::failure(held.error());
    const auto read = co_await read_entries_record(
      file, from, group, place, *size, piece, work);
    if (!read) co_return runtime::failure(read.error());
    if (read->first_index() > first || index > next(read->last_index()))
        co_return refused(errc::corrupt_data);
    const auto chain = co_await fold_journal_entries(
      *read,
      static_cast<std::size_t>(first.value() - read->first_index().value()),
      static_cast<std::size_t>(index.value() - first.value()),
      place.before,
      work);
    if (!chain) co_return refused(chain.error().code());
    co_return *chain;
}

seastar::future<runtime::result<void>> write_durably(
  runtime::file& file,
  runtime::file_position position,
  bytes::fragmented_buffer data,
  const storage::device_latch_ptr& latch) {
    const auto size = data.size();
    const auto written = storage::latched(
      latch, co_await file.write(position, std::move(data)));
    if (!written) co_return runtime::failure(written.error());
    if (*written != size) co_return refused(errc::io_failure);
    co_return storage::latch_proof(latch);
}

seastar::future<runtime::result<void>> write_record_alone(
  runtime::file& file,
  journal_file_context as,
  const journal_fixed_record& record,
  runtime::file_position position,
  runtime::file_position certified_end,
  const storage::device_latch_ptr& latch) {
    const auto unit = as.alignment.bytes();
    bytes::fragmented_buffer_builder out{
      {.initial_fragment_bytes = unit,
       .max_fragment_bytes = unit,
       .max_total_bytes = unit,
       .max_retained_bytes = unit,
       .max_fragments = 1}};
    const auto put = append_journal_record(
      out,
      record,
      as,
      position,
      {.ends_write = true, .certified_end = certified_end},
      codec::limits::defaults());
    if (!put) co_return refused(put.error().code());
    co_return co_await write_durably(
      file, position, out.finish().value(), latch);
}

} // namespace kwaque::raft
