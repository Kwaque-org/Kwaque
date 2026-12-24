#include "src/storage/zero_fill.h"

#include "src/bytes/fragmented_buffer_builder.h"
#include "src/storage/local_paths.h"

#include <seastar/core/coroutine.hh>

#include <algorithm>
#include <new>
#include <utility>

namespace kwaque::storage {
namespace {
// What make() takes of `budget`: the chunk, the most one allocation holds
// under its charges (the largest storage alignment divides it), and the object
// with the count lw_shared_ptr keeps beside it, within 64 bytes.
struct chunk_prices final {
    byte_count size, bytes, object;
};
runtime::result<chunk_prices> prices_of(const workload_budget& budget) {
    const auto size = largest_chargeable(budget, byte_count{64_KiB});
    if (!size) return runtime::failure(size.error());
    const auto bytes = budget.allocation_charge(*size);
    const auto object = budget.allocation_charge(
      byte_count{sizeof(zero_chunk) + 64});
    if (!bytes) return runtime::failure(bytes.error());
    if (!object) return runtime::failure(object.error());
    return chunk_prices{*size, *bytes, *object};
}
} // namespace

runtime::result<byte_count> zero_chunk::charge(const workload_budget& budget) {
    const auto prices = prices_of(budget);
    if (!prices) return runtime::failure(prices.error());
    return budget.reservation_charge(
      byte_count{prices->bytes.value() + prices->object.value()});
}

runtime::result<zero_chunk_ptr> zero_chunk::make(workload_budget& budget) {
    const auto prices = prices_of(budget);
    if (!prices) return runtime::failure(prices.error());
    auto held = budget.try_reserve(
      byte_count{prices->bytes.value() + prices->object.value()});
    if (!held) return runtime::failure(held.error());
    try {
        return seastar::make_lw_shared<zero_chunk>(
          std::move(*held), runtime::zeroed_buffer(prices->size));
    } catch (const std::bad_alloc&) {
        return runtime::failure(detail::path_error(errc::resource_exhausted));
    }
}

bytes::fragmented_buffer zero_chunk::share(byte_count bytes) {
    return bytes == size() ? bytes_.share() : bytes_.share({}, bytes).value();
}
} // namespace kwaque::storage

namespace kwaque::storage::detail {
runtime::result<byte_count> zero_request_charge(const workload_budget& budget) {
    constexpr auto descriptor
      = bytes::fragmented_buffer::fragment_descriptor_size();
    const auto list = budget.allocation_charge(
      byte_count{zero_write_shares * descriptor});
    // The share being added to it.
    const auto one = budget.allocation_charge(byte_count{descriptor});
    if (!list) return runtime::failure(list.error());
    if (!one) return runtime::failure(one.error());
    return byte_count{
      list->value() + one->value() + zero_write_execution_bytes.value()};
}

seastar::future<runtime::result<void>> zero_fill(
  runtime::file& file,
  zero_chunk& chunk,
  std::uint64_t begin,
  std::uint64_t end,
  codec::cooperative_work& work) {
    if (begin >= end) co_return runtime::result<void>{};
    const auto geometry = file.geometry();
    if (!geometry) co_return runtime::failure(geometry.error());
    const auto unit = geometry->write_alignment().value();
    if (
      begin % unit != 0 || end % unit != 0 || chunk.size().value() % unit != 0)
        co_return runtime::failure(path_error(errc::invalid_argument));
    if (auto ready = work.poll(); !ready)
        co_return runtime::failure(path_error(ready.error().code()));
    // A range starting before the end is refused before dispatch, and is
    // written instead.
    auto zeroed = co_await file.write_zeroes(
      runtime::file_position{begin}, byte_count{end - begin});
    if (zeroed && *zeroed == runtime::write_zeroes_outcome::written)
        co_return runtime::result<void>{};
    if (!zeroed && zeroed.error().code() != errc::invalid_argument)
        co_return runtime::failure(zeroed.error());
    // A native request takes an append chunk, so a share is one: a request
    // that had to join two would copy them. Smaller shares go one at a time.
    const auto native = geometry->append_chunk_bytes().value();
    const auto share = std::min(chunk.size().value(), native);
    const auto per_write = share == native ? zero_write_shares * share : share;
    for (auto position = begin; position < end;) {
        if (auto ready = work.poll(); !ready)
            co_return runtime::failure(path_error(ready.error().code()));
        const auto length = std::min(end - position, per_write);
        const auto count = static_cast<std::size_t>(
          (length + share - 1) / share);
        bytes::fragmented_buffer_builder payload{
          {.initial_fragment_bytes = byte_count{1},
           .max_fragment_bytes = byte_count{1},
           .max_total_bytes = byte_count{length},
           .max_retained_bytes = byte_count{count * chunk.size().value()},
           .max_fragments = count}};
        payload.reserve_fragments(item_count{count}).value();
        for (std::uint64_t at = 0; at < length; at += share)
            payload
              .append_buffer(
                chunk.share(byte_count{std::min(share, length - at)}))
              .value();
        auto written = co_await file.write(
          runtime::file_position{position},
          payload.finish().value(),
          runtime::file_write_contents::uniform);
        if (!written) co_return runtime::failure(written.error());
        if (written->value() != length)
            co_return runtime::failure(path_error(errc::io_failure));
        position += length;
    }
    co_return runtime::result<void>{};
}

seastar::future<runtime::result<void>> zero_range(
  runtime::file& file,
  zero_chunk& chunk,
  std::uint64_t begin,
  std::uint64_t end,
  runtime::file::metadata_reservation& metadata,
  codec::cooperative_work& work) {
    if (
      auto reserved = co_await file.allocate(
        runtime::file_position{begin}, byte_count{end - begin});
      !reserved)
        co_return reserved;
    if (
      auto zeroed = co_await zero_fill(file, chunk, begin, end, work); !zeroed)
        co_return zeroed;
    co_return co_await file.flush(metadata);
}
} // namespace kwaque::storage::detail
