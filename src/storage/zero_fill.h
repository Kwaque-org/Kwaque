#pragma once

#include "src/base/units.h"
#include "src/bytes/fragmented_buffer.h"
#include "src/codec/cooperative.h"
#include "src/runtime/error.h"
#include "src/runtime/file.h"
#include "src/storage/workload_budget.h"

#include <seastar/core/future.hh>
#include <seastar/core/shared_ptr.hh>

#include <cstdint>

namespace kwaque::storage {
// A shard's one zero-filled buffer. Every zero write there is of shares of it,
// so what zeros hold does not grow with the ranges written or the files being
// made. Its address is a multiple of its size, which every device the runtime
// writes to from it takes.
class zero_chunk final {
public:
    // What make() reserves of `budget`.
    [[nodiscard]] static runtime::result<byte_count>
    charge(const workload_budget& budget);
    [[nodiscard]] static runtime::result<seastar::lw_shared_ptr<zero_chunk>>
    make(workload_budget& budget);
    // Made by make() alone.
    zero_chunk(workload_reservation held, bytes::fragmented_buffer bytes)
      : held_(std::move(held))
      , bytes_(std::move(bytes)) {}

    [[nodiscard]] byte_count size() const noexcept { return bytes_.size(); }
    // Its first `bytes`, at most size().
    [[nodiscard]] bytes::fragmented_buffer share(byte_count bytes);

private:
    // Declared first: released after the bytes it pays for.
    workload_reservation held_;
    bytes::fragmented_buffer bytes_;
};
// What the owner of a shard's writers lends them.
using zero_chunk_ptr = seastar::lw_shared_ptr<zero_chunk>;
} // namespace kwaque::storage

namespace kwaque::storage::detail {
// Shares of the zero chunk in one zero-writing request. Every segment with a
// window holds the list of them, which these keep to 1 KiB. On one NVMe device
// a step of 8 MiB, its flush included, takes 3 % longer than with 64; with 16
// it takes 7 % longer.
inline constexpr std::uint64_t zero_write_shares = 32;
static_assert(
  zero_write_shares * bytes::fragmented_buffer::fragment_descriptor_size()
  <= 1_KiB);

// What one zero write executes while in flight beyond its list of shares: its
// coroutine frames and the frame of the writer's that waits for it, the
// runtime's write, and the native file's descriptors of the requests in flight
// at the runtime's write concurrency. A native zero write held at most 16,624
// bytes of it at once, the writer's frame at most 1,408 more.
inline constexpr byte_count zero_write_execution_bytes{20_KiB};

// What one zero-writing request holds of `budget`: the list of its shares and
// what it executes in flight (zero_write_execution_bytes). It stages nothing.
[[nodiscard]] runtime::result<byte_count>
zero_request_charge(const workload_budget& budget);

// Zero-writes [begin, end), each a multiple of the file's write alignment: in
// place where the file system and device offer it, otherwise through bounded
// writes of at most zero_write_shares shares of `chunk`. Each native request
// is one share, borrowed until it completes, and never copied.
[[nodiscard]] seastar::future<runtime::result<void>> zero_fill(
  runtime::file& file,
  zero_chunk& chunk,
  std::uint64_t begin,
  std::uint64_t end,
  codec::cooperative_work& work);

// Allocates [begin, end) whole, then zero-writes it (zero_fill()) and
// flushes it under `metadata`, so that its blocks are written extents inside
// the file's size. The first step that fails is answered, and nothing after
// it is tried.
[[nodiscard]] seastar::future<runtime::result<void>> zero_range(
  runtime::file& file,
  zero_chunk& chunk,
  std::uint64_t begin,
  std::uint64_t end,
  runtime::file::metadata_reservation& metadata,
  codec::cooperative_work& work);
} // namespace kwaque::storage::detail
