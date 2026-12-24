#pragma once

#include "src/base/units.h"
#include "src/bytes/fragmented_buffer.h"
#include "src/runtime/error.h"
#include "src/runtime/file.h"
#include "src/runtime/stall_watch.h"

#include <seastar/core/coroutine.hh>
#include <seastar/core/future.hh>

#include <cstddef>
#include <optional>
#include <span>
#include <string>
#include <utility>

namespace kwaque::storage {

// The idle probe of one store device: its probe file and the device's native
// write alignment, the block it overwrites.
struct idle_probe_spec final {
    runtime::file_path path;
    byte_count block;
};

// Whether any shard has a write-side operation in flight on `device`.
[[nodiscard]] inline bool device_written(
  const runtime::stall_stamps& stamps, std::size_t device) noexcept {
    for (std::uint32_t shard = 0; shard != stamps.shards(); ++shard) {
        const auto* stamp = stamps.at(shard, device);
        if (
          stamp != nullptr
          && stamp->start.load(std::memory_order_relaxed)
               != runtime::no_file_operation_in_flight)
            return true;
    }
    return false;
}

// The stall judge's probe of a device that carries only reads, or nothing:
// one block of the device's probe file, written when the probe was made, is
// overwritten in place with O_DSYNC through the device's file flight, so a
// device that stalls with no write-side traffic is judged and ended as one
// with it is. The block is already allocated, so the overwrite needs no space
// and a full device never fails it. Its owner calls touch() once a period on
// a device no shard is writing to (device_written()).
class idle_probe final {
public:
    idle_probe(idle_probe&&) noexcept = default;
    idle_probe& operator=(idle_probe&&) = delete;
    idle_probe(const idle_probe&) = delete;
    idle_probe& operator=(const idle_probe&) = delete;

    // Opens `path` through `files` for synchronous writes and writes its first
    // `block` bytes, zeroes, which every later touch() overwrites. A refusal,
    // for space or anything else, leaves no probe: the caller reports the
    // device as probed by its own writes only. `block` is the device's write
    // alignment. Throws bad_alloc.
    template<typename Backend>
    [[nodiscard]] static seastar::future<runtime::result<idle_probe>>
    make(Backend& files, runtime::file_path path, byte_count block) {
        auto zeroes = bytes::fragmented_buffer::copy_of(
          std::span<const char>{std::string(block.value(), '\0')});
        if (!zeroes)
            co_return runtime::failure(
              runtime::operation_error{
                errc::resource_exhausted, runtime::operation_kind::file});
        auto opened = co_await files.open(
          std::move(path),
          {.access = runtime::file_access::read_write,
           .create = true,
           .synchronous = true});
        if (!opened) co_return runtime::failure(opened.error());
        idle_probe probe{std::move(*opened), std::move(*zeroes)};
        if (auto written = co_await probe.touch(); !written) {
            static_cast<void>(co_await probe.close());
            co_return runtime::failure(written.error());
        }
        co_return std::move(probe);
    }

    // Overwrites the block in place: one write-side operation in the device's
    // flight, which allocates nothing on the device.
    [[nodiscard]] seastar::future<runtime::result<void>> touch() {
        auto data = block_.share();
        const auto length = data.size();
        auto written = co_await file_.write(
          runtime::file_position{}, std::move(data));
        if (!written) co_return runtime::failure(written.error());
        if (*written != length)
            co_return runtime::failure(
              runtime::operation_error{
                errc::io_failure, runtime::operation_kind::file});
        co_return runtime::result<void>{};
    }

    // Closes the file. Its owner removes it when it releases the device.
    [[nodiscard]] seastar::future<runtime::result<void>> close() {
        return file_.close();
    }

private:
    idle_probe(runtime::file file, bytes::fragmented_buffer block) noexcept
      : file_(std::move(file))
      , block_(std::move(block)) {}

    runtime::file file_;
    bytes::fragmented_buffer block_;
};

} // namespace kwaque::storage
