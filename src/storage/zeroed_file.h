#pragma once

#include "src/base/units.h"
#include "src/codec/cooperative.h"
#include "src/runtime/error.h"
#include "src/runtime/file.h"
#include "src/runtime/first_failure.h"
#include "src/storage/device_latch.h"
#include "src/storage/local_paths.h"
#include "src/storage/zero_fill.h"

#include <seastar/core/coroutine.hh>
#include <seastar/core/future.hh>

#include <exception>
#include <optional>
#include <utility>

namespace kwaque::storage::detail {

// Unlinks a file its owner made and let go, with no directory sync: whether it
// is gone.
template<runtime::file_system_backend Backend>
seastar::future<bool> unmake_file(
  Backend& files, device_latch_ptr latch, const runtime::file_path& path) {
    co_return bool(latched(latch, co_await unlink_file(files, path)));
}

// A fresh file at `path` of `bytes`: created exclusively, its whole range
// allocated, then zero-written and flushed (zero_range()), and closed on every
// path. One whose making failed once it was created is unlinked
// (unmake_file()); `left` is set when that unlink failed too.
template<runtime::file_system_backend Backend>
seastar::future<runtime::result<void>> make_zeroed_file(
  Backend& files,
  device_latch_ptr latch,
  const runtime::file_path& path,
  byte_count bytes,
  byte_count write_allocation,
  zero_chunk& zeros,
  codec::cooperative_work& work,
  bool& left) {
    auto opened = latched(
      latch,
      co_await files.open(
        path,
        {.access = runtime::file_access::read_write,
         .create = true,
         .exclusive = true}));
    if (!opened) co_return runtime::failure(opened.error());
    runtime::first_failure failed;
    {
        auto file = std::move(*opened);
        try {
            do {
                if (
                  auto limited = file.limit_write_allocation(write_allocation);
                  !limited) {
                    failed.observe(limited);
                    break;
                }
                auto unit = file.try_reserve_metadata();
                if (!unit) {
                    failed.observe(unit);
                    break;
                }
                failed.observe(latched(
                  latch,
                  co_await zero_range(
                    file, zeros, 0, bytes.value(), *unit, work)));
            } while (false);
        } catch (...) {
            failed.observe(std::current_exception());
        }
        try {
            failed.observe(co_await file.close());
        } catch (...) {
            failed.observe(std::current_exception());
        }
    }
    if (!failed.failed()) co_return runtime::result<void>{};
    left = !co_await unmake_file(files, latch, path);
    co_return settled(failed);
}

} // namespace kwaque::storage::detail
