#pragma once

#include "src/base/units.h"
#include "src/codec/cooperative.h"
#include "src/codec/error.h"
#include "src/runtime/error.h"
#include "src/runtime/file.h"
#include "src/runtime/file_position.h"
#include "src/runtime/first_failure.h"
#include "src/storage/local_paths.h"
#include "src/storage/storage_scan.h"
#include "src/storage/workload_budget.h"

#include <seastar/core/coroutine.hh>
#include <seastar/core/future.hh>

#include <algorithm>
#include <concepts>
#include <cstdint>
#include <exception>
#include <optional>
#include <utility>

// The two passes over the file a log was left in, which nothing says the end
// of. A write is one or more records, the last of which says that it is; every
// record says how much of its file was durable when it was written.
namespace kwaque::storage {

// Why one file's content ends where it does.
enum class log_scan_stop : std::uint8_t {
    // Content runs exactly to the scan end.
    end,
    // An all-zero prefix: unwritten, zero-written or reverted space.
    unwritten,
    // A prefix, header or record extends past the file end.
    torn,
    corrupt,
    // Garbage, or an integrity-valid record with malformed content.
    malformed,
    // Integrity-valid bytes of another family, file, position or layout.
    foreign,
};

} // namespace kwaque::storage

namespace kwaque::storage::detail {

// One object of a log file: an intact record, or why its bytes are none.
template<typename Record>
struct log_object final {
    std::optional<Record> record;
    std::optional<codec::error> cause;
};

// What one log's records say, to passes that know no format.
template<typename Format>
concept log_format = requires(
  Format& format,
  scan_reader& reader,
  const scan_slot& slot,
  const typename Format::record& record) {
    // Reads the object `reader` stands at. An error is the device's or a
    // limit's, never damage.
    {
        format.read(reader, slot)
    } -> std::same_as<
      seastar::future<runtime::result<log_object<typename Format::record>>>>;
    // Whether the record is one written at that position of this file, in this
    // use of it.
    { format.written_here(record, slot.position) } -> std::same_as<bool>;
    { format.ends_write(record) } -> std::same_as<bool>;
    { format.certified_end(record) } -> std::same_as<runtime::file_position>;
};
// A format that looks at the bytes behind the content too, which hold no record
// of it: told of each place that is passed, up to the next.
template<typename Format>
concept passing_log_format
  = log_format<Format>
    && requires(
      Format& format,
      scan_reader& reader,
      const scan_slot& slot,
      runtime::file_position next) {
           {
               format.passed(reader, slot, next)
           } -> std::same_as<seastar::future<runtime::result<void>>>;
       };

struct log_content final {
    runtime::file_position end;
    // Where the object was looked for that is no content.
    runtime::file_position stopped;
    log_scan_stop stop{log_scan_stop::end};
    std::optional<codec::error> cause;
};

// Whether a decode that ended with `code` refused the bytes, and found nothing
// wrong with them.
[[nodiscard]] constexpr bool refuses_bytes(errc code) noexcept {
    return code == errc::unsupported_format || code == errc::resource_exhausted
           || code == errc::aborted || code == errc::invalid_argument;
}
// Of an object whose envelope is whole and whose decode found it wrong.
[[nodiscard]] inline log_scan_stop stop_of(const codec::error& cause) noexcept {
    switch (cause.code()) {
    case errc::corrupt_data:
        return log_scan_stop::corrupt;
    case errc::wrong_context:
        return log_scan_stop::foreign;
    default:
        return log_scan_stop::malformed;
    }
}
[[nodiscard]] constexpr log_scan_stop
stop_of(scan_slot_kind kind, bool inside_write) noexcept {
    switch (kind) {
    // Zeros where a write would begin are unwritten space; inside a write, or
    // the file ending there, they are a tear.
    case scan_slot_kind::end:
        return inside_write ? log_scan_stop::torn : log_scan_stop::end;
    case scan_slot_kind::zero:
        return inside_write ? log_scan_stop::torn : log_scan_stop::unwritten;
    case scan_slot_kind::torn:
        return log_scan_stop::torn;
    case scan_slot_kind::corrupt:
        return log_scan_stop::corrupt;
    case scan_slot_kind::object:
    case scan_slot_kind::malformed:
        break;
    }
    return log_scan_stop::malformed;
}

// Reads the file from `begin` to `end` up to its first damage and returns the
// end of its last complete write. `inside_write` says that `begin` is not where
// a write begins.
template<log_format Format>
seastar::future<runtime::result<log_content>> scan_log_content(
  runtime::file& file,
  workload_budget& budget,
  Format& format,
  runtime::file_position begin,
  runtime::file_position end,
  bool inside_write,
  scan_reader_limits limits,
  codec::cooperative_work& work) {
    auto made = scan_reader::make(file, budget, begin, end, limits);
    if (!made) co_return runtime::failure(made.error());
    auto reader = std::move(*made);
    log_content output{begin, begin};
    bool open = inside_write;
    runtime::first_failure failed;
    try {
        for (;;) {
            auto slot = co_await reader->next(work);
            if (!slot) {
                failed.observe(slot);
                break;
            }
            output.stopped = slot->position;
            if (slot->kind != scan_slot_kind::object) {
                output.cause = slot->cause;
                output.stop = stop_of(slot->kind, open);
                break;
            }
            const auto read = co_await format.read(*reader, *slot);
            if (!read) {
                failed.observe(read);
                break;
            }
            if (!read->record) {
                output.cause = read->cause;
                output.stop = stop_of(*read->cause);
                break;
            }
            if (!format.written_here(*read->record, slot->position)) {
                output.stop = log_scan_stop::foreign;
                break;
            }
            if (auto moved = reader->advance(); !moved) {
                failed.observe(moved);
                break;
            }
            open = !format.ends_write(*read->record);
            if (!open) output.end = reader->position();
        }
    } catch (...) {
        failed.observe(std::current_exception());
    }
    co_await reader->close();
    if (failed.failed()) {
        auto error = failed.outcome();
        co_return runtime::failure(error.error());
    }
    co_return output;
}

// Reads a file after its content to the reader's end, once, for intact records
// of its own at their own positions: each raises `proven_end` by what it says
// was durable, and is visited. A later write proves the ones before it, so
// damage below that end is no tear. False once the visitor stops. `stopped` is
// where scan_log_content() found no content over the same bytes: a record there
// is an error of the device, which gave two answers, and what is written over
// on the first of them may have been reported.
template<log_format Format, typename Visitor>
seastar::future<runtime::result<bool>> probe_log_tail(
  scan_reader& reader,
  Format& format,
  byte_count alignment,
  codec::cooperative_work& work,
  std::optional<runtime::file_position> stopped,
  runtime::file_position& proven_end,
  Visitor& visit) {
    const auto unit = alignment.value();
    for (;;) {
        auto slot = co_await reader.next(work);
        if (!slot) co_return runtime::failure(slot.error());
        if (slot->kind == scan_slot_kind::end) co_return true;
        const bool object = slot->kind == scan_slot_kind::object;
        const runtime::file_position next{std::min(
          reader.end().value(),
          object
            ? slot->position.value() + slot->prefix->encoded_bytes().value()
            : (slot->position.value() / unit + 1) * unit)};
        if constexpr (passing_log_format<Format>)
            if (auto seen = co_await format.passed(reader, *slot, next); !seen)
                co_return runtime::failure(seen.error());
        if (object) {
            const auto read = co_await format.read(reader, *slot);
            if (!read) co_return runtime::failure(read.error());
            const auto& seen = read->record;
            if (seen && format.written_here(*seen, slot->position)) {
                if (slot->position == stopped)
                    co_return runtime::failure(path_error(errc::io_failure));
                proven_end = std::max(proven_end, format.certified_end(*seen));
                auto proceed = co_await visit(*slot, *seen);
                if (!proceed) co_return runtime::failure(proceed.error());
                if (!*proceed) co_return false;
            }
        }
        if (auto moved = reader.skip_to(next); !moved)
            co_return runtime::failure(moved.error());
    }
}

} // namespace kwaque::storage::detail
