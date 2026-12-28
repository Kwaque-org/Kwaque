#pragma once

#include "src/base/error.h"
#include "src/base/units.h"
#include "src/codec/cooperative.h"
#include "src/codec/error.h"
#include "src/codec/limits.h"
#include "src/codec/tests/envelope_decode_test_support.h"
#include "src/runtime/file_position.h"
#include "src/runtime/first_failure.h"
#include "src/storage/log_tail_scan.h"
#include "src/storage/tests/wal_scan_contract.h"

#include <seastar/core/abort_source.hh>
#include <seastar/core/coroutine.hh>
#include <seastar/core/future.hh>

#include <array>
#include <cstddef>
#include <cstdint>
#include <exception>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

// The two passes over a log's last file, over records of a format of their own:
// what they decide depends on what a record says of itself and nothing else.
namespace kwaque::storage::testing::scan_contract {

// Says where it lies, what was durable when it was written, whether it is the
// last of its write, and that it is itself.
struct toy_record final {
    std::uint64_t position, certified, ends_write, use;
    bool operator==(const toy_record&) const = default;
};
inline constexpr std::uint64_t toy_use = 7;
inline std::uint64_t toy_sum(const std::array<std::uint64_t, 4>& of) {
    return of[0] * 3 + of[1] * 5 + of[2] * 11 + of[3] * 13 + 1;
}
inline std::string
toy(const toy_record& of, std::size_t size, bool damaged = false) {
    const std::array fields{of.position, of.certified, of.ends_write, of.use};
    std::string body(size - 32, '\x5a');
    for (std::size_t i = 0; i != fields.size(); ++i)
        codec::testing::envelope_fixture::put_u64(body, 8 * i, fields[i]);
    codec::testing::envelope_fixture::put_u64(
      body, 32, toy_sum(fields) ^ (damaged ? 1 : 0));
    return codec::testing::envelope_fixture::make_envelope(body);
}

struct toy_format final {
    using record = toy_record;
    // Whether passed() is told what the probe leaves behind, and what it was.
    std::vector<std::pair<std::uint64_t, std::string>> left{};
    codec::cooperative_work& work;
    // The record there does not read the first time.
    std::optional<std::uint64_t> misread{};

    static std::uint64_t number(std::string_view bytes, std::size_t at) {
        std::uint64_t value = 0;
        for (std::size_t i = 8; i-- != 0;)
            value = (value << 8U) | static_cast<unsigned char>(bytes[at + i]);
        return value;
    }
    seastar::future<runtime::result<detail::log_object<record>>>
    read(scan_reader& reader, const scan_slot& slot) {
        if (misread == slot.position.value()) {
            misread.reset();
            detail::log_object<record> lie;
            lie.cause = codec::error{errc::corrupt_data};
            co_return lie;
        }
        auto bytes = reader.object();
        if (!bytes) co_return runtime::failure(bytes.error());
        const auto text = flat(*bytes).substr(32);
        const std::array fields{
          number(text, 0), number(text, 8), number(text, 16), number(text, 24)};
        detail::log_object<record> output;
        if (number(text, 32) == toy_sum(fields))
            output.record = record{fields[0], fields[1], fields[2], fields[3]};
        else
            output.cause = codec::error{errc::corrupt_data};
        co_return output;
    }
    [[nodiscard]] static bool
    written_here(const record& of, runtime::file_position at) {
        return of.use == toy_use && of.position == at.value();
    }
    [[nodiscard]] static bool ends_write(const record& of) {
        return of.ends_write != 0;
    }
    [[nodiscard]] static runtime::file_position
    certified_end(const record& of) {
        return runtime::file_position{of.certified};
    }
    seastar::future<runtime::result<void>> passed(
      scan_reader& reader, const scan_slot& slot, runtime::file_position next) {
        const auto begin = slot.position.value();
        auto bytes = co_await reader.bytes(
          byte_count{next.value() - begin}, work);
        if (!bytes) co_return runtime::failure(bytes.error());
        left.emplace_back(begin, flat(*bytes));
        co_return runtime::result<void>{};
    }
};

template<typename Backend, typename Owner, typename Driver>
seastar::future<> log_tails(
  Backend& files,
  Owner&,
  const local_device_spec& spec,
  workload_budget& budget,
  Driver drive) {
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    constexpr std::uint64_t unit = 4096;
    const auto last = [](
                        std::uint64_t at,
                        std::uint64_t certified,
                        bool damaged = false,
                        std::uint64_t use = toy_use) {
        return toy({at, certified, 1, use}, unit, damaged);
    };
    // A record that does not end its write, and the one that goes on from it.
    const auto split = [](std::uint64_t at, std::uint64_t certified) {
        return toy({at, certified, 0, toy_use}, 1000)
               + toy({at + 1000, certified, 1, toy_use}, unit - 1000);
    };
    const std::string zeros(unit, '\0'), garbage(unit, 'x');
    struct tail_case final {
        const char* name;
        std::string bytes;
        log_scan_stop stop;
        std::uint64_t content_end, proven_end;
        std::vector<std::uint64_t> survivals;
        std::uint64_t begin{0};
        bool inside_write{false};
        // A device that answers the second read as it should have the first.
        std::optional<std::uint64_t> misread{};
    };
    const std::array cases{
      tail_case{
        "a whole file",
        last(0, 0) + split(unit, unit),
        log_scan_stop::end,
        2 * unit,
        0,
        {}},
      tail_case{
        "zeros where a write would begin",
        last(0, 0) + zeros,
        log_scan_stop::unwritten,
        unit,
        0,
        {}},
      tail_case{
        "zeros inside a write",
        last(0, 0) + split(unit, unit).substr(0, 1000)
          + std::string(unit - 1000, '\0'),
        log_scan_stop::torn,
        unit,
        // Its first record is whole: what it says was durable was.
        unit,
        {unit}},
      tail_case{
        "the file ends inside a write",
        last(0, 0) + split(unit, unit).substr(0, 1000),
        log_scan_stop::torn,
        unit,
        unit,
        {unit}},
      tail_case{
        "garbage", last(0, 0) + garbage, log_scan_stop::malformed, unit, 0, {}},
      tail_case{
        "a damaged record that nothing proves",
        last(0, 0) + last(unit, unit, true),
        log_scan_stop::corrupt,
        unit,
        0,
        {}},
      tail_case{
        "a damaged record that a later write proves",
        last(0, 0) + last(unit, unit, true) + zeros + last(3 * unit, 2 * unit),
        log_scan_stop::corrupt,
        unit,
        2 * unit,
        {3 * unit}},
      tail_case{
        "a record of another use of the file, then its own",
        last(0, 0) + last(unit, 5 * unit, false, 8) + last(2 * unit, 2 * unit),
        log_scan_stop::foreign,
        unit,
        2 * unit,
        {2 * unit}},
      tail_case{
        "a record read at another place",
        last(0, 0) + last(9 * unit, unit),
        log_scan_stop::foreign,
        unit,
        0,
        {}},
      tail_case{
        "a scan that begins inside a write",
        split(0, 0) + zeros,
        log_scan_stop::unwritten,
        unit,
        1000,
        {},
        1000,
        true},
      tail_case{
        "the last write read whole the second time only",
        last(0, 0) + last(unit, unit),
        log_scan_stop::corrupt,
        unit,
        0,
        {},
        0,
        false,
        unit},
      tail_case{
        "the end of the last write read whole the second time only",
        last(0, 0) + split(unit, unit),
        log_scan_stop::corrupt,
        unit,
        0,
        {},
        0,
        false,
        unit + 1000}};
    const auto path = take(take(local_paths::make(spec.root)).wal(0, wal(1)));
    for (const auto& one : cases) {
        co_await put_wal(files, spec, wal(1), one.bytes, drive);
        auto file = take(co_await drive.lifecycle(files.open(path, {})));
        runtime::first_failure failed;
        std::unique_ptr<scan_reader> reader;
        try {
            const runtime::file_position begin{one.begin},
              end{one.bytes.size()};
            const scan_reader_limits limits{
              .window_bytes = byte_count{unit}, .read_ahead = 1};
            toy_format format{.work = work, .misread = one.misread};
            const auto content = take(
              co_await drive.lifecycle(
                detail::scan_log_content(
                  file,
                  budget,
                  format,
                  begin,
                  end,
                  one.inside_write,
                  limits,
                  work)));
            require(
              content.stop == one.stop
                && content.end.value() == one.content_end,
              one.name);
            std::vector<std::uint64_t> survivals;
            auto visit = [&](const scan_slot& slot, const toy_record& record)
              -> seastar::future<runtime::result<bool>> {
                require(record.position == slot.position.value(), one.name);
                survivals.push_back(record.position);
                co_return true;
            };
            reader = take(
              scan_reader::make(file, budget, content.end, end, limits));
            auto proven = begin;
            const auto probed = co_await drive.lifecycle(
              detail::probe_log_tail(
                *reader,
                format,
                byte_count{unit},
                work,
                content.stopped,
                proven,
                visit));
            if (one.misread) {
                require(
                  !probed && probed.error().code() == errc::io_failure,
                  one.name);
            } else {
                require(take(probed), one.name);
                require(
                  proven.value() == one.proven_end
                    && survivals == one.survivals,
                  one.name);
                // Every byte after the content is passed once, in order.
                auto at = one.content_end;
                for (const auto& [from, bytes] : format.left) {
                    require(
                      from == at
                        && bytes == one.bytes.substr(from, bytes.size()),
                      one.name);
                    at += bytes.size();
                }
                require(at == one.bytes.size(), one.name);
            }
        } catch (...) {
            failed.observe(std::current_exception());
        }
        if (reader) co_await drive.lifecycle(reader->close());
        reader.reset();
        failed.observe(co_await drive.lifecycle(file.close()));
        take(failed.outcome());
    }
}

} // namespace kwaque::storage::testing::scan_contract
