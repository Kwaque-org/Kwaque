#include "src/raft/journal_files.h"

#include "src/base/invariant.h"
#include "src/runtime/first_failure.h"
#include "src/storage/local_paths.h"

#include <seastar/core/coroutine.hh>

#include <array>
#include <charconv>
#include <cstddef>
#include <exception>
#include <format>
#include <string>
#include <utility>

namespace kwaque::raft {
namespace {
constexpr std::string_view name_prefix = "journal-";
constexpr std::string_view temporary_suffix = ".tmp";

std::string name_of(std::uint32_t number) {
    KWAQUE_INVARIANT(
      invariant_id{"KQ-JOURNAL-FILE-NUMBER"},
      number < journal_files_max,
      "a journal has no file of this number");
    constexpr std::string_view digits = "0123456789abcdef";
    std::string name{name_prefix};
    name += digits[number / 16];
    name += digits[number % 16];
    return name;
}
} // namespace

runtime::file_name journal_file_name(std::uint32_t number) {
    return runtime::file_name::make(name_of(number)).value();
}
runtime::file_name journal_temporary_name(std::uint32_t number) {
    return runtime::file_name::make(
             name_of(number) + std::string{temporary_suffix})
      .value();
}

std::optional<parsed_journal_name> parse_journal_name(std::string_view name) {
    const bool temporary = name.ends_with(temporary_suffix);
    if (temporary) name.remove_suffix(temporary_suffix.size());
    if (!name.starts_with(name_prefix)) return std::nullopt;
    name.remove_prefix(name_prefix.size());
    std::uint32_t number = 0;
    const auto* end = name.data() + name.size();
    const auto read = std::from_chars(name.data(), end, number, 16);
    // One spelling a file.
    if (
      read.ec != std::errc{} || read.ptr != end || number >= journal_files_max
      || std::string{name_prefix} + std::string{name} != name_of(number))
        return std::nullopt;
    return parsed_journal_name{number, temporary};
}

namespace {
constexpr std::string_view snapshot_prefix{"snapshot-"};
constexpr std::size_t replica_digits = 2 * replica_incarnation_id::width;
constexpr std::size_t snapshot_name_bytes = snapshot_prefix.size() + 1 + 1 + 8
                                            + 1 + replica_digits + 1 + 16 + 1
                                            + 4;

std::optional<std::uint64_t> hexadecimal(std::string_view text) noexcept {
    std::uint64_t value = 0;
    const auto* end = text.data() + text.size();
    const auto read = std::from_chars(text.data(), end, value, 16);
    if (read.ec != std::errc{} || read.ptr != end) return std::nullopt;
    return value;
}
std::optional<replica_incarnation_id>
replica_of(std::string_view digits) noexcept {
    std::array<std::uint8_t, replica_incarnation_id::width> bytes{};
    for (std::size_t i = 0; i != bytes.size(); ++i) {
        const auto byte = hexadecimal(digits.substr(2 * i, 2));
        if (!byte) return std::nullopt;
        bytes[i] = static_cast<std::uint8_t>(*byte);
    }
    const auto made = replica_incarnation_id::make(bytes);
    return made ? std::optional{*made} : std::nullopt;
}
} // namespace

runtime::file_name snapshot_file_name(const snapshot_file& of) {
    KWAQUE_INVARIANT(
      invariant_id{"KQ-SNAPSHOT-NAME"},
      is_valid(of.of.group) && !of.of.replica.is_nil()
        && of.last_index.value() != 0 && of.ordinal < snapshot_files_max,
      "a snapshot file of no snapshot was named");
    std::string replica;
    for (const auto byte : of.of.replica.bytes())
        replica += std::format("{:02x}", static_cast<unsigned>(byte));
    return runtime::file_name::make(
             std::format(
               "{}{:x}-{:08x}-{}-{:016x}-{:04x}",
               snapshot_prefix,
               static_cast<unsigned>(of.of.group.kind),
               of.of.group.number,
               replica,
               of.last_index.value(),
               of.ordinal))
      .value();
}

std::optional<parsed_snapshot_name> parse_snapshot_name(std::string_view name) {
    if (!name.starts_with(snapshot_prefix) || name.size() < snapshot_name_bytes)
        return std::nullopt;
    const auto base = name.substr(0, snapshot_name_bytes);
    // Its fields, each of a width of its own behind the one before it.
    std::size_t at = snapshot_prefix.size();
    const auto field = [&](std::size_t width) {
        return base.substr(std::exchange(at, at + width + 1), width);
    };
    const auto kind = hexadecimal(field(1)), number = hexadecimal(field(8));
    const auto replica = replica_of(field(replica_digits));
    const auto index = hexadecimal(field(16)), ordinal = hexadecimal(field(4));
    if (!kind || !number || !replica || !index || !ordinal) return std::nullopt;
    const snapshot_file file{
      {{static_cast<group_kind>(*kind), static_cast<std::uint32_t>(*number)},
       *replica},
      log_index{*index},
      static_cast<std::uint32_t>(*ordinal)};
    if (
      !is_valid(file.of.group) || *index == 0 || *ordinal >= snapshot_files_max)
        return std::nullopt;
    // One spelling a file.
    const auto whole = snapshot_file_name(file);
    if (whole.value() != base) return std::nullopt;
    if (name.size() == base.size()) return parsed_snapshot_name{file, false};
    if (!storage::parse_local_temporary_name(name, whole)) return std::nullopt;
    return parsed_snapshot_name{file, true};
}

std::uint64_t journal_first_write_max(
  storage::storage_alignment alignment, std::uint32_t groups) {
    const auto unit = alignment.bytes().value();
    const auto bytes = journal_file_header_bytes.value()
                       + groups * journal_summary_bytes_max.value();
    return (bytes + unit - 1) / unit * unit;
}

runtime::result<storage::workload_charge> journal_handles_charge(
  const storage::workload_budget& budget, const journal_config& config) {
    return storage::reservation_units(
      budget, journal_handles_bytes, journal_start_handles(config));
}

seastar::future<runtime::result<void>>
close_files(std::vector<journal_file>& files) noexcept {
    runtime::first_failure failed;
    for (auto& file : files) {
        try {
            failed.observe(co_await file.file.close());
        } catch (...) {
            failed.observe(std::current_exception());
        }
    }
    files.clear();
    co_return storage::detail::settled(failed);
}

} // namespace kwaque::raft
