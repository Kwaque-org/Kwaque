#include "src/raft/journal_files.h"

#include "src/base/invariant.h"

#include <charconv>
#include <string>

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

std::uint64_t journal_first_write_max(
  storage::storage_alignment alignment, std::uint32_t groups) {
    const auto unit = alignment.bytes().value();
    const auto bytes = journal_file_header_bytes.value()
                       + groups * journal_summary_bytes_max.value();
    return (bytes + unit - 1) / unit * unit;
}

} // namespace kwaque::raft
