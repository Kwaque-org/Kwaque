#include "src/raft/journal_batch.h"

#include "src/base/error.h"
#include "src/base/invariant.h"
#include "src/raft/journal_error.h"
#include "src/runtime/file_position.h"

#include <algorithm>
#include <concepts>
#include <cstddef>
#include <memory>
#include <optional>
#include <utility>
#include <variant>

namespace kwaque::raft {
namespace {

runtime::result<std::uint64_t>
size_of(const journal_fixed_record& record, const journal_file_context& file) {
    const auto size = journal_record_bytes(
      record,
      file,
      runtime::file_position{file.alignment.bytes().value()},
      false);
    if (!size) return refused(size.error().code());
    return size->value();
}

runtime::result<std::uint64_t> prepare_entries(
  journal_change& change,
  const appended_entries& append,
  const journal_file_context& file) {
    const auto entries = append.entries;
    if (entries.empty()) return refused(errc::invalid_argument);
    std::uint64_t bytes = 0;
    std::size_t records = 0;
    for (std::size_t at = 0; at < entries.size();
         at += journal_record_entries_max) {
        const auto part = entries.subspan(
          at,
          std::min<std::size_t>(
            journal_record_entries_max, entries.size() - at));
        const auto size = journal_entries_bytes(
          part,
          file,
          runtime::file_position{file.alignment.bytes().value()},
          false);
        if (!size) return refused(size.error().code());
        bytes += size->value();
        ++records;
    }
    // No more records begin in a change than it would take alone, whatever
    // others' entries its first one goes on from.
    change.records.reserve(records);
    while (change.records.size() != records)
        change.records.push_back(
          std::make_unique<record_history::place>(log_index{}, record_place{}));
    log_term before;
    for (std::size_t i = 0; i != entries.size(); ++i) {
        const auto& entry = entries[i];
        if (entry.term < before) return refused(errc::invalid_argument);
        if (entry.term != before)
            change.terms.push_back(
              std::make_unique<term_history::place>(log_index{i}, entry.term));
        before = entry.term;
        if (entry.kind != entry_kind::configuration) continue;
        auto configuration = decode_configuration_entry(*entry.data);
        if (!configuration) return refused(errc::invalid_argument);
        change.configurations.push_back(
          std::make_unique<configuration_history::place>(
            log_index{i}, std::move(*configuration)));
    }
    return bytes;
}

runtime::result<std::uint64_t> prepare_marker(
  journal_change& change,
  const snapshot_marker& marker,
  const journal_file_context& file) {
    const bool installed = marker.kind == snapshot_marker_kind::installed;
    if (
      (!installed && marker.kind != snapshot_marker_kind::taken)
      || marker.chain == empty_chain || marker.group != change.group->id()
      || !validate_snapshot_reference(marker.snapshot))
        return refused(errc::invalid_argument);
    if (installed)
        change.configurations.push_back(
          std::make_unique<configuration_history::place>(
            marker.snapshot.last_index, marker.configuration));
    return size_of(marker, file);
}
} // namespace

journal_batch::~journal_batch() {
    KWAQUE_INVARIANT(
      invariant_id{"KQ-JOURNAL-BATCH-REPORTED"},
      state_ != state::accepted,
      "a batch was destroyed after it was accepted and before its report");
}

void journal_batch::add(group_log_ptr group, journal_change::kinds what) {
    // An accepted change is linked where it stands.
    KWAQUE_INVARIANT(
      invariant_id{"KQ-JOURNAL-BATCH-BUILT"},
      state_ == state::built,
      "a change was added to a batch that was accepted");
    changes_.emplace_back(std::move(group), std::move(what));
}
void journal_batch::append(
  group_log_ptr group, std::span<const journal_entry_view> entries) {
    add(std::move(group), appended_entries{std::nullopt, entries});
}
void journal_batch::append_at(
  group_log_ptr group,
  log_index first,
  std::span<const journal_entry_view> entries) {
    add(std::move(group), appended_entries{first, entries});
}
void journal_batch::carry(
  group_log_ptr group,
  log_index first,
  std::span<const journal_entry_view> entries,
  std::uint64_t replacements) {
    add(std::move(group), appended_entries{first, entries, replacements});
}
void journal_batch::put_hard_state(group_log_ptr group, hard_state state) {
    add(std::move(group), state);
}
void journal_batch::mark_snapshot(group_log_ptr group, snapshot_marker marker) {
    add(std::move(group), std::make_unique<snapshot_marker>(std::move(marker)));
}
void journal_batch::compact(group_log_ptr group, log_index index) {
    const auto id = group->id();
    add(std::move(group), group_compaction{id, index, log_term{}, empty_chain});
}
void journal_batch::clean(group_log_ptr group) {
    const auto id = group->id();
    add(std::move(group), group_clean{id});
}

runtime::result<void> journal_batch::prepare(const journal_file_context& file) {
    if (state_ != state::built || changes_.empty())
        return refused(errc::invalid_argument);
    record_bytes_ = opening_bytes_ = 0;
    std::uint64_t charged = 0;
    const group_log* before = nullptr;
    for (auto& change : changes_) {
        if (!change.group) return refused(errc::invalid_argument);
        const auto id = change.group->id();
        change.records.clear();
        change.terms.clear();
        change.configurations.clear();
        const auto bytes = std::visit(
          [&]<typename T>(const T& what) -> runtime::result<std::uint64_t> {
              if constexpr (std::same_as<T, appended_entries>)
                  return prepare_entries(change, what, file);
              else if constexpr (std::same_as<T, hard_state>)
                  return size_of(hard_state_record{id, what}, file);
              else if constexpr (std::same_as<T, marked_snapshot>)
                  return prepare_marker(change, *what, file);
              else
                  return size_of(what, file);
          },
          change.what);
        if (!bytes) return runtime::failure(bytes.error());
        record_bytes_ += *bytes;
        if (change.group.get() != before)
            opening_bytes_ += journal_hard_state_bytes.value();
        before = change.group.get();
        charged += change.records.size() * record_place_charge.value()
                   + change.terms.size() * term_place_charge.value();
        for (const auto& place : change.configurations)
            charged += configuration_place_charge(place->value).value();
    }
    places_charge_ = byte_count{charged};
    return {};
}

std::uint64_t journal_batch::bytes() const noexcept {
    auto total = record_bytes_;
    const group_log* before = nullptr;
    for (const auto& change : changes_) {
        if (change.group.get() != before && change.group->opens())
            total += journal_hard_state_bytes.value();
        before = change.group.get();
    }
    return total;
}

} // namespace kwaque::raft
