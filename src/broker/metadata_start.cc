#include "src/broker/metadata_start.h"

#include "src/base/error.h"
#include "src/broker/start_verdict.h"
#include "src/metadata/apply.h"
#include "src/metadata/group_machine.h"
#include "src/metadata/objects.h"
#include "src/metadata/objects_held.h"
#include "src/metadata/objects_topic.h"
#include "src/metadata/state_load.h"
#include "src/model/identity.h"
#include "src/raft/journal_files.h"
#include "src/raft/journal_recovery.h"
#include "src/raft/journal_types.h"
#include "src/raft/single_voter.h"
#include "src/runtime/file.h"

#include <fmt/format.h>

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <variant>
#include <vector>

namespace kwaque::broker {
namespace {

std::string_view words(raft::journal_damage_kind kind) noexcept {
    switch (kind) {
    case raft::journal_damage_kind::record:
        return "bytes that are no record of it";
    case raft::journal_damage_kind::file_begin:
        return "a first record that is not its own";
    case raft::journal_damage_kind::foreign_file:
        return "a journal of another shard or another store";
    case raft::journal_damage_kind::seal:
        return "no seal where one was written";
    case raft::journal_damage_kind::footers:
        return "footers that do not read";
    case raft::journal_damage_kind::missing_file:
        return "a file that is not there";
    case raft::journal_damage_kind::file_size:
        return "a file of another size than it was begun with";
    case raft::journal_damage_kind::copied_file:
        return "a second copy of one file";
    }
    return "damage";
}

std::string lost_text(const raft::recovered_journal& found) {
    const auto& report = found.report();
    std::string text;
    for (const auto& group : report.groups) {
        if (!group.lost) continue;
        text = to_text(group.id);
        const auto& groups = found.state().groups;
        const auto held = groups.find(group.id);
        if (group.snapshot && held != groups.end() && held->second->snapshot())
            return text
                   + fmt::format(
                     " lost its snapshot: file={} position={}",
                     raft::snapshot_file_name(
                       {held->second->replica(),
                        held->second->snapshot()->snapshot.last_index,
                        group.snapshot->file})
                       .value(),
                     group.snapshot->position.value());
        if (group.missing)
            text += fmt::format(
              " lost its entries {} to {}",
              group.missing->first.value(),
              group.missing->last.value());
        else
            text += " does not agree with its log";
        break;
    }
    if (!report.damage.empty()) {
        if (!text.empty()) text += "; ";
        text += to_text(report.damage.front());
        if (report.damages > 1)
            text += fmt::format(
              ", the first of {} damaged places", report.damages);
    }
    return text.empty() ? "it does not hold what it says was durable" : text;
}

} // namespace

std::vector<raft::group_id> groups_of(const metadata_shard& of) {
    std::vector<raft::group_id> groups;
    groups.reserve(of.ring_size / of.shards + 2);
    for (std::uint64_t vnode = of.shard; vnode < of.ring_size;
         vnode += of.shards)
        groups.push_back(
          {raft::group_kind::vnode, static_cast<std::uint32_t>(vnode)});
    groups.push_back({raft::group_kind::shard_catalog, of.shard});
    return groups;
}

namespace {
// As an operator is shown it, and gives it.
std::string uuid_text(const model::topic_id& of) {
    std::string text;
    for (const auto octet : of.bytes()) {
        if (
          text.size() == 8 || text.size() == 13 || text.size() == 18
          || text.size() == 23)
            text += '-';
        text += fmt::format("{:02x}", octet);
    }
    return text;
}
} // namespace

std::string to_text(const raft::group_id& group) {
    return fmt::format(
      "{} {}",
      group.kind == raft::group_kind::vnode ? "vnode" : "the catalog of shard",
      group.number);
}
std::string cause_text(const runtime::operation_error& why) {
    const auto reason = start_error_action(why, start_call::journal).reason;
    return reason == start_reason::start ? error_text(why)
                                         : std::string{to_string(reason)};
}
std::string to_text(const raft::journal_damage& damage) {
    return fmt::format(
      "file={} sequence={} position={} bytes={}: {}",
      damage.file ? std::string{raft::journal_file_name(*damage.file).value()}
                  : std::string{"none"},
      damage.sequence,
      damage.position.value(),
      damage.bytes.value(),
      words(damage.kind));
}

std::optional<std::uint32_t>
fullest_that_does_not_fit(std::span<const metadata_read> read) noexcept {
    const auto fullest = std::ranges::max_element(
      read, {}, [](const metadata_read& of) { return of.memory.held; });
    if (fullest == read.end() || fullest->memory.fits()) return std::nullopt;
    return static_cast<std::uint32_t>(fullest - read.begin());
}

std::string
metadata_memory_text(std::uint32_t shard, const metadata_memory& of) {
    return fmt::format(
      "shard={} reason={}: the shard's metadata holds {} bytes in memory, and "
      "with the memory that the shard is given now it may start with {} at the "
      "most",
      shard,
      to_string(start_reason::budget),
      of.held.value(),
      of.most.value());
}

std::string place_text(const runtime::operation_error& why) {
    using enum runtime::operation_context_key;
    std::optional<std::uint64_t> file, at;
    for (std::size_t i = 0; i != why.context_size(); ++i) {
        const auto field = *why.context_at(i);
        if (field.key == stable_id) file = field.value;
        if (field.key == position) at = field.value;
    }
    if (!file || !at) return {};
    return fmt::format(
      "file={} position={}: ",
      raft::journal_file_name(static_cast<std::uint32_t>(*file)).value(),
      *at);
}

metadata_refusal refused_metadata(
  const metadata_shard& shard,
  start_verdict verdict,
  const runtime::file_path& of,
  std::string_view why) {
    return {
      verdict,
      fmt::format(
        "shard={} reason={} path={}: {}",
        shard.shard,
        to_string(verdict.reason),
        of.value(),
        why)};
}

std::optional<metadata_refusal> judge_metadata(
  const raft::recovered_journal& found,
  const metadata::group_machine& machine,
  const metadata_shard& of,
  const runtime::file_path& directory) {
    const auto refused =
      [&](start_action action, start_reason reason, const std::string& why) {
          return refused_metadata(of, {action, reason}, directory, why);
      };
    using enum start_action;
    const auto refused_state = [&](const metadata::refused_state& what) {
        const auto* command = std::get_if<metadata::command_defect>(&what.why);
        const auto* snapshot = std::get_if<metadata::snapshot_defect>(
          &what.why);
        const bool unknown = command
                               ? *command == metadata::command_defect::unknown
                               : *snapshot
                                   == metadata::snapshot_defect::unknown_class;
        return refused(
          not_configured,
          unknown   ? start_reason::unsupported_format
          : command ? start_reason::refused_command
                    : start_reason::refused_snapshot,
          command ? fmt::format(
                      "{} holds a command at index {} that {}",
                      to_text(what.group),
                      what.at.value(),
                      metadata::to_string(*command))
                  : fmt::format(
                      "{} has a snapshot at index {} that {}",
                      to_text(what.group),
                      what.at.value(),
                      metadata::to_string(*snapshot)));
    };
    const auto& report = found.report();
    const auto& held = found.state().groups;
    // What is said of the ring comes before what is lost: the damage of a
    // journal that the configuration does not describe is not known yet.
    for (const auto& [id, log] : held) {
        const auto* state = machine.find(id);
        if (!state) continue;
        const auto* vnode = std::get_if<metadata::vnode_identity>(
          &state->identity);
        if (vnode && vnode->ring_size != of.ring_size)
            return refused(
              not_configured,
              start_reason::ring_size,
              fmt::format(
                "the store was made with a ring of {} vnodes, and "
                "metadata.ring_size is {}",
                vnode->ring_size,
                of.ring_size));
    }
    if (report.outside_ring)
        return refused(
          not_configured,
          start_reason::ring_size,
          fmt::format(
            "the store holds {}, which a ring of metadata.ring_size={} has not",
            to_text(*report.outside_ring),
            of.ring_size));
    if (report.verdict == raft::journal_verdict::lost)
        return refused(
          damage,
          std::ranges::contains(
            report.damage,
            raft::journal_damage_kind::missing_file,
            &raft::journal_damage::kind)
            ? start_reason::missing
            : start_reason::store_content,
          lost_text(found));
    if (const auto& what = machine.refused()) return refused_state(*what);
    const auto expected = groups_of(of);
    for (const auto& id : expected)
        if (!held.contains(id) || !machine.find(id))
            return refused(
              damage,
              start_reason::groups,
              to_text(id) + " belongs to it and is not there");
    for (const auto& [id, log] : held) {
        if (!std::ranges::binary_search(expected, id))
            return refused(
              damage,
              start_reason::groups,
              to_text(id) + " is there and belongs to another shard");
        if (!raft::sole_member(*log, of.broker))
            return refused(
              not_configured,
              start_reason::unsupported_format,
              to_text(id) + " has members that this build does not run with");
    }
    // A topic keeps the largest batch that it was ever allowed, and its
    // segments may hold one: no shard's storage may be made for less.
    for (const auto& id : expected) {
        const metadata::topic* larger = nullptr;
        machine.objects(id)->topics.each(
          std::nullopt,
          [&](const model::topic_id&, const metadata::topic& one) {
              if (
                one.largest_batch
                > (larger ? larger->largest_batch : of.maximum_batch))
                  larger = &one;
              return true;
          });
        if (larger)
            return refused(
              not_configured,
              start_reason::configuration,
              fmt::format(
                "topic {} ({}) was allowed batches of up to {} bytes, and "
                "storage.maximum_batch_bytes is {}",
                larger->name.text(),
                uuid_text(larger->id),
                larger->largest_batch.value(),
                of.maximum_batch.value()));
    }
    return std::nullopt;
}

} // namespace kwaque::broker
