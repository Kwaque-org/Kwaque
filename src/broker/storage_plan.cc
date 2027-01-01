#include "src/broker/storage_plan.h"

#include "src/admin/admin_limits.h"
#include "src/base/error.h"
#include "src/base/metric_schema.h"
#include "src/base/readiness.h"
#include "src/broker/fatal_action.h"
#include "src/broker/start_verdict.h"
#include "src/bytes/allocation_profile.h"
#include "src/codec/limits.h"
#include "src/storage/local_root.h"

#include <seastar/util/defer.hh>

#include <array>
#include <cerrno>
#include <chrono>
#include <cstdint>
#include <dirent.h>
#include <limits>
#include <string>
#include <string_view>
#include <system_error>
#include <tuple>
#include <utility>
#include <variant>
#include <vector>

namespace kwaque::broker {

// The parser's bounds are the storage engine's own.
static_assert(
  config::maximum_consume_streams_bound == storage::maximum_consume_streams);
static_assert(config::max_bootstrap_devices == storage::maximum_local_devices);
// As many devices have a stamp, a readiness bit and a metric label.
static_assert(
  storage::maximum_local_devices == runtime::stall_stamps::devices
  && storage::maximum_local_devices == readiness_device_count
  && storage::maximum_local_devices == metric_device_label_values.size());

namespace {

using resource::workload_class;
using storage::engine_budget;
using storage::engine_need;
using storage::engine_unit;
using storage::workload_budget;
using storage::workload_budget_limits;

workload_class class_of(engine_budget budget) noexcept {
    switch (budget) {
    case engine_budget::metadata:
        return workload_class::metadata;
    case engine_budget::maintenance:
        return workload_class::maintenance;
    case engine_budget::appends:
    case engine_budget::readers:
    case engine_budget::lease:
    case engine_budget::shared:
        return workload_class::foreground_protocol;
    }
    return workload_class::foreground_protocol;
}

std::string_view budget_name(engine_budget budget) noexcept {
    switch (budget) {
    case engine_budget::appends:
        return "appends";
    case engine_budget::readers:
        return "readers";
    case engine_budget::metadata:
        return "metadata";
    case engine_budget::maintenance:
        return "maintenance";
    case engine_budget::lease:
        return "start lease";
    case engine_budget::shared:
        return "start beside the owners";
    }
    return "unknown";
}

std::string_view need_name(engine_need need) noexcept {
    switch (need) {
    case engine_need::writable_segment:
        return "one writable segment";
    case engine_need::seal:
        return "one seal of a failed segment";
    case engine_need::start:
        return "a start over its derived catalog";
    case engine_need::read:
        return "one read of a sealed segment beside the page cache";
    case engine_need::journal:
        return "the metadata journal beside the storage engine";
    case engine_need::state:
        return "the store's metadata in memory beside its journal and the "
               "storage engine";
    }
    return "unknown";
}

std::string_view unit_name(engine_unit unit) noexcept {
    switch (unit) {
    case engine_unit::bytes:
        return "bytes";
    case engine_unit::tasks:
        return "tasks";
    case engine_unit::handles:
        return "handles";
    }
    return "unknown";
}

} // namespace

namespace plan_detail {

runtime::operation_error plan_error(errc code) noexcept {
    return runtime::operation_error{code, runtime::operation_kind::resource};
}
runtime::operation_error plan_error(const std::error_code& code) noexcept {
    return plan_error(to_errc(code).value_or(errc::invalid_argument));
}

runtime::result<byte_count>
state_need(const storage::workload_budget& budget, byte_count held) {
    const auto reservation = storage::reservation_cost(budget, byte_count{});
    if (!reservation) return runtime::failure(reservation.error());
    const auto need = held.checked_add(byte_count{2 * reservation->value()});
    if (!need) return runtime::failure(plan_error(errc::out_of_range));
    return *need;
}

runtime::result<bool> plan_holds(const plan_result& plan) {
    if (plan) return true;
    if (
      const auto* error = std::get_if<runtime::operation_error>(&plan.error()))
        return runtime::failure(*error);
    return false;
}

} // namespace plan_detail

runtime::result<storage::local_engine_config>
engine_configuration(const config::bootstrap_config& loaded, unsigned shards) {
    if (shards == 0)
        return runtime::failure(
          plan_detail::plan_error(errc::invalid_argument));
    const auto alignment = storage::storage_alignment::make(
      byte_count{loaded.storage.metadata_alignment_bytes});
    if (!alignment)
        return runtime::failure(plan_detail::plan_error(alignment.error()));
    storage::local_engine_config config{.wal = {*alignment}};
    // The engine shares them with every owner that reads, decodes or charges.
    config.metadata.charge = bytes::charge;
    config.policy = codec::limits::defaults();
    config.wal.capacity_bytes = byte_count{loaded.storage.wal_file_bytes};
    config.wal.retained_files = static_cast<std::uint32_t>(
      loaded.storage.wal_retained_files);
    // A share below the restart roll floor only makes the table tell
    // segments at that floor.
    config.table.unsealed_target = byte_count{
      loaded.range.unsealed_bytes / shards};
    if (loaded.range.maximum_consume_streams)
        config.consume_streams = static_cast<std::uint32_t>(
          *loaded.range.maximum_consume_streams);
    config.maximum_batch_bytes = byte_count{loaded.storage.maximum_batch_bytes};
    return config;
}

runtime::result<raft::journal_config>
journal_configuration(const config::bootstrap_config& loaded, unsigned shards) {
    const auto alignment = storage::storage_alignment::make(
      byte_count{loaded.storage.metadata_alignment_bytes});
    if (!alignment)
        return runtime::failure(plan_detail::plan_error(alignment.error()));
    if (shards == 0)
        return runtime::failure(
          plan_detail::plan_error(errc::invalid_argument));
    const auto& metadata = loaded.metadata;
    const auto ring = static_cast<std::uint32_t>(metadata.ring_size);
    raft::journal_config journal{
      .alignment = *alignment,
      .ring_size = ring,
      .files = static_cast<std::uint32_t>(metadata.journal_retained_files),
      .file_bytes = byte_count{metadata.journal_file_bytes},
      .cohort_bytes = byte_count{metadata.cohort_bytes},
      .pending_proposals = static_cast<std::uint32_t>(
        metadata.pending_proposals),
      .pending_proposal_bytes = byte_count{metadata.pending_proposal_bytes},
      .groups = (ring + shards - 1) / shards + 1};
    // The least it runs with; a plan gives them what is left as well.
    journal.history_bytes = raft::journal::least_history(journal);
    return journal;
}

std::optional<std::string>
journal_file_refusal(const raft::journal_config& journal) {
    const auto least = raft::journal::least_file_bytes(journal);
    if (journal.file_bytes >= least) return std::nullopt;
    const auto mebibytes = (least.value() + 1_MiB - 1) / 1_MiB;
    if (mebibytes * 1_MiB > config::journal_file_bytes_max)
        return "a file of the metadata journal would have to be larger than "
               "metadata.journal_file_bytes may say: metadata.ring_size gives "
               "a "
               "shard "
               + std::to_string(journal.groups)
               + " metadata groups, too many for "
                 "storage.metadata_alignment_bytes "
               + std::to_string(journal.alignment.bytes().value());
    return "metadata.journal_file_bytes is "
           + std::to_string(journal.file_bytes.value())
           + " and has to be at least " + std::to_string(mebibytes * 1_MiB)
           + ": a file holds what " + std::to_string(journal.groups)
           + " metadata groups of a shard write when it is begun and when the "
             "oldest one is given back, and four writes of "
             "metadata.cohort_bytes, "
           + std::to_string(journal.cohort_bytes.value());
}

std::vector<std::pair<std::string, std::string>> mapped_values(
  const config::bootstrap_config& loaded,
  const storage::local_engine_config& configured) {
    std::vector<std::pair<std::string, std::string>> values;
    const auto add = [&values](std::string name, std::uint64_t value) {
        values.emplace_back(std::move(name), std::to_string(value));
    };
    add("storage_wal_file_bytes", configured.wal.capacity_bytes.value());
    add("storage_wal_retained_files", configured.wal.retained_files);
    add(
      "storage_wal_alignment_bytes", configured.wal.alignment.bytes().value());
    add(
      "storage_metadata_alignment_bytes",
      loaded.storage.metadata_alignment_bytes);
    add(
      "storage_unsealed_target_bytes",
      configured.table.unsealed_target.value());
    values.emplace_back(
      "storage_consume_streams",
      configured.consume_streams ? std::to_string(*configured.consume_streams)
                                 : "derived");
    add("storage_maximum_batch_bytes", configured.maximum_batch_bytes.value());
    values.emplace_back(
      "storage_codec_policy",
      configured.policy == codec::limits::defaults() ? "default" : "custom");
    // The stall rule: a write-side operation watched in flight
    // past the threshold ends the process, the stamps read once a period, and
    // one past the placement value takes its device out of placement.
    add(
      "storage_stall_threshold_ms",
      static_cast<std::uint64_t>(
        std::chrono::duration_cast<std::chrono::milliseconds>(
          storage_stall_judge.threshold)
          .count()));
    add(
      "storage_stall_period_ms",
      static_cast<std::uint64_t>(storage_stall_judge.period.count()));
    add(
      "storage_placement_stall_ms",
      configured.placement.stalled_nanoseconds / 1'000'000);
    return values;
}

result<std::uint64_t>
reserved_descriptors(unsigned shards, std::size_t devices) {
    const auto refused = [] {
        return failure(std::error_code{errno, std::generic_category()});
    };
    auto* listed = ::opendir("/proc/self/fd");
    if (listed == nullptr) return refused();
    const auto closed = seastar::defer(
      [listed] noexcept { static_cast<void>(::closedir(listed)); });
    std::uint64_t open = 0;
    errno = 0;
    while (const auto* entry = ::readdir(listed))
        if (entry->d_name[0] != '.') ++open;
    if (errno != 0) return refused();
    // The listing's own descriptor was open while it was counted.
    const std::uint64_t admin = std::uint64_t{shards}
                                * (admin::connections_per_shard + 1);
    // Held from later steps until the stop: the fatal action's, and each
    // device's lock and shard 0's idle probe of it.
    const std::uint64_t later = fatal_action::held_descriptors
                                + 2 * std::uint64_t{devices};
    return (open != 0 ? open - 1 : 0) + admin + later;
}

runtime::result<resource::resource_config> shard_classes(byte_count memory) {
    const auto classes = resource::resource_config::from_total_memory(
      memory,
      resource::memory_reservations{
        .reactor_headroom = reactor_headroom(memory),
        .admin_memory = byte_count{admin::admin_reservation_bytes}});
    if (!classes)
        return runtime::failure(plan_detail::plan_error(classes.error()));
    return *classes;
}

std::string describe_refusal(const plan_refusal& refusal) {
    if (const auto* error = std::get_if<runtime::operation_error>(&refusal))
        return "the storage engine's configuration was refused: "
               + error_text(*error);
    const auto& short_of = std::get<plan_shortfall>(refusal);
    std::string line = "the storage budget plan does not hold: the ";
    line += budget_name(short_of.budget);
    line += " budget of workload class ";
    line += resource::to_string(class_of(short_of.budget));
    line += " cannot give ";
    line += need_name(short_of.need);
    line += ": it needs ";
    line += std::to_string(short_of.needed);
    line += ' ';
    line += unit_name(short_of.unit);
    line += " and has ";
    line += std::to_string(short_of.held);
    if (short_of.needed > short_of.held) {
        line += ", ";
        line += std::to_string(short_of.needed - short_of.held);
        line += " short";
    }
    return line;
}

std::string describe_start_refusal(
  const plan_refusal& refusal,
  byte_count memory,
  std::uint64_t soft_limit,
  const std::optional<least_holding>& searched) {
    const auto* short_of = std::get_if<plan_shortfall>(&refusal);
    const bool in_handles = short_of != nullptr
                            && short_of->unit == engine_unit::handles;
    const auto* in_memory = !in_handles && short_of != nullptr && searched
                              ? &*searched
                              : nullptr;
    const auto* in_limit = in_handles && searched ? &*searched : nullptr;
    // The value, and what the search found of the least at which the plan
    // holds.
    const auto requirement = [](
                               std::string text,
                               const least_holding* found,
                               std::string_view unit,
                               std::string_view none) {
        if (found == nullptr) return text;
        if (!found->failure.empty()) {
            text += " (the least whose plan holds was not found: ";
            text += found->failure;
            text += ')';
        } else if (found->least) {
            text += " below required ";
            text += std::to_string(*found->least);
            text += unit;
        } else {
            text += ", and ";
            text += none;
            text += " up to ";
            text += std::to_string(found->bound);
            text += unit;
            text += " holds the plan";
        }
        return text;
    };
    auto shard = requirement(
      "shard memory " + std::to_string(memory.value()) + " bytes",
      in_memory,
      " bytes",
      "no shard memory");
    if (
      in_memory != nullptr && in_memory->failure.empty() && in_memory->least) {
        shard += " (";
        shard += std::to_string(*in_memory->least / 1_MiB);
        shard += " MiB)";
    }
    auto limit = requirement(
      "open-file soft limit " + std::to_string(soft_limit),
      in_limit,
      "",
      "no limit");
    auto line = describe_refusal(refusal);
    line += "; ";
    line += in_handles ? limit : shard;
    line += "; ";
    line += in_handles ? shard : limit;
    return line;
}

plan_refusal
state_refusal(const storage_plan& plan, byte_count held, byte_count most) {
    const auto class_bytes
      = plan.classes[resource::workload_index(workload_class::metadata)];
    return plan_shortfall{
      engine_budget::metadata,
      engine_need::state,
      engine_unit::bytes,
      class_bytes.value() + held.value() - most.value(),
      class_bytes.value()};
}

std::string render_storage_plan(const storage_plan& plan) {
    using config::config_value;
    using enum config::config_visibility;
    const auto& configuration = plan.configuration;
    const auto& merge = configuration.merge;
    std::vector<std::pair<std::string, std::string>> entries;
    const auto add = [&entries](std::string name, std::uint64_t value) {
        entries.emplace_back(std::move(name), std::to_string(value));
    };
    const auto add_budget =
      [&add](std::string_view name, const workload_budget_limits& limits) {
          const std::string prefix{name};
          add(prefix + "_bytes", limits.bytes.value());
          add(prefix + "_tasks", limits.tasks);
          add(prefix + "_handles", limits.handles);
      };
    add("shard_memory_bytes", plan.memory.value());
    add(
      "recommended_shard_memory_bytes",
      resource::resource_config::recommended_total_memory().value());
    add("reactor_headroom_bytes", plan.headroom.value());
    add("admin_memory_reservation_bytes", plan.admin.value());
    for (const auto classification : resource::all_workload_classes)
        add(
          "class_" + std::string{resource::to_string(classification)}
            + "_bytes",
          plan.classes[resource::workload_index(classification)].value());
    add("shard_descriptors", plan.descriptors);
    add("foreground_shared_bytes", plan.shared.value());
    add("later_users_bytes", plan.later_users.value());
    entries.emplace_back(
      "appends_need_bytes",
      plan.appends_need ? std::to_string(plan.appends_need->value())
                        : "above_half");
    add_budget("appends", plan.limits.appends);
    add_budget("readers", plan.limits.readers);
    add_budget("metadata", plan.limits.metadata);
    add_budget("journal", plan.limits.journal);
    add_budget("maintenance", plan.limits.maintenance);
    add_budget("lease", plan.limits.lease);
    add("writable_ceiling", plan.writable_ceiling);
    add("writable_first", plan.first_writable);
    add("writable", configuration.table.maximum_writable);
    add("restart_catalog", configuration.table.maximum_restart_catalog);
    add("restart_places", configuration.table.listed_unsealed());
    add("owners_appends_bytes", plan.owners_appends.value());
    add("owners_readers_bytes", plan.owners_readers.value());
    add("reads_held_bytes", plan.reads.bytes.value());
    add("reads_held_tasks", plan.reads.tasks);
    add("reads_held_handles", plan.reads.handles);
    add("start_lease_bytes", plan.start.bytes.value());
    add("start_lease_tasks", plan.start.tasks);
    add("start_lease_handles", plan.start.handles);
    add("metadata_held_bytes", plan.metadata_held.bytes.value());
    add("metadata_held_tasks", plan.metadata_held.tasks);
    add("metadata_held_handles", plan.metadata_held.handles);
    add("journal_groups", plan.journal.groups);
    add("journal_history_bytes", plan.journal.history_bytes.value());
    add_budget("metadata_state", plan.limits.state);
    add("cache_capacity_bytes", configuration.cache.capacity.value());
    add("cache_load_slots", configuration.cache.load_slots);
    add("open_sealed_segments", configuration.table.maximum_open_sealed);
    add("consume_streams", *configuration.consume_streams);
    add("seal_slots", configuration.table.maximum_seals);
    add("commit_observers", configuration.commit.maximum_observers);
    add(
      "seal_wal_scan_bytes",
      configuration.table.wal_scan.working_bytes.value());
    add(
      "seal_segment_scan_bytes",
      configuration.table.scan.working_bytes.value());
    add("seal_write_bytes", configuration.table.seal_write_bytes.value());
    add("start_wal_decode_bytes", merge.wal.working_bytes.value());
    add("start_wal_metadata_bytes", merge.wal.decode_metadata_bytes.value());
    add("start_wal_window_bytes", merge.wal.reader.window_bytes.value());
    add("start_segment_decode_bytes", merge.segment.working_bytes.value());
    add(
      "start_segment_metadata_bytes",
      merge.segment.decode_metadata_bytes.value());
    add(
      "start_segment_window_bytes", merge.segment.reader.window_bytes.value());
    add("start_write_bytes", merge.write_bytes.value());
    add("start_tail_window_bytes", merge.tail_window.value());
    add("start_records", merge.records);
    add("start_cursors", merge.cursors);
    add("start_obligations", merge.obligations);
    add("start_publication_jobs", configuration.publications.jobs);
    add("start_inventory_jobs", configuration.inventory_jobs);
    add("start_decisions", configuration.decisions.decisions);
    std::vector<config_value> values;
    values.reserve(entries.size());
    for (const auto& [name, value] : entries)
        values.push_back(config_value{name, value, safe});
    return config::render_config(values);
}

shard_budgets
cut_shard_budgets(const budget_cut& cut, const shard_budget_limits& limits) {
    return {
      cut(workload_class::foreground_protocol, limits.appends),
      cut(workload_class::foreground_protocol, limits.readers),
      cut(workload_class::metadata, limits.metadata),
      cut(workload_class::metadata, limits.journal),
      cut(workload_class::metadata, limits.state),
      cut(workload_class::maintenance, limits.maintenance),
      cut(workload_class::foreground_protocol, limits.lease)};
}

runtime::result<void>
release_start_lease(storage::workload_budget& lease) noexcept {
    lease.close_admission();
    const auto held = lease.snapshot();
    if (held.tasks != 0 || held.bytes != 0 || held.handles != 0)
        return runtime::failure(
          plan_detail::plan_error(errc::invariant_violation));
    return {};
}

} // namespace kwaque::broker
