#include "src/broker/storage_actions.h"

#include "src/base/error.h"
#include "src/storage/local_paths.h"
#include "src/storage/segment_lifecycle.h"

#include <fmt/format.h>

#include <span>
#include <string>

namespace kwaque::broker {

storage_devices storage_devices::of(
  std::span<const storage::local_device_spec> specs) noexcept {
    storage_devices output;
    output.count = specs.size();
    for (std::size_t i = 0; i != specs.size(); ++i)
        output.devices[i] = {
          .id = specs[i].owner.device(),
          .control = specs[i].controls(),
          .data = specs[i].stores_data()};
    return output;
}

namespace {
std::string_view log_name(storage::local_storage_path log) noexcept {
    switch (log) {
    case storage::local_storage_path::wal:
        return "wal";
    case storage::local_storage_path::journal:
        return "journal";
    default:
        return "control";
    }
}
} // namespace

std::optional<std::size_t>
storage_devices::find(storage::device_store_id id) const noexcept {
    for (std::size_t i = 0; i != count; ++i)
        if (devices[i].id == id) return i;
    return std::nullopt;
}

std::size_t storage_devices::data_in_service() const noexcept {
    std::size_t held = 0;
    for (std::size_t i = 0; i != count; ++i)
        if (devices[i].data && !devices[i].aside) ++held;
    return held;
}

storage_verdict device_set_aside_action(
  storage::device_store_id device, const storage_devices& devices) noexcept {
    const auto at = devices.find(device);
    // A device the store does not have is none of this process's.
    if (!at) return {storage_action::none, {}};
    const auto& found = devices.devices[*at];
    // The device that holds the control records holds every shard's: what
    // it held cannot be served from another.
    if (found.control) return {storage_action::end_device, "control device"};
    if (found.aside) return {storage_action::none, {}};
    if (found.data && devices.data_in_service() <= 1)
        return {storage_action::end_device, "last data device"};
    return {storage_action::set_aside, "data device"};
}

storage_verdict storage_failure_action(
  const storage::local_storage_failure& report,
  const storage_devices& devices,
  bool stopping) noexcept {
    const auto error = storage::detail::recognized(report.failure);
    const bool of_a_log = storage::is_shard_log(report.path);
    if (
      stopping && of_a_log && error
      && (error->code() == errc::aborted || error->code() == errc::closed))
        return {storage_action::none, {}};
    // A failure of no operational family is a defect wherever it is met.
    if (
      of_a_log
      && ((report.failure.exception() && !error) || (error && error->code() == errc::invariant_violation)))
        return {storage_action::end_defect, log_name(report.path)};
    switch (report.path) {
    case storage::local_storage_path::wal:
    case storage::local_storage_path::control:
    case storage::local_storage_path::journal:
        return {storage_action::end_device, log_name(report.path)};
    case storage::local_storage_path::internal:
        return {storage_action::end_defect, "internal"};
    case storage::local_storage_path::damage:
        return {storage_action::end_damage, "damage"};
    case storage::local_storage_path::segment:
        break;
    }
    switch (storage::classify_segment_failure(report.failure)) {
    case storage::segment_failure_kind::internal:
        return {storage_action::end_defect, "segment"};
    case storage::segment_failure_kind::space:
    case storage::segment_failure_kind::own:
        return {storage_action::none, {}};
    case storage::segment_failure_kind::device:
        break;
    }
    // Every segment report names its data device; one that does not is no
    // failure an owner reports.
    if (!report.device) return {storage_action::end_defect, "segment"};
    return device_set_aside_action(*report.device, devices);
}

fatal_cause
end_cause(const std::optional<runtime::operation_error>& error) noexcept {
    return error && storage::fails_device(*error) ? fatal_cause::device
                                                  : fatal_cause::process;
}

start_verdict
storage_start_action(const storage::engine_start& report) noexcept {
    if (!report.failure.failed()) {
        if (report.state == storage::engine_state::ready)
            return {start_action::serve, start_reason::none};
        if (report.state != storage::engine_state::recovering)
            return {start_action::failed, start_reason::start};
        // Nothing changed, and nothing in the process decides the verdict:
        // a second reading of the same bytes gives it again.
        switch (report.stopped) {
        case storage::recovery_plan_reason::corruption:
            return {start_action::damage, start_reason::corruption};
        case storage::recovery_plan_reason::conflict:
            return {start_action::damage, start_reason::conflict};
        case storage::recovery_plan_reason::misplaced:
            return {start_action::damage, start_reason::misplaced};
        case storage::recovery_plan_reason::none:
            break;
        }
        if (report.conflicts != 0)
            return {start_action::damage, start_reason::prepared_conflict};
        if (report.sealing != 0)
            return {start_action::damage, start_reason::unproved_seal};
        return {start_action::damage, start_reason::recovering};
    }
    const auto error = storage::detail::recognized(report.failure);
    // A failure of no operational family is a defect wherever it is met.
    if (!error) return {start_action::end_defect, start_reason::start};
    return start_error_action(*error, start_call::engine);
}

namespace {

void append_hex(std::string& text, std::span<const std::uint8_t> bytes) {
    for (const auto byte : bytes)
        text += fmt::format("{:02x}", byte);
}

template<typename Id>
void append_id(std::string& text, const Id& id) {
    const auto bytes = id.bytes();
    append_hex(
      text,
      std::span<const std::uint8_t>{
        reinterpret_cast<const std::uint8_t*>(bytes.data()), bytes.size()});
}

void append_segment(std::string& text, const storage::segment_context& at) {
    text += " segment=";
    text += storage::to_text({at.segment(), at.generation()}).view();
}

std::string_view gap_text(storage::recovered_seal_gap gap) noexcept {
    switch (gap) {
    case storage::recovered_seal_gap::none:
        return "none";
    case storage::recovered_seal_gap::conflict:
        return "conflict";
    case storage::recovered_seal_gap::unproved:
        return "unproved";
    case storage::recovered_seal_gap::streams:
        return "streams";
    }
    return "unknown";
}

// Where `place` is: a checkpoint's sequence, a segment as its directory is
// named and the offset in its data file, or a WAL file and the position in it.
void append_place(std::string& text, const storage::engine_place& place) {
    if (place.checkpoint)
        text += fmt::format(" checkpoint={:016x}", place.checkpoint->value());
    if (place.segment) {
        append_segment(text, *place.segment);
        if (place.at) text += fmt::format(" offset={}", place.at->value());
    } else if (place.wal) {
        text += " wal=";
        append_id(text, *place.wal);
        text += ".wal";
        if (place.at) text += fmt::format(" position={}", place.at->value());
    }
}

} // namespace

std::string describe_start(
  const storage::engine_start& report,
  const start_verdict& verdict,
  std::uint32_t shard,
  std::string_view control) {
    auto text = fmt::format(
      "shard={} reason={}", shard, to_string(verdict.reason));
    const bool stopped = report.stopped != storage::recovery_plan_reason::none;
    if (!stopped && report.conflicts != 0)
        text += fmt::format(" conflicts={}", report.conflicts);
    else if (!stopped && report.sealing != 0)
        text += fmt::format(" sealing={}", report.sealing);
    // What the store holds is a fact of the place it was met at; a refusal of
    // the start's own budget or of the host is not.
    const bool of_place = verdict.action == start_action::damage
                          || verdict.reason == start_reason::unsupported_format;
    if (of_place) {
        append_place(text, report.place);
        if (report.unproved_gap != storage::recovered_seal_gap::none)
            text += fmt::format(" gap={}", gap_text(report.unproved_gap));
    }
    const bool of_budget = verdict.reason == start_reason::budget
                           || verdict.reason == start_reason::catalog;
    const auto error = storage::detail::recognized(report.failure);
    if (error) {
        for (std::size_t i = 0; i != error->context_size(); ++i) {
            const auto field = error->context_at(i);
            if (!field) continue;
            // A decision record the store refused names its sequence.
            if (
              field->key == runtime::operation_context_key::sequence
              && of_place)
                text += fmt::format(" decision={:016x}", field->value);
            else if (
              field->key == runtime::operation_context_key::expected
              && verdict.reason == start_reason::space)
                text += fmt::format(" needs={}", field->value);
            // A fixed bound that the store holds more than.
            else if (
              field->key == runtime::operation_context_key::limit
              && verdict.reason == start_reason::budget)
                text += fmt::format(" limit={}", field->value);
        }
        // The error names no device: the shard's control device, where its
        // control record and WAL are, is named beside it.
        if (
          verdict.action == start_action::not_configured && !of_place
          && !of_budget)
            text += fmt::format(" control={}", control);
        text += fmt::format(" error={}", error_text(*error));
    } else if (report.failure.exception()) {
        text += " error=an exception of no operational family";
    }
    if (of_budget) text += " class=foreground";
    return text;
}

std::string describe_retention(
  const storage::local_retention_pressure& held,
  std::optional<std::uint32_t> device) {
    auto text = fmt::format("retained={} limit={}", held.retained, held.limit);
    if (held.segment) append_segment(text, *held.segment);
    if (held.first) {
        text += " first=";
        append_id(text, held.first->incarnation());
        text += fmt::format(".wal@{}", held.first->position().value());
    }
    if (device) text += fmt::format(" device_aside={}", *device);
    if (held.reclaim)
        text += fmt::format(" reclaim={}", error_text(*held.reclaim));
    return text;
}

bool descriptor_shortage_persists(
  std::optional<runtime::monotonic_time> since,
  runtime::monotonic_time now,
  std::chrono::nanoseconds window) noexcept {
    if (!since) return false;
    const auto lasted = now.checked_elapsed_since(*since);
    return lasted
           && lasted->nanoseconds()
                >= static_cast<std::uint64_t>(window.count());
}

} // namespace kwaque::broker
