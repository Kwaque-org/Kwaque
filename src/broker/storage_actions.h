#pragma once

#include "src/broker/fatal_action.h"
#include "src/broker/start_verdict.h"
#include "src/runtime/error.h"
#include "src/runtime/time.h"
#include "src/storage/device_placement.h"
#include "src/storage/local_append.h"
#include "src/storage/local_engine.h"
#include "src/storage/local_store_config.h"

#include <array>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <optional>
#include <span>
#include <string>
#include <string_view>

namespace kwaque::broker {

// The store's devices as the storage stage acts on them: each one's identity,
// whether it holds the control records (the store's one WAL and control
// device, or the combined device) or segments, and whether this shard knows
// it set aside.
struct storage_devices final {
    struct device final {
        storage::device_store_id id;
        bool control{false};
        bool data{false};
        bool aside{false};
    };
    std::array<device, storage::maximum_local_devices> devices{};
    std::size_t count{0};

    // The devices `specs` names, in its order, none set aside.
    [[nodiscard]] static storage_devices
    of(std::span<const storage::local_device_spec> specs) noexcept;
    // The ordinal of `id`, when the store has it.
    [[nodiscard]] std::optional<std::size_t>
    find(storage::device_store_id id) const noexcept;
    // Data devices not set aside.
    [[nodiscard]] std::size_t data_in_service() const noexcept;
};

// What the stage does with one report.
enum class storage_action : std::uint8_t {
    // The process goes on: a space refusal, or a failure the owner settles in
    // place.
    none,
    // A data device failed: set aside on every shard for the life of the
    // process.
    set_aside,
    // Status 1, with no drain: a device the process cannot serve without.
    end_device,
    // The invariant path: a crash report and SIGABRT.
    end_defect,
    // The damage marker, then status 13.
    end_damage,
};

struct storage_verdict final {
    storage_action action{storage_action::none};
    // A few words with static storage, for the fatal line.
    std::string_view reason;
    bool operator==(const storage_verdict&) const = default;
};

// One action for one report of an engine's failures sink, decided on the
// reporting shard from the report alone and the store's devices:
// - a WAL, control record or metadata journal failure ends the process with
//   status 1;
// - an internal failure, and any failure of no operational family (an
//   exception none of the expected families, or invariant_violation), takes
//   the invariant path;
// - damage writes the marker and ends with status 13;
// - a segment failure that fails its device ends with status 1 on a control
//   device or the last data device in service, and otherwise sets the device
//   aside;
// - a segment failure for space or of its own (descriptors, admission,
//   budgets) asks nothing: its owner seals the segment where it is.
// Once a stop was asked (`stopping`), an operation of any of those three ended
// `aborted` or `closed` is the stop's own doing, not a storage failure, and
// asks nothing.
[[nodiscard]] storage_verdict storage_failure_action(
  const storage::local_storage_failure& report,
  const storage_devices& devices,
  bool stopping) noexcept;

// A device the device table failed (a write's, a read's or a start's
// failure): set aside, unless it holds control records or is the last data
// device in service, which end the process with status 1. A device already
// set aside asks nothing more.
[[nodiscard]] storage_verdict device_set_aside_action(
  storage::device_store_id device, const storage_devices& devices) noexcept;

// What an end with status 1 is for: a device, when `error` is a device's own
// failure, and otherwise the process, which was refused memory, room or
// descriptors for an operation it cannot go on without.
[[nodiscard]] fatal_cause
end_cause(const std::optional<runtime::operation_error>& error) noexcept;

// One action for one shard's start, decided on that shard from its report
// alone:
// - ready: serve;
// - recovering with nothing failed (a stop of the restart's plan for
//   corruption, a conflict or a misplaced claim; a prepared segment a PREPARE
//   claims; a pending seal that could not be proved): damage;
// - an exception of no operational family: end_defect;
// - failed: what its error means there (start_error_action()). A stop
//   request's abort is told apart by the caller before this runs.
[[nodiscard]] start_verdict
storage_start_action(const storage::engine_start& report) noexcept;

// `verdict` for shard `shard`'s start in words, naming its place: the stopped
// segment as its directory is named and the offset of its first damage, the
// WAL file and position, the first conflicting or unproved segment, the
// decision record, or the control device at `control`.
[[nodiscard]] std::string describe_start(
  const storage::engine_start& report,
  const start_verdict& verdict,
  std::uint32_t shard,
  std::string_view control);

// What a refusal at the retained-WAL limit names: the retained files and the
// limit, the segment that pins the oldest file as its directory is named and
// its first PREPARE (WAL file and position), the device a start set aside
// when that is the cause (`device`, its configured index) and why the
// checkpoint's reclaim removed nothing more.
[[nodiscard]] std::string describe_retention(
  const storage::local_retention_pressure& held,
  std::optional<std::uint32_t> device);

// A shard that met a descriptor refusal and opened nothing since for this
// long ends the process with status 1: a refusal is retried as pressure with
// nothing told, so without the bound a leak stops a shard in silence.
inline constexpr std::chrono::seconds descriptor_shortage_window{20};

// Whether a descriptor shortage seen since `since` has lasted `window` at
// `now`.
[[nodiscard]] bool descriptor_shortage_persists(
  std::optional<runtime::monotonic_time> since,
  runtime::monotonic_time now,
  std::chrono::nanoseconds window) noexcept;

} // namespace kwaque::broker
