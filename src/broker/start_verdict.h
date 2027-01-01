#pragma once

#include "src/base/error.h"
#include "src/runtime/error.h"

#include <cstdint>
#include <string>
#include <string_view>

namespace kwaque::broker {

// Where a start meets an error: the calls it makes on each storage device, in
// order, then each shard's metadata journal and the engines. What an error
// means depends on which met it.
enum class start_call : std::uint8_t {
    // The configured root and each part of its path.
    root,
    mount_marker,
    // Its kwaque.pid, locked and written.
    lock,
    // The deployment probe's file.
    probe,
    // Its store.meta.
    identity,
    // Everything else its store holds.
    contents,
    // A shard's metadata journal, on the control device.
    journal,
    // A shard's engine, over every device.
    engine,
};
[[nodiscard]] constexpr std::string_view to_string(start_call call) noexcept {
    switch (call) {
    case start_call::root:
        return "root";
    case start_call::mount_marker:
        return "mount_marker";
    case start_call::lock:
        return "lock";
    case start_call::probe:
        return "probe";
    case start_call::identity:
        return "identity";
    case start_call::contents:
        return "contents";
    case start_call::journal:
        return "journal";
    case start_call::engine:
        return "engine";
    }
    return "unknown";
}

// What the broker does with a start, or with one shard's.
enum class start_action : std::uint8_t {
    // It goes on.
    serve,
    // A verdict a second reading of the same bytes gives again and nothing
    // in the process decides: the damage marker, then status 13, nothing
    // deleted.
    damage,
    // Status 1 with no drain: a device the start cannot set aside failed, or
    // descriptors ran out.
    end_device,
    // The invariant path: a crash report and SIGABRT.
    end_defect,
    // Status 6: permission refused, space or quota, the start's own budget, a
    // format this build does not know, or what is at a device's root not being
    // what the configuration names: none of which a restart changes.
    not_configured,
    // Status 1 as a failed start, with its crash report: an error the table
    // names no other action for.
    failed,
};
enum class start_reason : std::uint8_t {
    none,
    // What a restart's plan stopped for, or left undecided.
    corruption,
    conflict,
    misplaced,
    prepared_conflict,
    unproved_seal,
    recovering,
    // What an error says (start_error_action()).
    permission,
    device,
    descriptors,
    space,
    configuration,
    store_content,
    missing,
    unsupported_format,
    budget,
    catalog,
    // What a shard's metadata journal says, or that there is none: the
    // initialization that makes it did not end; the ring it was made for is not
    // the one configured; its groups are not those of its shard; it holds a
    // command, or a snapshot, that this build refuses, whose bytes are the
    // committed ones, so that another build may take it and no restart of this
    // one does.
    unfinished_initialization,
    ring_size,
    groups,
    refused_command,
    refused_snapshot,
    // No more than that the start failed.
    start,
};
[[nodiscard]] constexpr std::string_view to_string(start_reason why) noexcept {
    switch (why) {
    case start_reason::none:
        return "none";
    case start_reason::corruption:
        return "corruption";
    case start_reason::conflict:
        return "conflict";
    case start_reason::misplaced:
        return "misplaced";
    case start_reason::prepared_conflict:
        return "prepared conflict";
    case start_reason::unproved_seal:
        return "unproved seal";
    case start_reason::recovering:
        return "recovering";
    case start_reason::permission:
        return "permission";
    case start_reason::device:
        return "device";
    case start_reason::descriptors:
        return "descriptors";
    case start_reason::space:
        return "space";
    case start_reason::configuration:
        return "configuration";
    case start_reason::store_content:
        return "store content";
    case start_reason::missing:
        return "missing";
    case start_reason::unsupported_format:
        return "unsupported format";
    case start_reason::budget:
        return "budget";
    case start_reason::catalog:
        return "catalog";
    case start_reason::unfinished_initialization:
        return "unfinished initialization";
    case start_reason::ring_size:
        return "ring size";
    case start_reason::groups:
        return "groups";
    case start_reason::refused_command:
        return "refused command";
    case start_reason::refused_snapshot:
        return "refused snapshot";
    case start_reason::start:
        return "start";
    }
    return "unknown";
}
struct start_verdict final {
    start_action action{start_action::serve};
    start_reason reason{start_reason::none};
    bool operator==(const start_verdict&) const = default;
};

// An error in the words its code's category gives it, as the broker's lines
// say it.
[[nodiscard]] inline std::string
error_text(const runtime::operation_error& error) {
    return make_error_code(error.code()).message();
}

// What an error a start met at `at` means for the process, the one table of
// the store step, the journals and the engines; the first that applies:
// - invariant_violation: end_defect;
// - permission, a read-only device's own failure apart: not_configured;
// - a device-level failure, whatever its code: end_device. Whether the device
//   can be set aside instead is the caller's to ask first;
// - descriptors: end_device;
// - space or quota: not_configured;
// - before anything of the store is read (root to probe), a name that is not
//   there, or not what it must be: not_configured;
// - from the identity on, storage's verdict on what it read
//   (recovery_failure_verdict()): corrupt, truncated or another store's, a file
//   where a directory belongs or the reverse, or a file not found, damage; a
//   format this build does not know, whose bytes another build reads,
//   not_configured;
// - the start's own budget or a fixed bound refusing it (not an allocation
//   that failed), a configuration the store step cannot name its devices with,
//   a catalog longer than one start reads, or fewer journal files than are in
//   use: not_configured;
// - anything else: failed.
[[nodiscard]] start_verdict start_error_action(
  const runtime::operation_error& error, start_call at) noexcept;

} // namespace kwaque::broker
