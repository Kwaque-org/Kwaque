#include "src/broker/store_judgement.h"

#include "src/base/error.h"
#include "src/broker/identity_text.h"
#include "src/storage/device_placement.h"

#include <algorithm>
#include <cstddef>
#include <iterator>
#include <string>
#include <string_view>
#include <utility>

namespace kwaque::broker {

namespace {

constexpr std::string_view initialize_command{"run kwaque --initialize-store"};

std::string path_of(const store_device& device) { return device.path.native(); }

std::string add_command(const std::string& path) {
    return std::string{initialize_command} + " --add-device " + path;
}

std::string role_name(storage::local_device_role role) {
    switch (role) {
    case storage::local_device_role::data:
        return "data";
    case storage::local_device_role::wal_control:
        return "wal_control";
    case storage::local_device_role::all:
        return "all";
    }
    return "unknown";
}

// An error in words: its code's, but for what one code cannot tell apart.
std::string cause_of(const runtime::operation_error& error) {
    switch (storage::device_verdict_of(error).cause) {
    case storage::device_failure::read_only:
        return "read-only file system";
    case storage::device_failure::gone:
        return "the device is gone";
    case storage::device_failure::none:
    case storage::device_failure::io_error:
    case storage::device_failure::permission:
        break;
    }
    return error_text(error);
}

int rank(start_action action) noexcept {
    switch (action) {
    case start_action::serve:
        return 0;
    case start_action::not_configured:
        return 1;
    case start_action::failed:
        return 2;
    case start_action::end_device:
        return 3;
    case start_action::end_defect:
        return 4;
    case start_action::damage:
        return 5;
    }
    return 0;
}

// Adds a reason, and takes `verdict` and where it was met when it is worse
// than what was found before it.
void refuse(
  store_judgement& judgement,
  start_verdict verdict,
  std::string reason,
  std::optional<std::size_t> device,
  std::optional<runtime::operation_error> error,
  std::optional<runtime::file_path> file) {
    judgement.reasons.push_back(std::move(reason));
    if (rank(verdict.action) <= rank(judgement.verdict.action)) return;
    judgement.verdict = verdict;
    judgement.device = device;
    judgement.error = std::move(error);
    judgement.file = std::move(file);
}

// What the configuration, the command or the host must change.
void refuse(
  store_judgement& judgement, std::string reason, std::size_t device) {
    refuse(
      judgement,
      {start_action::not_configured, start_reason::configuration},
      std::move(reason),
      device,
      std::nullopt,
      std::nullopt);
}

// What a command answers where a start would mark damage: it is no store it
// finishes, and a start is what reads it as one it would serve.
start_verdict answered(start_verdict verdict, store_purpose purpose) noexcept {
    if (
      purpose != store_purpose::start && verdict.action == start_action::damage)
        verdict.action = start_action::not_configured;
    return verdict;
}

// What the device failed with, and what resolves it where an operator can.
std::string
describe_failure(const store_device& device, const start_verdict& verdict) {
    const auto& error = device.found.error();
    const auto code = error.code();
    const auto path = path_of(device);
    const auto marker = device.mount_marker
                          ? (device.path / *device.mount_marker).native()
                          : std::string{};
    const auto cause = " (" + cause_of(error) + ")";
    // A name that is not there, or is not what it must be: nothing failed.
    const bool named = verdict.reason == start_reason::configuration;
    std::string text = path + ": ";
    switch (device.at) {
    case start_call::root:
        if (named && code == errc::not_found) {
            text += "the storage device root is missing";
            text += device.mount_marker
                      ? " and its mount marker is configured: mount the device"
                      : "; a start creates none: "
                          + std::string{initialize_command};
            return text;
        }
        if (named)
            return text
                   + "the storage device root is not the configured directory: "
                     "a part of its path is a link or no directory, or it was "
                     "replaced as the broker started";
        text += "the storage device root cannot be read" + cause;
        break;
    case start_call::mount_marker:
        if (named && code == errc::not_found)
            return text + "its mount marker " + marker
                   + " is missing: mount the device";
        if (named)
            return text + "its mount marker " + marker
                   + " is no regular file on the device: mount the device";
        text += "its mount marker " + marker + " cannot be read" + cause;
        break;
    case start_call::lock:
        if (named)
            return text
                   + "its kwaque.pid is no regular file of its own: remove it";
        text += "its kwaque.pid cannot be locked" + cause;
        break;
    case start_call::probe:
        text += "its direct I/O probe cannot be made" + cause;
        break;
    case start_call::identity:
        if (verdict.reason == start_reason::missing)
            return text + "store.meta is missing while its shards remain";
        if (verdict.reason == start_reason::store_content)
            return text + "store.meta does not hold an identity" + cause
                   + ": inspect the device before anything else";
        if (verdict.reason == start_reason::unsupported_format)
            return text + "store.meta is of a format this build does not know"
                   + cause;
        text += "its identity cannot be read" + cause;
        break;
    case start_call::contents:
    case start_call::journal:
    case start_call::engine:
        text += "its store cannot be read" + cause;
        break;
    }
    if (verdict.reason == start_reason::permission)
        text += ": give the broker's user access to it";
    else if (verdict.reason == start_reason::space)
        text += ": free space there";
    return text;
}

bool holds_data(const store_device& device) noexcept {
    return device.role != storage::local_device_role::wal_control;
}

} // namespace

store_judgement judge_store_failures(
  std::span<const store_device> devices, store_purpose purpose) {
    store_judgement judgement;
    auto data_left = std::ranges::count_if(devices, holds_data);
    std::vector<std::string> aside;
    for (std::size_t index = 0; index < devices.size(); ++index) {
        const auto& device = devices[index];
        if (device.found) continue;
        const auto& error = device.found.error();
        const auto verdict = answered(
          start_error_action(error, device.at), purpose);
        // Only a device's own failure sets it aside: space never does, since
        // a device set aside is not read, so nothing there could be freed.
        if (
          purpose == store_purpose::start && storage::fails_device(error)
          && device.role == storage::local_device_role::data && data_left > 1) {
            --data_left;
            judgement.set_aside.push_back(index);
            aside.push_back(describe_failure(device, verdict));
            continue;
        }
        refuse(
          judgement,
          verdict,
          describe_failure(device, verdict),
          index,
          error,
          device.file);
    }
    // A start that ends names every device that failed.
    if (!judgement.proceeds())
        std::ranges::move(aside, std::back_inserter(judgement.reasons));
    return judgement;
}

store_judgement judge_found_store(
  std::span<const store_device> devices,
  std::uint32_t shards,
  std::uint64_t metadata_alignment,
  store_purpose purpose,
  std::optional<model::cluster_id> requested,
  std::optional<std::size_t> added) {
    // The shard count first: a store is laid out per shard, so nothing else
    // it records is comparable under another count.
    store_judgement judgement;
    for (std::size_t index = 0; index < devices.size(); ++index) {
        const auto* held = devices[index].store();
        if (!held || held->identity.shard_count == shards) continue;
        const auto made = std::to_string(held->identity.shard_count);
        refuse(
          judgement,
          path_of(devices[index]) + " holds a store made with " + made
            + " shards and this process runs " + std::to_string(shards)
            + ": start with --smp " + made,
          index);
    }
    if (!judgement.proceeds()) return judgement;
    judgement = judge_store_failures(devices, purpose);
    judgement.devices.assign(devices.size(), std::nullopt);

    // One cluster, one broker and distinct device IDs across what is found,
    // in configured order.
    std::optional<std::size_t> first;
    for (std::size_t index = 0; index < devices.size(); ++index) {
        const auto& device = devices[index];
        const auto* held = device.store();
        if (!held) {
            continue;
        }
        const auto& [owner, identity] = *held;
        const auto cluster = owner.cluster();
        const auto broker = owner.broker();
        const auto device_id = owner.device();
        if (!first) {
            first = index;
            judgement.cluster = owner.cluster();
            judgement.broker = owner.broker();
        } else {
            const auto& anchor = devices[*first];
            if (owner.cluster() != *judgement.cluster) {
                refuse(
                  judgement,
                  path_of(device) + " belongs to cluster "
                    + identity_text(cluster.bytes()) + " and " + path_of(anchor)
                    + " to cluster " + identity_text(judgement.cluster->bytes())
                    + ": configure one broker's devices",
                  index);
            } else if (owner.broker() != *judgement.broker) {
                refuse(
                  judgement,
                  path_of(device) + " belongs to broker "
                    + identity_text(broker.bytes()) + " and " + path_of(anchor)
                    + " to broker " + identity_text(judgement.broker->bytes())
                    + ": configure one broker's devices",
                  index);
            }
        }
        for (std::size_t other = 0; other < index; ++other) {
            const auto& previous = judgement.devices[other];
            if (previous && *previous == owner.device()) {
                refuse(
                  judgement,
                  path_of(device) + " and " + path_of(devices[other])
                    + " hold the same device "
                    + identity_text(device_id.bytes())
                    + ": one is a copy of the other",
                  index);
            }
        }
        judgement.devices[index] = owner.device();
        if (identity.role != device.role) {
            refuse(
              judgement,
              path_of(device) + " was made with role "
                + role_name(identity.role) + " and is configured as "
                + role_name(device.role),
              index);
        }
        if (identity.metadata_alignment.bytes().value() != metadata_alignment) {
            refuse(
              judgement,
              path_of(device) + " was made with a metadata alignment of "
                + std::to_string(identity.metadata_alignment.bytes().value())
                + " bytes and storage.metadata_alignment_bytes is "
                + std::to_string(metadata_alignment),
              index);
        }
    }
    if (requested && judgement.cluster && *requested != *judgement.cluster) {
        refuse(
          judgement,
          path_of(devices[*first]) + " belongs to cluster "
            + identity_text(judgement.cluster->bytes())
            + " and --cluster-id names " + identity_text(requested->bytes()),
          *first);
    }
    if (!judgement.cluster && requested) {
        judgement.cluster = requested;
    }

    bool published = true;
    for (std::size_t index = 0; index < devices.size(); ++index) {
        const auto& device = devices[index];
        if (!device.found) {
            published = false;
            continue;
        }
        const bool holds = device.store() != nullptr;
        published = published && holds;
        switch (purpose) {
        case store_purpose::start:
            if (!holds) {
                // A data device beside an initialized store is one to add.
                const bool beside = std::any_of(
                  devices.begin(),
                  devices.end(),
                  [](const store_device& other) {
                      return other.store() != nullptr;
                  });
                refuse(
                  judgement,
                  path_of(device) + " holds no store: "
                    + (beside && device.role == storage::local_device_role::data ? add_command(path_of(device)) : std::string{initialize_command}),
                  index);
            }
            break;
        case store_purpose::initialize:
            break;
        case store_purpose::add_device:
            if (added && index == *added) {
                if (device.role != storage::local_device_role::data) {
                    refuse(
                      judgement,
                      path_of(device)
                        + " is not a data device: --add-device adds only "
                          "data devices",
                      index);
                }
                // One that names this store (checked above) is an
                // interrupted addition, finished with the ID it holds.
            } else if (!holds) {
                refuse(
                  judgement,
                  path_of(device)
                    + " is not part of a complete store: run "
                      "kwaque --initialize-store before adding a device",
                  index);
            }
            break;
        }
    }
    judgement.published = published;
    return judgement;
}

namespace {

// What the state of each device inspected says of a store that could not be
// opened or made.
store_judgement judge_store_states(
  std::span<const storage::local_store_report> reports,
  std::span<const store_device> devices,
  std::span<const std::size_t> opened,
  store_purpose purpose,
  std::optional<std::size_t> added) {
    store_judgement judgement;
    const bool existing = std::ranges::any_of(reports, [](const auto& report) {
        return report.state == storage::local_store_state::existing;
    });
    for (std::size_t at = 0; at < reports.size(); ++at) {
        const auto index = opened[at];
        const auto& device = devices[index];
        const auto& report = reports[at];
        const auto path = path_of(device);
        const auto found = [&](start_verdict verdict, const std::string& what) {
            refuse(
              judgement,
              answered(verdict, purpose),
              path + ": " + what
                + (report.reason ? " (" + cause_of(*report.reason) + ")" : ""),
              index,
              report.reason,
              report.place);
        };
        // A data device beside a store that exists, holding nothing of its
        // own, is an addition to make or to finish.
        const bool addition = existing
                              && device.role
                                   == storage::local_device_role::data;
        switch (report.state) {
        case storage::local_store_state::corrupt:
            found(
              {start_action::damage, start_reason::store_content},
              "its store does not decode or names another store");
            break;
        case storage::local_store_state::unsupported:
            found(
              {start_action::not_configured, start_reason::unsupported_format},
              "it holds a name or format this build does not know");
            break;
        case storage::local_store_state::incomplete:
            if (report.has_payload)
                found(
                  {start_action::damage, start_reason::missing},
                  "store structure is missing while it holds data");
            else if (index != added || !report.bootstrap_compatible)
                refuse(
                  judgement,
                  path + ": holds an unfinished "
                    + (addition ? "addition: " + add_command(path) : "initialization: " + std::string{initialize_command}),
                  index);
            break;
        case storage::local_store_state::pristine:
            if (index == added) break;
            if (addition)
                refuse(
                  judgement,
                  path + " holds no store: " + add_command(path),
                  index);
            else if (purpose == store_purpose::start)
                refuse(
                  judgement,
                  path + " holds no store: " + std::string{initialize_command},
                  index);
            break;
        case storage::local_store_state::existing:
            break;
        }
    }
    return judgement;
}

} // namespace

store_judgement judge_opened_store(
  const storage::local_bootstrap_outcome& outcome,
  std::span<const store_device> devices,
  std::span<const std::size_t> opened,
  store_purpose purpose,
  std::optional<std::size_t> added) {
    const auto& error = *outcome.failure.error();
    const auto on = outcome.failed_on;
    if (on && (*on >= outcome.inspected || !outcome.reports[*on].reason)) {
        // What failed is the device, or a step on it, and not what its store
        // was found to hold.
        std::vector<store_device> given{devices.begin(), devices.end()};
        auto& failed = given[opened[*on]];
        failed.found = runtime::failure(error);
        failed.at = start_call::contents;
        return judge_store_failures(given, purpose);
    }
    auto judgement = judge_store_states(
      std::span{outcome.reports}.first(outcome.inspected),
      devices,
      opened,
      purpose,
      added);
    if (!judgement.proceeds()) return judgement;
    // No device is at fault alone: together they hold no store the call takes,
    // or the call could not begin.
    auto verdict = answered(
      start_error_action(error, start_call::contents), purpose);
    if (verdict.action == start_action::damage)
        verdict = {start_action::not_configured, start_reason::configuration};
    refuse(
      judgement,
      verdict,
      std::string{"the store cannot be "}
        + (purpose == store_purpose::start ? "opened" : "made") + " ("
        + cause_of(error)
        + "): the devices hold something other than this store or a pristine "
          "device",
      std::nullopt,
      error,
      std::nullopt);
    return judgement;
}

} // namespace kwaque::broker
