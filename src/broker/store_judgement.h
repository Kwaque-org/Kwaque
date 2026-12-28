#pragma once

#include "src/broker/start_verdict.h"
#include "src/model/identity.h"
#include "src/runtime/error.h"
#include "src/runtime/file.h"
#include "src/storage/local_metadata.h"
#include "src/storage/local_store_bootstrap.h"
#include "src/storage/local_store_inspection.h"

#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <optional>
#include <span>
#include <string>
#include <vector>

namespace kwaque::broker {

// What the store step does with what it finds.
enum class store_purpose : std::uint8_t {
    // A broker's start: the store must be complete and match.
    start,
    // --initialize-store: finishes this store's initialization, or makes one
    // where nothing is found.
    initialize,
    // --initialize-store --add-device: one pristine data device joins a
    // complete store.
    add_device,
};

// One configured device, and what the store step found of it.
struct store_device final {
    std::filesystem::path path;
    storage::local_device_role role{storage::local_device_role::all};
    std::optional<std::string> mount_marker;
    // The identity read at its root, none while it holds none or is not read
    // yet; or what failed the device, met by the call `at`.
    runtime::result<std::optional<storage::local_found_identity>> found;
    start_call at{start_call::identity};
    // The file of its store that call was on.
    std::optional<runtime::file_path> file;

    // The store it holds: none when it holds none, or could not be read.
    [[nodiscard]] const storage::local_found_identity* store() const noexcept {
        return found && *found ? &**found : nullptr;
    }
};

struct store_judgement final {
    // What decided, the worst of what was found: damage, then a defect, then
    // a device the process cannot run without, then any other failure, then
    // what the configuration, the command or the host must change.
    start_verdict verdict;
    // Where the verdict was met: the device, by its configured index; the file
    // or directory there, for what its store holds; and the error.
    std::optional<std::size_t> device;
    std::optional<runtime::file_path> file;
    std::optional<runtime::operation_error> error;
    // Each names its device, what was found there and what resolves it.
    std::vector<std::string> reasons;
    // The IDs to open or write with: found ones kept, nothing where the
    // initialization mints.
    std::optional<model::cluster_id> cluster;
    std::optional<model::broker_id> broker;
    std::vector<std::optional<storage::device_store_id>> devices;
    // A start's data devices that failed, and that it goes on without: left
    // out of this process's store and tried again at the next start.
    std::vector<std::size_t> set_aside;
    // Every device holds a published identity: with initialize, the store
    // may already be complete.
    bool published{false};

    // Whether the store can be opened (start) or written (initialize,
    // add_device).
    [[nodiscard]] bool proceeds() const noexcept {
        return verdict.action == start_action::serve;
    }
};

// What a command answers where a start would mark damage: it is no store it
// finishes, and a start is what reads it as one it would serve.
[[nodiscard]] start_verdict
answered(start_verdict verdict, store_purpose purpose) noexcept;

// Judges what failed devices, in configured order, whichever call met it. A
// start goes on without a data device that failed as a device while another
// data device is left; any other failure, space and quota among them, is what
// it means for the process (start_error_action()). A command never goes on
// without a device, and leaves damage for a start to mark.
[[nodiscard]] store_judgement judge_store_failures(
  std::span<const store_device> devices, store_purpose purpose);

// Judges the devices in configured order, as a start reads every identity
// before it trusts any: the shard count first, naming the --smp value the
// store was made with; then what failed (judge_store_failures()); then one
// cluster, one broker and distinct device IDs across the found identities;
// then each device's role and metadata alignment against the configuration.
// `requested` is --cluster-id; `added` the index of --add-device's device.
[[nodiscard]] store_judgement judge_found_store(
  std::span<const store_device> devices,
  std::uint32_t shards,
  std::uint64_t metadata_alignment,
  store_purpose purpose,
  std::optional<model::cluster_id> requested,
  std::optional<std::size_t> added);

// Judges why a store was not opened, or not made: the device the call failed
// on, as judge_store_failures() judges one; or else what the state of each
// device inspected says. `opened` names the configured index of each device
// the call was given, and `outcome` failed with an error.
[[nodiscard]] store_judgement judge_opened_store(
  const storage::local_bootstrap_outcome& outcome,
  std::span<const store_device> devices,
  std::span<const std::size_t> opened,
  store_purpose purpose,
  std::optional<std::size_t> added);

} // namespace kwaque::broker
