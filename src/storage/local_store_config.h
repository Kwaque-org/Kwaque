#pragma once

#include "src/base/error.h"
#include "src/base/units.h"
#include "src/storage/local_metadata.h"
#include "src/storage/local_paths.h"

#include <concepts>
#include <cstdint>
#include <optional>
#include <span>
#include <string_view>
#include <vector>

namespace kwaque::storage {
// As many as the runtime has I/O queues: a device beyond them would share an
// unlimited one, where no scheduling share holds.
inline constexpr std::size_t maximum_local_devices = 8;
// Configuration admission, not a change to the u32 wire representation.
inline constexpr std::uint32_t maximum_local_shards = 65536;
inline constexpr std::size_t maximum_broker_entries = 8;
// Made by mkfs at a file system's root, so at a device mounted at its root:
// admitted at every root, whatever it is, and never entered.
inline constexpr std::string_view local_lost_and_found_name{"lost+found"};
// In each control shard's directory: the metadata journal's files, which are
// the journal's to name and to judge. Storage makes the directory and never
// enters it, and a store without it is whole.
inline constexpr std::string_view local_journal_directory{"metadata"};
struct local_directory_identity final {
    std::uint64_t device, inode;
    bool operator==(const local_directory_identity&) const = default;
};
struct local_device_spec final {
    runtime::file_path root;
    local_store_context owner;
    local_store_identity identity;
    // Supplied by the host owner, never read from store.meta or generic stat.
    local_directory_identity directory;
    // The least a new segment there may align to, as the device reported when
    // it was probed (device_segment_alignment()).
    storage_alignment segment_alignment;
    std::optional<runtime::file_name> mount_marker;
    // The broker's own files and directories at the root, beside the PID
    // file and the marker: never storage entries and never descended, so a
    // root holding only them is pristine. Named by the broker, at most
    // maximum_broker_entries.
    std::vector<runtime::file_name> broker_entries;
    [[nodiscard]] bool controls() const noexcept {
        return identity.role != local_device_role::data;
    }
    [[nodiscard]] bool stores_data() const noexcept {
        return identity.role != local_device_role::wal_control;
    }
    [[nodiscard]] result<local_store_context>
    shard_owner(std::uint32_t shard) const noexcept {
        if (shard >= identity.shard_count)
            return failure(errc::invalid_argument);
        return local_store_context::make(
          owner.cluster(), owner.broker(), owner.device(), shard);
    }
    bool operator==(const local_device_spec&) const = default;
};
// What a name at a device's root is to the store: the one rule of what a root
// may hold, for whoever reads a root and for whoever names something there.
enum class local_root_entry : std::uint8_t {
    // Nothing the store or the broker knows.
    none,
    // The store's own: its identity, a temporary of it and the shards.
    identity,
    identity_temporary,
    shards,
    // The broker's, beside the store: a regular file.
    broker_file,
    // The same, whatever it is, and never entered.
    broker_entry,
};
// What `name` is at every root.
[[nodiscard]] local_root_entry
local_root_entry_of(std::string_view name) noexcept;
// And at the root of `spec`, whose marker and broker entries are its own to
// name.
[[nodiscard]] local_root_entry local_root_entry_of(
  const local_device_spec& spec, std::string_view name) noexcept;

[[nodiscard]] runtime::result<void>
validate_local_device_spec(const local_device_spec&);
[[nodiscard]] runtime::result<void>
  validate_local_device_set(std::span<const local_device_spec>);

// The external owner holds every directory lock through all storage work and
// validates the independently expected directory/device/alias/mount binding.
template<typename Owner>
concept local_directory_owner = requires(
  Owner& owner, const local_device_spec& spec) {
    {
        owner.validate(spec)
    } -> std::same_as<seastar::future<runtime::result<void>>>;
};
// Creation is for a newly assigned device context or its known interrupted
// bootstrap, never a way to recover erased metadata from an existing device.
//
// add_devices is for a store that exists and gains data devices. A device
// that is not named must hold the store already: no record lists the devices
// a store had, so one it had and lost looks like a new one. It never makes a
// first store, and it never initializes a control device.
enum class local_store_intent : std::uint8_t {
    create_or_resume,
    must_exist,
    add_devices
};
struct local_store_open_options final {
    local_store_intent intent{local_store_intent::must_exist};
    // With add_devices: the data devices this start adds, by identity,
    // borrowed for the call.
    std::span<const device_store_id> added{};
    // Whether the temporaries of interrupted publications on existing
    // devices are removed once the intent is accepted. False for a check
    // that must write nothing.
    bool remove_temporaries{true};
};
struct local_store_io_limits final {
    bytes::allocation_charge_fn charge{nullptr};
    byte_count operation_bytes{256_KiB};
    byte_count metadata_bytes{64_KiB};
    // Excluded from codec budgets; caller-qualified native/control/frame cost.
    byte_count execution_bytes{64_KiB};
    bool operator==(const local_store_io_limits&) const noexcept = default;
    [[nodiscard]] runtime::result<void> validate() const noexcept;
};
enum class local_store_state : std::uint8_t {
    pristine,
    incomplete,
    existing,
    unsupported,
    corrupt
};
// What restart concludes about one device, or the configured set, before any
// mutation. Ordered by severity; the set takes its most severe device.
enum class recovery_store_verdict : std::uint8_t {
    // An existing store this configuration owns.
    ready,
    // A read or ownership check failed: never absent, empty or torn.
    unavailable,
    incomplete,
    // Nothing where a store must exist: a lost disk never looks empty.
    lost,
    // A newer or unknown format: its bytes stay as they are.
    unsupported,
    // Metadata fails integrity or names another store or device.
    corrupt,
};
// The verdict a failed read of authoritative metadata establishes, or nothing
// for a failure of the operation itself (budget, abort, a bad argument).
[[nodiscard]] std::optional<recovery_store_verdict>
  recovery_failure_verdict(errc) noexcept;
[[nodiscard]] recovery_store_verdict
  recovery_state_verdict(local_store_state) noexcept;

struct local_store_report final {
    local_store_state state{local_store_state::pristine};
    bool identity_present{false};
    bool bootstrap_compatible{false};
    bool has_payload{false};
    std::uint32_t controls{0};
    // Shards whose control record names no WAL head: a start fills their
    // WAL whole. And what the WAL files, spares and control reserves found
    // for them already hold, which that fill does not need again.
    std::uint32_t headless_controls{0};
    byte_count headless_held{};
    // Segment directories holding a creation prefix but no publication: no
    // append can have reached them. Retained; never a store-wide gap.
    std::uint32_t interrupted_creations{0};
    // Segment directories under their deleting name: removals a crash or a
    // stop left; never a store-wide gap.
    std::uint32_t deleting_segments{0};
    // Why it is unsupported or corrupt; and the file or directory that was
    // being read, or, for an incomplete one, the first found missing or whose
    // own entries are.
    std::optional<runtime::operation_error> reason;
    std::optional<runtime::file_path> place;
};
} // namespace kwaque::storage
