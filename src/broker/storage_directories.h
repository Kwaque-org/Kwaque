#pragma once

#include "src/broker/pid_file.h"
#include "src/broker/start_verdict.h"
#include "src/runtime/error.h"
#include "src/runtime/file.h"
#include "src/storage/local_store_config.h"

#include <seastar/core/abort_source.hh>
#include <seastar/core/future.hh>

#include <cstddef>
#include <filesystem>
#include <memory>
#include <optional>
#include <span>
#include <utility>
#include <vector>

namespace kwaque::broker {
// The root a configured device's files are named under: absolute, normalized
// and with no trailing separator. Its store spec and every shard's file
// flights name it so, since a flight finds a file's device by this prefix.
// invalid_argument when the path cannot be made absolute.
[[nodiscard]] runtime::result<runtime::file_path>
device_root(const std::filesystem::path& configured);

// What a device's lock is taken by, before its store identity is read: its
// configured root, the (device, inode) the host checks read there and its
// mount marker.
struct device_lock_spec final {
    runtime::file_path root;
    storage::local_directory_identity directory;
    std::optional<runtime::file_name> mount_marker;
    bool operator==(const device_lock_spec&) const = default;
};

// The first two of `roots` that name one directory, or one inside the other.
[[nodiscard]] std::optional<std::pair<std::size_t, std::size_t>>
overlapping_roots(std::span<const runtime::file_path> roots) noexcept;

class storage_directories;

// Why one device was not locked, and the call that failed: its root,
// wrong_context where it is not the directory the host checks read or a part
// of its path is a link or no directory; its mount marker, not_found where
// there is none and wrong_context where it is no regular file there; or its
// kwaque.pid, wrong_context where that is no regular file of its own.
struct device_lock_failure final {
    start_call at;
    runtime::operation_error error;
};

struct device_locks final {
    // The locks held; none when a root or a marker failed for anything but its
    // device.
    std::unique_ptr<storage_directories> held;
    // One for each spec: nothing for a device that is locked, or held without
    // its lock.
    std::vector<std::optional<device_lock_failure>> failed;
    // One for each spec: why a device held without its lock has none, a
    // refusal of space or quota for its kwaque.pid (refuses_space()).
    std::vector<std::optional<runtime::operation_error>> unlocked;
};

// Startup composition. Every configured directory is checked and locked before
// storage inspection. A borrowed primary PID lock and this owner outlive all
// storage work; additional directory locks are retained here through teardown.
class storage_directories final {
public:
    // Locks each root by its configured path, before any identity is read
    // there. Every root and marker is checked before the first PID file is
    // made, and none is made when one failed for anything but its device
    // (fails_device()), which ends whoever asked. A device that failed, or
    // whose PID file cannot be made, is told in its place and the others are
    // locked; one whose PID file has no room to be made is held without a
    // lock and told in `unlocked`, and whether it is used so is the caller's.
    // Each root's kwaque.pid is locked, or the data directory's borrowed. A
    // kwaque.pid found there stays when the locks are released; one this call
    // made goes, unless keep_files() was called. A lock another process holds
    // throws pid_file_locked, and a request on `abort` ends the wait for a file
    // system that does not answer and throws. The roots do not overlap.
    [[nodiscard]] static seastar::future<device_locks> lock(
      std::span<const device_lock_spec>,
      std::span<const pid_file* const> borrowed,
      seastar::abort_source* abort);
    storage_directories(const storage_directories&) = delete;
    storage_directories& operator=(const storage_directories&) = delete;
    // The spec's root is one this owner holds, or wrong_context; and still
    // the directory and marker it held, with its PID file, where it holds one,
    // still the one it locked. Otherwise the device is gone (device_gone), as
    // when it was unmounted or another was mounted over it: nothing there is
    // what this process held, and nothing is said of the store it held.
    [[nodiscard]] seastar::future<runtime::result<void>>
    validate(const storage::local_device_spec&);
    // Leaves each PID file it made where it is when the locks are released, so
    // that a start can lock a device with no room to make one again. Called
    // once the store was opened: a start that ends before removes only what it
    // made.
    void keep_files() noexcept;

private:
    struct entry final {
        device_lock_spec spec;
        std::unique_ptr<pid_file> owned;
        // None for a device held without its lock.
        const pid_file* lock{nullptr};
    };
    storage_directories() = default;
    [[nodiscard]] seastar::future<runtime::result<void>>
    check_locked(const entry&) const;
    std::vector<entry> entries_;
};
static_assert(storage::local_directory_owner<storage_directories>);
} // namespace kwaque::broker
