#pragma once

#include "src/base/units.h"

#include <sys/types.h>

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <memory>
#include <stdexcept>
#include <string_view>

namespace kwaque::broker {

// The file in the data directory that refuses every start while it exists. A
// broker that finds its store damaged writes it before it ends with status 13,
// because the status alone stops only the service manager's own restarts, and
// no start reads a sealed extent again to find the damage a reader found. The
// operator removes it after inspecting the store and repairing, restoring or
// quarantining what it names; nothing in the broker removes it.
inline constexpr std::string_view damage_marker_name{".kwaque-store-damaged"};
inline constexpr std::size_t damage_marker_capacity = 4_KiB;

// A start refused because the marker exists, or cannot be told absent. The
// message names the marker and holds its text.
class store_damaged final : public std::runtime_error {
public:
    using std::runtime_error::runtime_error;
};

// Refuses with `store_damaged` while the data directory holds the marker,
// printing what it says, or when whether it does cannot be read.
void refuse_if_store_damaged(const std::filesystem::path& data_directory);

// The steps of writing the marker, for an outcome to name the one that
// failed.
enum class damage_marker_step : std::uint8_t {
    none,
    create,
    open_existing,
    write,
    sync,
    sync_directory,
};

[[nodiscard]] std::string_view to_string(damage_marker_step step) noexcept;

struct damage_marker_outcome final {
    // The marker's name is synced in the data directory, which is what
    // refuses a start, whether its text was written or not.
    bool durable{false};
    // The marker an earlier finding left, which is kept since it names the
    // first.
    bool kept{false};
    // Another finder in this process claimed the writer first and writes it.
    bool claimed_elsewhere{false};
    // The first step that failed, when one did, and its error.
    damage_marker_step failed{damage_marker_step::none};
    int error{0};
};

struct damage_marker_operations final {
    int (*open)(const char* path, int flags, mode_t mode) noexcept;
    ssize_t (*write)(
      int descriptor, const void* data, std::size_t size) noexcept;
    int (*fsync)(int descriptor) noexcept;
    int (*close)(int descriptor) noexcept;
};

// Writes the marker on the way out of a process that found damage: its path
// and its text's storage are made at start, so writing allocates nothing,
// and it may run on any thread. Its directory is opened then too, and a
// descriptor is kept to make the marker with, since a process may find damage
// when it has none left. The first caller claims it; it writes once.
class prepared_damage_marker final {
public:
    // A directory too long to name the marker in is refused, and one that
    // cannot be opened.
    explicit prepared_damage_marker(
      const std::filesystem::path& data_directory);
    // Only for tests that script the file system's calls.
    prepared_damage_marker(
      const std::filesystem::path& data_directory,
      damage_marker_operations operations);
    ~prepared_damage_marker();
    prepared_damage_marker(const prepared_damage_marker&) = delete;
    prepared_damage_marker& operator=(const prepared_damage_marker&) = delete;

    // Creates the marker exclusively, writes its text, and syncs it and the
    // data directory, so the refusal survives a host crash after the exit.
    // `kind` says what was found, `where` names its place (shard, device,
    // segment and offset, WAL file and position, or decision record) and
    // `error` the error; each is kept on its line, control bytes escaped, and
    // cut to fit after the operator's steps, which come first. A marker already
    // there is kept and synced. Once the marker is there every later step is
    // made whatever an earlier one came to: the name alone refuses a start.
    [[nodiscard]] damage_marker_outcome write(
      std::string_view kind,
      std::string_view where,
      std::string_view error) noexcept;

    [[nodiscard]] std::string_view path() const noexcept;

private:
    struct storage;

    [[nodiscard]] int open(const char* path, int flags) noexcept;
    [[nodiscard]] bool sync(int descriptor) noexcept;
    [[nodiscard]] bool write_all(int descriptor, std::string_view) noexcept;
    void close_quietly(int descriptor) noexcept;

    std::unique_ptr<storage> storage_;
    damage_marker_operations operations_;
    // The data directory, for its sync, and the descriptor given up for the
    // marker's own.
    int directory_{-1};
    int kept_{-1};
    std::atomic<bool> claimed_{false};
};

} // namespace kwaque::broker
