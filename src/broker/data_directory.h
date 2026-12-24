#pragma once

#include <seastar/core/abort_source.hh>
#include <seastar/core/future.hh>

#include <filesystem>
#include <stdexcept>
#include <string_view>
#include <vector>

namespace kwaque::broker {

// The data directory's writability probe. Its own name, apart from the
// deployment probe's: it runs before the PID-file lock, so a start that is
// about to be refused must not touch a file a running broker keeps.
inline constexpr std::string_view data_directory_probe_name{
  ".kwaque-write-probe"};

// A file whose presence shows the data directory is mounted, required with
// storage_strict_data_init.
inline constexpr std::string_view data_directory_marker_name{
  ".kwaque_data_dir"};

// The data directory is not what the configuration describes: missing, without
// its mount marker, or not the broker's to write. No restart changes that.
class data_directory_refused final : public std::runtime_error {
public:
    using std::runtime_error::runtime_error;
};

struct data_directory_options final {
    // data_directory_marker_name must be there, and nothing is made.
    bool require_mount_marker;
    // A missing one is made, as only --initialize-store asks.
    bool create;
};

// Checks the data directory and that it takes a file. `made` gains each
// directory it makes. `abort` belongs to the calling shard and outlives the
// returned future.
[[nodiscard]] seastar::future<> prepare_data_directory(
  std::filesystem::path path,
  data_directory_options options,
  seastar::abort_source& abort,
  std::vector<std::filesystem::path>& made);

} // namespace kwaque::broker
