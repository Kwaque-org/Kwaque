#pragma once

#include <seastar/core/abort_source.hh>
#include <seastar/core/file-types.hh>
#include <seastar/core/future.hh>
#include <seastar/util/log.hh>

#include <array>
#include <cstddef>
#include <cstdint>
#include <expected>
#include <filesystem>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <system_error>
#include <vector>

namespace kwaque::broker {

enum class host_check_severity : std::uint8_t { info, warning, error };

// Below the minimum a broker reports an error; below the recommendation, a
// warning.
inline constexpr std::uint64_t minimum_descriptor_limit = 10'000;
inline constexpr std::uint64_t recommended_descriptor_limit = 200'000;

inline constexpr std::size_t host_check_count = 13;
inline constexpr std::size_t filesystem_check_count = 3;

struct host_check_result final {
    std::string_view name;
    host_check_severity severity{host_check_severity::info};
    std::string observed;
    std::string_view expected;
};

// A device root's (device, inode) as stat reads it. The store step's device
// spec carries it and the device lock compares it with the root it locks, so
// a root replaced after the checks is refused there. The lock accepts no
// symbolic link on the root's path, so for any root it accepts this is the
// root itself.
struct device_root_identity final {
    std::uint64_t device{0};
    std::uint64_t inode{0};
    bool operator==(const device_root_identity&) const = default;
};

// The error says why no identity was read: the root is missing, unreadable or
// not a directory.
using device_root_observation
  = std::expected<device_root_identity, std::error_code>;

// A filesystem's class, free bytes and I/O queue are shared by every device
// on it, so they are graded once per filesystem.
struct host_filesystem_report final {
    std::array<host_check_result, filesystem_check_count> checks;
};

struct host_device_report final {
    std::filesystem::path root;
    device_root_observation identity;
    host_check_result check;
    // Index into `host_check_report::filesystems`.
    std::size_t filesystem{0};
};

struct host_check_report final {
    // Graded once for the host.
    std::array<host_check_result, host_check_count> checks;
    // The host's physical memory as graded; nothing when unobserved. A
    // refused storage plan searches its least shard memory up to it.
    std::optional<std::uint64_t> physical_memory_bytes;
    std::vector<host_filesystem_report> filesystems;
    // In the order the roots were given.
    std::vector<host_device_report> devices;
};

namespace detail {

// Missing observations remain unknown; they never imply a passing check.
struct host_snapshot final {
    std::optional<std::uint64_t> physical_memory_bytes;
    std::optional<std::uint64_t> swap_bytes;
    std::optional<std::uint64_t> cgroup_memory_bytes;
    std::optional<std::uint64_t> cgroup_cpu_count;
    std::optional<std::uint64_t> cgroup_cpu_quota_millicores;
    std::optional<std::uint64_t> nofile_soft;
    std::optional<std::uint64_t> nofile_hard;
    std::optional<std::uint64_t> swappiness;
    std::optional<std::uint64_t> aio_max_nr;
    std::string clocksource;
    std::string hugepages;
    std::string cgroup_version;
    bool io_calibration_configured{false};
};

struct filesystem_snapshot final {
    std::optional<seastar::fs_type> filesystem;
    std::optional<std::uint64_t> free_disk_bytes;
    bool io_device_match{false};
    bool io_rates_finite{false};
};

[[nodiscard]] std::optional<std::uint64_t>
parse_cpu_count(std::string_view text) noexcept;
[[nodiscard]] std::optional<std::uint64_t>
parse_cpu_quota(std::string_view text) noexcept;
[[nodiscard]] std::array<host_check_result, host_check_count>
evaluate_host_checks(const host_snapshot& snapshot);
[[nodiscard]] host_filesystem_report evaluate_filesystem_checks(
  const filesystem_snapshot& snapshot, bool io_calibration_configured);
[[nodiscard]] host_check_result
evaluate_device_root(const device_root_observation& identity);

// Reads one bounded kernel pseudo-file; `root` exists for test fixtures.
[[nodiscard]] std::optional<std::string> read_host_file(
  const std::filesystem::path& root, std::string_view absolute_path);

} // namespace detail

// Grades the host once and every device root, each filesystem holding one
// once. The roots and the abort source are borrowed until completion.
// Read-only: nothing is tuned and no usable directory is rejected.
[[nodiscard]] seastar::future<host_check_report> inspect_host(
  std::span<const std::filesystem::path> device_roots,
  bool io_calibration_configured,
  const seastar::abort_source& startup_abort,
  std::filesystem::path kernel_root = "/");

// Each filesystem's line names every device on it; each root's line names
// its device.
void log_host_checks(const host_check_report& report, seastar::logger& logger);

// Raises the soft open-file limit to the hard limit; nothing outside the
// process changes.
void raise_descriptor_limit(seastar::logger& logger);

} // namespace kwaque::broker
