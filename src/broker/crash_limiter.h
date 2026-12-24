#pragma once

#include "src/broker/startup_policy.h"

#include <seastar/core/abort_source.hh>
#include <seastar/core/file.hh>
#include <seastar/core/future.hh>
#include <seastar/core/semaphore.hh>

#include <array>
#include <cstdint>
#include <filesystem>
#include <optional>
#include <stdexcept>
#include <string_view>

namespace kwaque::broker {

class crash_loop_limit_reached final : public std::runtime_error {
public:
    crash_loop_limit_reached();
};

// What the crash limiter keeps in the data directory.
inline constexpr std::string_view crash_loop_file_name{".kwaque-crash-loop"};

namespace detail {

struct crash_loop_metadata final {
    std::uint64_t crash_count{0};
    std::array<char, 64> configuration_checksum{};
    std::int64_t last_start_milliseconds{0};
};

// An empty result refuses startup. A changed configuration or an elapsed period
// strictly greater than one hour resets the next count to one. Without a finite
// limit, the unsuccessful-start count saturates rather than wrapping.
[[nodiscard]] std::optional<std::uint64_t> next_crash_count(
  const std::optional<crash_loop_metadata>& previous,
  const configuration_identity& configuration,
  std::int64_t now_milliseconds,
  std::optional<std::uint32_t> limit) noexcept;

} // namespace detail

class crash_limiter final {
public:
    using clock_function = std::int64_t (*)() noexcept;

    explicit crash_limiter(clock_function clock = system_time_milliseconds);
    crash_limiter(const crash_limiter&) = delete;
    crash_limiter& operator=(const crash_limiter&) = delete;
    crash_limiter(crash_limiter&&) = delete;
    crash_limiter& operator=(crash_limiter&&) = delete;
    ~crash_limiter() = default;

    // The caller holds the data directory's PID lock until crash bookkeeping
    // finishes. One startup attempt per instance. A null limit disables
    // rejection but still counts unsuccessful starts. The tracker is written
    // over the block it holds, so a start that finds one needs no room; one
    // that must make it and is refused space or quota there throws
    // configuration_error naming the data directory, since no restart frees
    // either.
    [[nodiscard]] seastar::future<> start(
      const std::filesystem::path& data_directory,
      const detail::configuration_identity& configuration,
      bool developer_mode,
      seastar::abort_source& abort,
      std::optional<std::uint32_t> limit);

    // Only after completed startup and mandatory cleanup: the tracker, where
    // there is one, is written over its own block with no count and kept, so
    // the next start counts itself in it without room. Calls serialize; a
    // failure leaves the rest of the bookkeeping to retry.
    [[nodiscard]] seastar::future<> record_clean_shutdown();

    // For a start refused for what an operator must change, or ended by a stop
    // request, after the same cleanup: the tracker says again what start()
    // found, or no count where it found none, so this start is not counted
    // and those counted before it are. The count is written before a start
    // does anything, so one that is killed before this stays counted.
    [[nodiscard]] seastar::future<> withdraw_start();

    [[nodiscard]] static std::int64_t system_time_milliseconds() noexcept;

private:
    friend class crash_limiter_test_access;
    // The tracker at `path`, opened as it is; where there is none, made when
    // `make` says so (`made` then set), and otherwise nothing.
    [[nodiscard]] static seastar::future<std::optional<seastar::file>>
    open_tracker(const std::filesystem::path& path, bool make, bool& made);
    // Writes `record` over the tracker's block, where there is a tracker. The
    // caller holds cleanup_.
    [[nodiscard]] seastar::future<>
    rewrite(const detail::crash_loop_metadata& record);

    clock_function clock_;
    seastar::future<std::optional<seastar::file>> (*open_tracker_)(
      const std::filesystem::path&, bool, bool&) = open_tracker;
    seastar::semaphore cleanup_{1};
    std::filesystem::path directory_;
    std::filesystem::path path_;
    // What start() found, before it counted itself.
    std::optional<detail::crash_loop_metadata> found_;
    // What a clean stop writes: this start's record with no count.
    detail::crash_loop_metadata clean_{};
    bool attempted_{false};
    // The clean stop still has its record to write.
    bool recorded_{false};
    // start() wrote its count.
    bool counted_{false};
};

} // namespace kwaque::broker
