#ifndef KWAQUE_SRC_RUNTIME_PRODUCTION_FILE_H_
#define KWAQUE_SRC_RUNTIME_PRODUCTION_FILE_H_

#include "src/runtime/error.h"
#include "src/runtime/file.h"
#include "src/runtime/file_flight.h"
#include "src/runtime/operation_statistics.h"
#include "src/runtime/shard_affinity.h"
#include "src/runtime/time.h"

#include <array>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <string_view>
#include <utility>

namespace kwaque::runtime::production {

// close() must be awaited before destruction. Concurrent close returns
// queue_full; after it settles, repeated close returns the cached outcome.
class directory_cursor final {
public:
    directory_cursor(directory_cursor&&) noexcept;
    directory_cursor& operator=(directory_cursor&&) noexcept;
    directory_cursor(const directory_cursor&) = delete;
    directory_cursor& operator=(const directory_cursor&) = delete;
    ~directory_cursor();
    [[nodiscard]] seastar::future<result<directory_page>>
    next(directory_page_limits limits);
    // Uses the retained directory; next/sync are single-flight, close joins
    // both.
    [[nodiscard]] seastar::future<result<void>> sync();
    [[nodiscard]] seastar::future<result<void>> close();

private:
    friend class file_system;
    struct state;
    explicit directory_cursor(std::unique_ptr<state> state) noexcept;
    std::unique_ptr<state> state_;
};

// Directories found real and not removed or renamed since: exact paths,
// bounded, so a miss only costs another check. Allocated once.
class verified_directories final {
public:
    verified_directories();
    [[nodiscard]] bool contains(std::string_view path) const noexcept;
    void insert(std::string_view path) noexcept;
    // Forgets the path and every path below it.
    void forget(std::string_view path) noexcept;

private:
    static constexpr std::size_t ways = 4;
    static constexpr std::size_t sets = 64;
    static constexpr std::size_t longest = 254;
    struct entry final {
        std::uint16_t length{0};
        std::array<char, longest> path{};
    };
    struct group final {
        std::array<entry, ways> entries{};
        std::uint8_t next{0};
    };
    std::unique_ptr<std::array<group, sets>> groups_;
};

class file_system final : public shard_affine {
public:
    using directory_cursor_type = directory_cursor;
    file_system()
      : statistics_(&statistics_owner_.get()) {}
    explicit file_system(operation_statistics_owner statistics)
      : statistics_owner_(std::move(statistics))
      , statistics_(&statistics_owner_.get()) {}

    file_system(const file_system&) = delete;
    file_system& operator=(const file_system&) = delete;
    file_system(file_system&&) = delete;
    file_system& operator=(file_system&&) = delete;

    [[nodiscard]] seastar::future<result<file>>
    open(file_path path, file_open_options options);
    [[nodiscard]] seastar::future<result<directory_cursor>>
    open_directory(file_path path);
    [[nodiscard]] seastar::future<result<bool>> exists(file_path path);
    [[nodiscard]] seastar::future<result<file_status>> stat(file_path path);
    [[nodiscard]] seastar::future<result<file_system_space>>
    space(file_path path);
    [[nodiscard]] seastar::future<result<directory_listing>>
    list(file_path path, directory_listing_limits limits);
    [[nodiscard]] seastar::future<result<void>>
    create_directories(file_path path);
    [[nodiscard]] seastar::future<result<void>> remove_file(file_path path);
    [[nodiscard]] seastar::future<result<void>>
    remove_directory(file_path path);
    [[nodiscard]] seastar::future<result<void>> rename(
      file_path source,
      file_path destination,
      file_rename_policy policy = file_rename_policy::replace);
    // Opens the directory, flushes it and closes it, after a failed flush
    // too: the first failure of the three.
    [[nodiscard]] seastar::future<result<void>> sync_directory(file_path path);
    // See verified_directory_memo. Removing or renaming a path forgets it and
    // everything below it first.
    [[nodiscard]] bool
    verified_directory(std::string_view path) const noexcept {
        assert_current();
        return verified_.contains(path);
    }
    void remember_directory(std::string_view path) noexcept {
        assert_current();
        verified_.insert(path);
    }

    [[nodiscard]] operation_statistics_snapshot statistics() const noexcept {
        assert_current();
        return statistics_->snapshot();
    }

    // Keeps the write-side operations under `root` in start order, apart from
    // every other device's. Called for each device before anything on it is
    // opened.
    [[nodiscard]] result<void>
    watch_device(const file_path& root, file_flight_watch watching) {
        assert_current();
        return flights_.watch(root.value(), watching);
    }

    // Whether the runtime schedules the device with this number on an I/O queue
    // of its own.
    [[nodiscard]] bool device_queue(std::uint64_t device) const noexcept;

    // When an open of this shard was first refused for want of descriptors
    // (EMFILE, ENFILE) since its last open that succeeded; none once one
    // has. Descriptors are the process's, not a device's: whoever owns the
    // process acts on a shortage that persists.
    [[nodiscard]] std::optional<monotonic_time>
    descriptor_short_since() const noexcept {
        assert_current();
        return descriptor_short_since_;
    }

private:
    // Each open's outcome, for descriptor_short_since().
    void opened() noexcept { descriptor_short_since_.reset(); }
    void open_refused(const operation_error& error) noexcept;
    // Opens a directory for a call that lists or syncs it, and tells the clock.
    // `path` is the caller's, which waits for it.
    [[nodiscard]] seastar::future<seastar::file>
    open_clocked(const file_path& path);

    // A write-side operation on `path`: in the flight of the device it is on.
    [[nodiscard]] file_operation admit(const file_path& path) noexcept {
        return file_operation{*statistics_, flights_.under(path.value()).get()};
    }
    // A read-side one (an existence check, a stat, a space sample, a listing,
    // an open that neither creates nor truncates): counted, in no flight.
    [[nodiscard]] file_operation admit_read() noexcept {
        return file_operation{*statistics_, nullptr};
    }

    operation_statistics_owner statistics_owner_;
    operation_statistics* statistics_;
    file_flights flights_;
    // Cursors that hold a listing page at once; see directory_cursor_memory.
    seastar::lw_shared_ptr<seastar::semaphore> cursor_slots_
      = seastar::make_lw_shared<seastar::semaphore>(64);
    verified_directories verified_;
    std::optional<monotonic_time> descriptor_short_since_;
};

static_assert(kwaque::runtime::file_system_backend<file_system>);
static_assert(kwaque::runtime::verified_directory_memo<file_system>);

} // namespace kwaque::runtime::production

#endif // KWAQUE_SRC_RUNTIME_PRODUCTION_FILE_H_
