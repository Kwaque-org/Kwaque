#ifndef KWAQUE_SRC_RUNTIME_FILE_FLIGHT_H_
#define KWAQUE_SRC_RUNTIME_FILE_FLIGHT_H_

#include "src/runtime/error.h"
#include "src/runtime/operation_statistics.h"
#include "src/runtime/time.h"

#include <seastar/core/shared_ptr.hh>

#include <array>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <optional>
#include <string>
#include <string_view>
#include <utility>

namespace kwaque::runtime {

// Whether `path` is `root` or under it, both absolute and normal.
[[nodiscard]] constexpr bool
path_covers(std::string_view root, std::string_view path) noexcept {
    return root == "/"
           || (path.starts_with(root)
               && (path.size() == root.size() || path[root.size()] == '/'));
}

// What a stamp holds while no file operation is in flight.
inline constexpr std::uint64_t no_file_operation_in_flight
  = std::numeric_limits<std::uint64_t>::max();

// What another thread reads of one shard's operations on one device. Only that
// shard writes it, so each is a load and a store of its own.
struct file_flight_stamp final {
    // When the oldest operation in flight started.
    std::atomic<std::uint64_t> start{no_file_operation_in_flight};
    // Counts the native writes and syncs the device completed: while it moves,
    // the device makes progress.
    std::atomic<std::uint64_t> progress{0};
};

// `stamp`, when given, is written each time what it says changes. It outlives
// the file system.
struct file_flight_watch final {
    monotonic_time (*now)() noexcept {nullptr};
    file_flight_stamp* stamp{nullptr};
};

// The file operations in flight on one device of one shard, in the order
// they started: no allocation, no task and no timer.
class file_flight final {
public:
    // One operation's place in the order; empty when its device keeps none.
    class entry final {
    public:
        explicit entry(file_flight* flight) noexcept
          : flight_(flight) {
            if (flight_ == nullptr) return;
            start_ = flight_->watch_.now().nanoseconds();
            earlier_ = flight_->newest_;
            (earlier_ ? earlier_->later_ : flight_->oldest_) = this;
            flight_->newest_ = this;
            if (flight_->oldest_ == this) flight_->publish();
        }
        entry(const entry&) = delete;
        entry& operator=(const entry&) = delete;
        // The token moves with its operation; its place does not change.
        entry(entry&& other) noexcept
          : flight_(std::exchange(other.flight_, nullptr))
          , earlier_(std::exchange(other.earlier_, nullptr))
          , later_(std::exchange(other.later_, nullptr))
          , start_(other.start_) {
            if (flight_ == nullptr) return;
            (earlier_ ? earlier_->later_ : flight_->oldest_) = this;
            (later_ ? later_->earlier_ : flight_->newest_) = this;
        }
        entry& operator=(entry&&) = delete;
        ~entry() {
            if (flight_ == nullptr) return;
            const bool first = flight_->oldest_ == this;
            (earlier_ ? earlier_->later_ : flight_->oldest_) = later_;
            (later_ ? later_->earlier_ : flight_->newest_) = earlier_;
            if (first) flight_->publish();
        }
        void progressed() noexcept {
            if (flight_ != nullptr) flight_->progressed();
        }

    private:
        friend class file_flight;
        file_flight* flight_;
        entry* earlier_{nullptr};
        entry* later_{nullptr};
        std::uint64_t start_{0};
    };

    explicit file_flight(file_flight_watch watch) noexcept
      : watch_(watch) {
        publish();
    }
    file_flight(const file_flight&) = delete;
    file_flight& operator=(const file_flight&) = delete;
    ~file_flight() {
        if (watch_.stamp != nullptr)
            watch_.stamp->start.store(
              no_file_operation_in_flight, std::memory_order_relaxed);
    }

private:
    // One store, and only when the oldest operation changed; released, so a
    // reader that sees it sees the progress counted before it.
    void publish() noexcept {
        if (watch_.stamp == nullptr) return;
        watch_.stamp->start.store(
          oldest_ != nullptr ? oldest_->start_ : no_file_operation_in_flight,
          std::memory_order_release);
    }
    void progressed() noexcept {
        if (watch_.stamp == nullptr) return;
        auto& count = watch_.stamp->progress;
        count.store(
          count.load(std::memory_order_relaxed) + 1, std::memory_order_relaxed);
    }

    file_flight_watch watch_;
    entry* oldest_{nullptr};
    entry* newest_{nullptr};
};

// Shared by a file system and every file it opened on the device, so that an
// admitted operation cannot outlive the order it is in.
using file_flight_ptr = seastar::lw_shared_ptr<file_flight>;

// One file operation, counted; in its device's flight only when it is a
// write-side one (a write, a flush or sync, an allocation, a truncation, an
// open that creates or truncates, a rename, a removal, a directory sync).
// Reads, stats, listings, space samples and closes carry no flight.
class file_operation final {
public:
    file_operation(
      operation_statistics& statistics, file_flight* flight) noexcept
      : metric_(statistics.accept())
      , flight_(flight) {}
    file_operation(file_operation&&) noexcept = default;
    file_operation& operator=(file_operation&&) = delete;

    void add_completed_bytes(std::uint64_t bytes) noexcept {
        metric_.add_completed_bytes(bytes);
    }
    // The device completed a native write or sync of this operation. Nothing
    // else is progress: a file system refuses, fails, and changes names and
    // sizes in memory while its device is stuck.
    void progressed() noexcept { flight_.progressed(); }

private:
    operation_statistics::reservation metric_;
    file_flight::entry flight_;
};

// One shard's file system keeps the operations of each watched device
// apart, by the root its files are under. Roots do not nest.
class file_flights final {
public:
    static constexpr std::size_t maximum_devices = 8;

    // Operations under `root` are kept in start order from here on. Files
    // already open are not: watch a device before anything on it is opened.
    [[nodiscard]] result<void>
    watch(std::string_view root, file_flight_watch watching) {
        if (watching.now == nullptr || root.empty() || root.back() == '/')
            return failure(
              operation_error{errc::invalid_argument, operation_kind::file});
        for (std::size_t i = 0; i != count_; ++i)
            if (
              path_covers(devices_[i].root, root)
              || path_covers(root, devices_[i].root))
                return failure(
                  operation_error{errc::already_exists, operation_kind::file});
        if (count_ == maximum_devices)
            return failure(
              operation_error{errc::resource_exhausted, operation_kind::file});
        devices_[count_].root = std::string{root};
        devices_[count_].flight = seastar::make_lw_shared<file_flight>(
          watching);
        ++count_;
        return {};
    }
    // The order a path's operations are kept in; none for a path under no
    // watched root.
    [[nodiscard]] const file_flight_ptr&
    under(std::string_view path) const noexcept {
        for (std::size_t i = 0; i != count_; ++i)
            if (path_covers(devices_[i].root, path)) return devices_[i].flight;
        return none_;
    }

private:
    struct device final {
        std::string root;
        file_flight_ptr flight;
    };
    std::array<device, maximum_devices> devices_;
    std::size_t count_{0};
    file_flight_ptr none_;
};

} // namespace kwaque::runtime

#endif // KWAQUE_SRC_RUNTIME_FILE_FLIGHT_H_
