#ifndef KWAQUE_SRC_RUNTIME_STALL_WATCH_H_
#define KWAQUE_SRC_RUNTIME_STALL_WATCH_H_

#include "src/runtime/file_flight.h"

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <utility>

namespace kwaque::runtime {

// A write-side operation held too long, as a thread that is no shard's sees
// it.
struct stalled_operation final {
    std::uint32_t shard{0};
    std::uint32_t device{0};
    // How long it was watched in flight while its shard completed nothing on
    // the device (stall_reading).
    std::uint64_t age_nanoseconds{0};
    // Set when the process's own end is what is held: what its stamp
    // (stall_stamps::ending()) said when it was read. Shard and device then
    // name nothing.
    std::optional<std::uint64_t> ending;
    bool operator==(const stalled_operation&) const = default;
};

// A judge's threshold and period: an operation watched for longer than the
// threshold is told; the stamps are read once a period.
struct stall_judge_config final {
    std::chrono::nanoseconds threshold;
    std::chrono::milliseconds period;
};

// One stamp for each shard and device. Each shard's stamps are its own cache
// lines, so a shard's stores never share a line with another's, and a
// device's is in one of them, so an operation writes one line.
class stall_stamps final {
public:
    static constexpr std::size_t devices = file_flights::maximum_devices;

    // A native allocation failure throws.
    explicit stall_stamps(std::uint32_t shards)
      : rows_(std::make_unique<row[]>(shards))
      , shards_(shards) {}
    stall_stamps(const stall_stamps&) = delete;
    stall_stamps& operator=(const stall_stamps&) = delete;

    [[nodiscard]] std::uint32_t shards() const noexcept { return shards_; }
    // The stamp of the process's own end, outside every shard: an end holds
    // it, so a stalled directory or standard error cannot hold the end
    // unwatched. While none does it holds no_file_operation_in_flight, and
    // otherwise when the one that took it did.
    [[nodiscard]] std::atomic<std::uint64_t>& ending() noexcept {
        return ending_;
    }
    [[nodiscard]] const std::atomic<std::uint64_t>& ending() const noexcept {
        return ending_;
    }
    // The stamp of one shard's device; none outside the table.
    [[nodiscard]] file_flight_stamp*
    at(std::uint32_t shard, std::size_t device) noexcept {
        return shard < shards_ && device < devices
                 ? &rows_[shard].stamps[device]
                 : nullptr;
    }
    [[nodiscard]] const file_flight_stamp*
    at(std::uint32_t shard, std::size_t device) const noexcept {
        return shard < shards_ && device < devices
                 ? &rows_[shard].stamps[device]
                 : nullptr;
    }
    // The process goes on without `device`: what is still held there ends
    // nothing. From any shard, for the life of the process.
    void set_aside(std::size_t device) noexcept {
        if (device < devices)
            aside_[device].store(true, std::memory_order_relaxed);
    }
    [[nodiscard]] bool aside(std::size_t device) const noexcept {
        return device < devices
               && aside_[device].load(std::memory_order_relaxed);
    }
    // How long the last reading watched the longest-held operation on
    // `device` across the shards (stall_reading): an operation counts only
    // while its shard completes nothing on the device. The stall judge ends
    // the process past its threshold; each shard's placement takes the
    // device out past its own lower one. Written by the reading's thread
    // alone, read by every shard.
    [[nodiscard]] std::uint64_t watched(std::size_t device) const noexcept {
        return device < devices
                 ? watched_[device].load(std::memory_order_relaxed)
                 : 0;
    }

private:
    friend class stall_reading;

    struct alignas(64) row final {
        std::array<file_flight_stamp, devices> stamps;
    };
    std::unique_ptr<row[]> rows_;
    std::uint32_t shards_;
    alignas(64) std::atomic<std::uint64_t> ending_{no_file_operation_in_flight};
    std::array<std::atomic<bool>, devices> aside_{};
    // Its own line: written once a reading, by the reading's thread only.
    alignas(64) std::array<std::atomic<std::uint64_t>, devices> watched_{};
};

// Readings of every stamp that hold an operation against its device only for
// the time they watched it while its shard completed nothing there:
// - each reading credits it the time since the previous one, at most two
//   periods, so a process or host stopped past the threshold is not ended as
//   it resumes, and one still stalled after it is ended once watched for the
//   threshold;
// - an operation is credited no more than its age, nor more than its age at
//   the previous reading plus this reading's credit, so one that became its
//   slot's oldest since is not credited what the one before it was;
// - a completion since the previous reading starts the count again: a device
//   that completes what is asked of it is busy, however long one operation
//   waits its turn, while what waits on a stuck command stops, and the
//   shard's completions there with it.
// Each reading publishes each device's longest watched time across the
// shards (stall_stamps::watched()), which placement reads: one rule, read
// once, for the judge's threshold and placement's.
class stall_reading final {
public:
    // The credit table, one slot a stamp. A native allocation failure throws.
    // `started` is the time of the reading before the first.
    stall_reading(
      stall_stamps& stamps,
      std::uint64_t threshold_nanoseconds,
      std::uint64_t period_nanoseconds,
      std::uint64_t started_nanoseconds)
      : stamps_(stamps)
      , slots_(std::make_unique<slot[]>(slot_count(stamps)))
      , threshold_(threshold_nanoseconds)
      , most_credit_(
          period_nanoseconds > max_period ? 2 * max_period
                                          : 2 * period_nanoseconds)
      , previous_(started_nanoseconds) {
        std::size_t index = 0;
        for (std::uint32_t shard = 0; shard != stamps_.shards(); ++shard)
            for (std::size_t device = 0; device != stall_stamps::devices;
                 ++device, ++index)
                slots_[index].progress = stamps_.at(shard, device)
                                           ->progress.load(
                                             std::memory_order_relaxed);
    }
    stall_reading(const stall_reading&) = delete;
    stall_reading& operator=(const stall_reading&) = delete;

    // Reads every stamp at `now`: the process's own end when it was watched
    // for longer than the threshold, since nothing else then ends the process;
    // otherwise the operation watched longest, when that is longer. A device
    // set aside is not read, and is published as watched for nothing.
    // Allocates nothing.
    [[nodiscard]] std::optional<stalled_operation>
    read(std::uint64_t now_nanoseconds) noexcept {
        const auto gap = now_nanoseconds > previous_
                           ? now_nanoseconds - previous_
                           : 0;
        if (now_nanoseconds > previous_) previous_ = now_nanoseconds;
        const auto credit = std::min(gap, most_credit_);
        const auto watched =
          [&](
            slot& kept, std::uint64_t start, std::uint64_t progress) noexcept {
              const bool progressed = std::exchange(kept.progress, progress)
                                      != progress;
              if (start == no_file_operation_in_flight || progressed) {
                  kept.watched = 0;
                  return false;
              }
              const auto age = now_nanoseconds > start ? now_nanoseconds - start
                                                       : 0;
              const auto before = age > gap ? age - gap : 0;
              kept.watched = std::min(
                {age, kept.watched + credit, before + credit});
              return kept.watched > threshold_;
          };
        std::optional<stalled_operation> found;
        std::array<std::uint64_t, stall_stamps::devices> longest{};
        std::size_t index = 0;
        for (std::uint32_t shard = 0; shard != stamps_.shards(); ++shard)
            for (std::size_t device = 0; device != stall_stamps::devices;
                 ++device, ++index) {
                if (stamps_.aside(device)) continue;
                const auto& stamp = *stamps_.at(shard, device);
                // The start first: whatever completed before the operation
                // it names became the oldest is then counted in the progress.
                const auto start = stamp.start.load(std::memory_order_acquire);
                const auto progress = stamp.progress.load(
                  std::memory_order_relaxed);
                auto& kept = slots_[index];
                const bool past = watched(kept, start, progress);
                longest[device] = std::max(longest[device], kept.watched);
                if (past && (!found || kept.watched > found->age_nanoseconds))
                    found = {
                      .shard = shard,
                      .device = static_cast<std::uint32_t>(device),
                      .age_nanoseconds = kept.watched,
                      .ending = std::nullopt};
            }
        for (std::size_t device = 0; device != stall_stamps::devices; ++device)
            stamps_.watched_[device].store(
              longest[device], std::memory_order_relaxed);
        const auto ending = stamps_.ending().load(std::memory_order_relaxed);
        if (auto& kept = slots_[index]; watched(kept, ending, 0))
            found = {
              .shard = 0,
              .device = 0,
              .age_nanoseconds = kept.watched,
              .ending = ending};
        return found;
    }

private:
    // No period is read as longer than a day, so a credit never overflows.
    static constexpr std::uint64_t max_period = 86'400'000'000'000ULL;
    struct slot final {
        std::uint64_t progress{0};
        std::uint64_t watched{0};
    };
    static std::size_t slot_count(const stall_stamps& stamps) noexcept {
        return std::size_t{stamps.shards()} * stall_stamps::devices + 1;
    }

    stall_stamps& stamps_;
    std::unique_ptr<slot[]> slots_;
    std::uint64_t threshold_;
    std::uint64_t most_credit_;
    std::uint64_t previous_;
};

} // namespace kwaque::runtime

#endif // KWAQUE_SRC_RUNTIME_STALL_WATCH_H_
