#pragma once

#include "src/base/error.h"
#include "src/base/invariant.h"
#include "src/base/units.h"
#include "src/runtime/deadline_wheel.h"
#include "src/runtime/deadlines.h"
#include "src/runtime/error.h"
#include "src/runtime/file.h"
#include "src/runtime/first_failure.h"
#include "src/runtime/shard_affinity.h"
#include "src/runtime/time.h"
#include "src/storage/device_placement.h"
#include "src/storage/local_paths.h"
#include "src/storage/local_store_config.h"

#include <seastar/core/condition-variable.hh>
#include <seastar/core/coroutine.hh>
#include <seastar/core/future.hh>
#include <seastar/core/scheduling.hh>
#include <seastar/core/with_scheduling_group.hh>
#include <seastar/util/noncopyable_function.hh>

#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdint>
#include <exception>
#include <memory>
#include <new>
#include <optional>
#include <span>
#include <utility>
#include <vector>

namespace kwaque::storage {

struct space_sampler_config final {
    std::uint64_t period_nanoseconds{space_sample_period_nanoseconds};
    // What is never promised to a segment: this part of the filesystem, and at
    // least this much. Seals, checkpoints and removals draw on it when nothing
    // else is left.
    std::uint32_t floor_percent{1};
    byte_count floor_minimum{1_GiB};
    // A filesystem whose free inodes are below this part of its inodes has
    // no room for a new segment, whatever its bytes.
    std::uint32_t inode_floor_percent{1};
    // Failed passes in a row after which the sampler reports the internal
    // failure that ends the process.
    std::uint32_t failed_passes{3};
    // A filesystem is in alert below this part of its capacity, and at least
    // alert_minimum, of bytes neither promised nor in use, or below this part
    // of its inodes free.
    std::uint32_t alert_percent{5};
    byte_count alert_minimum{2_GiB};
    std::uint32_t inode_alert_percent{5};
    [[nodiscard]] runtime::result<void> validate() const noexcept {
        if (
          period_nanoseconds == 0 || floor_percent > 100
          || inode_floor_percent > 100 || failed_passes == 0
          || alert_percent > 100 || inode_alert_percent > 100)
            return runtime::failure(detail::path_error(errc::invalid_argument));
        return {};
    }
};

// What one filesystem may still be promised, and one shard's part of it.
struct space_division final {
    byte_count floor, headroom, share;
    bool operator==(const space_division&) const = default;
};
// `available` is what an unprivileged process may use, `owed` what existing
// segments and logs may still write. The rest after the floor is divided
// evenly, so no shard promises what another already did.
[[nodiscard]] constexpr space_division divide_space(
  byte_count capacity,
  byte_count available,
  byte_count owed,
  std::uint32_t shards,
  const space_sampler_config& config) noexcept {
    space_division divided;
    divided.floor = std::max(
      byte_count{capacity.value() / 100 * config.floor_percent},
      config.floor_minimum);
    const auto held = divided.floor.checked_add(owed);
    if (held && *held < available && shards != 0) {
        divided.headroom = byte_count{available.value() - held->value()};
        divided.share = byte_count{divided.headroom.value() / shards};
    }
    return divided;
}
// Whether a filesystem's free inodes are below `percent` of its inodes. One
// that reports no inodes is never short of them.
[[nodiscard]] constexpr bool inodes_short(
  std::uint64_t inodes,
  std::uint64_t free_inodes,
  std::uint32_t percent) noexcept {
    return inodes != 0
           && static_cast<unsigned __int128>(free_inodes) * 100
                < static_cast<unsigned __int128>(inodes) * percent;
}
// The unpromised bytes a filesystem keeps out of alert: its part of the
// capacity, and at least the minimum.
[[nodiscard]] constexpr byte_count
alert_keep(byte_count capacity, const space_sampler_config& config) noexcept {
    return std::max(
      byte_count{capacity.value() / 100 * config.alert_percent},
      config.alert_minimum);
}
// Whether a filesystem is in alert: what is neither promised nor in use,
// `available` less `owed`, is below alert_keep(), or it is short of the inodes
// `inode_alert_percent` asks. It refuses nothing.
[[nodiscard]] constexpr bool in_alert(
  byte_count capacity,
  byte_count available,
  byte_count owed,
  std::uint64_t inodes,
  std::uint64_t free_inodes,
  const space_sampler_config& config) noexcept {
    const auto keep = alert_keep(capacity, config);
    const auto unpromised = available.value() > owed.value()
                              ? available.value() - owed.value()
                              : 0;
    return unpromised < keep.value()
           || inodes_short(inodes, free_inodes, config.inode_alert_percent);
}

// The one sampler of a process, on one shard: each period it asks each shard
// what it owes, then reads every filesystem and hands each shard its share. A
// filesystem that could not be read, or reported no capacity, is handed as not
// sampled, and so is every one when a shard's answer failed: each such failure
// is counted. One with nothing to read it for is handed as not sampled, and
// counts nothing. failed_passes passes in a row that throw report the internal
// failure, once.
class space_sampler final : public runtime::shard_affine {
public:
    static constexpr std::size_t maximum_pools = maximum_local_devices;
    using owed_bytes = std::array<byte_count, maximum_pools>;
    using pool_shares = std::array<device_pool_share, maximum_pools>;
    // A pool's filesystem as one read found it; nothing when no device is
    // left to read it for.
    using space_read
      = std::optional<runtime::result<runtime::file_system_space>>;

    struct providers final {
        // One directory on each filesystem, and each filesystem's identity
        // (its st_dev), which a shard matches a share to its pool by;
        // borrowed until stop().
        std::span<const runtime::file_path> pools;
        std::span<const std::uint64_t> filesystems;
        std::uint32_t shards{0};
        // Where every pass runs, and so every ask and hand it sends.
        seastar::scheduling_group group{seastar::current_scheduling_group()};
        // Reads a pool's filesystem, by its index: the runtime's sample. One
        // that answers nothing leaves the pool unsampled and counts nothing.
        seastar::noncopyable_function<seastar::future<space_read>(std::size_t)>
          space;
        // Asks a shard what it owes on each pool. From its answer until its
        // shares arrive that shard keeps promising from its last shares, and
        // takes what it places meanwhile from the new ones.
        seastar::noncopyable_function<
          seastar::future<runtime::result<owed_bytes>>(std::uint32_t)>
          owed;
        // Hands a shard its shares, a pool each.
        seastar::noncopyable_function<seastar::future<>(
          std::uint32_t, pool_shares)>
          hand;
        // The internal failure: told once, after failed_passes passes in a
        // row threw. It must not throw.
        seastar::noncopyable_function<void(
          const runtime::first_failure&) noexcept>
          failed;
    };
    // What the last sample found of one pool.
    struct view final {
        bool sampled{false};
        bool read_only{false};
        byte_count capacity, available, owed;
        std::uint64_t inodes{0}, free_inodes{0};
        bool inodes_short{false}, alert{false};
        space_division divided;
    };

    [[nodiscard]] static runtime::result<std::unique_ptr<space_sampler>>
    make(providers given, space_sampler_config config) {
        if (auto valid = config.validate(); !valid)
            return runtime::failure(valid.error());
        if (
          given.pools.empty() || given.pools.size() > maximum_pools
          || given.filesystems.size() != given.pools.size() || given.shards == 0
          || given.shards > maximum_local_shards || !given.space || !given.owed
          || !given.hand || !given.failed)
            return runtime::failure(detail::path_error(errc::invalid_argument));
        try {
            auto made = std::unique_ptr<space_sampler>{
              new space_sampler(std::move(given), config)};
            made->asked_.reserve(made->given_.shards);
            made->handed_.reserve(made->given_.shards);
            return made;
        } catch (const std::bad_alloc&) {
            return runtime::failure(
              detail::path_error(errc::resource_exhausted));
        }
    }
    space_sampler(const space_sampler&) = delete;
    space_sampler& operator=(const space_sampler&) = delete;
    // Its sampling must have been joined (stop()), and no pass may run: each
    // refers to it.
    ~space_sampler() {
        static_cast<void>(period_.cancel());
        KWAQUE_INVARIANT(
          invariant_id{"KQ-SPACE-SAMPLER-JOINED"},
          !running_ && !joining_ && !sampling_,
          "space sampler destroyed before its sampling was joined");
    }

    // What the passes divide and judge by.
    [[nodiscard]] const space_sampler_config& config() const noexcept {
        return config_;
    }
    // The last pass whose read of a pool's filesystem succeeded, whether or
    // not every shard answered it: what that filesystem last held. Nothing
    // before the first read.
    [[nodiscard]] view last_read(std::size_t pool) const noexcept {
        assert_current();
        return pool < read_.size() ? read_[pool] : view{};
    }
    [[nodiscard]] view last(std::size_t pool) const noexcept {
        assert_current();
        return pool < last_.size() ? last_[pool] : view{};
    }
    [[nodiscard]] std::uint64_t samples() const noexcept {
        assert_current();
        return samples_;
    }
    // Passes that threw, in a row up to the last one.
    [[nodiscard]] std::uint32_t failed_passes() const noexcept {
        assert_current();
        return failing_;
    }
    [[nodiscard]] runtime::first_failure failure() const {
        assert_current();
        return ended_;
    }
    // Answers and reads that failed, in every pass: each left pools unsampled.
    [[nodiscard]] std::uint64_t sample_failures() const noexcept {
        assert_current();
        return sample_failures_;
    }

    // One sample, one at a time. Every call it starts is joined, even in a pass
    // that threw.
    [[nodiscard]] seastar::future<> sample() {
        assert_current();
        if (sampling_) co_return;
        sampling_ = true;
        runtime::first_failure thrown;
        std::array<view, maximum_pools> seen{};
        // Every shard is asked at once; the answers are added up.
        bool answered = true;
        asked_.clear();
        for (std::uint32_t shard = 0; shard != given_.shards; ++shard) {
            try {
                asked_.push_back(given_.owed(shard));
            } catch (...) {
                thrown.observe(std::current_exception());
                answered = false;
                ++sample_failures_;
            }
        }
        for (auto& asked : asked_) {
            try {
                const auto owed = co_await std::move(asked);
                if (!owed) {
                    answered = false;
                    ++sample_failures_;
                    continue;
                }
                for (std::size_t pool = 0; pool != given_.pools.size();
                     ++pool) {
                    const auto more = seen[pool].owed.checked_add(
                      (*owed)[pool]);
                    if (more)
                        seen[pool].owed = *more;
                    else
                        answered = false;
                }
            } catch (...) {
                thrown.observe(std::current_exception());
                answered = false;
                ++sample_failures_;
            }
        }
        asked_.clear();
        // Read after every answer: what a file grew by since is in its
        // shard's owed bytes and in this reading both.
        for (std::size_t pool = 0; pool != given_.pools.size(); ++pool) {
            try {
                const auto answered = co_await given_.space(pool);
                if (!answered) continue;
                const auto& read = *answered;
                // A filesystem of no capacity says nothing of its room.
                if (!read || read->capacity().value() == 0) {
                    ++sample_failures_;
                    continue;
                }
                seen[pool].sampled = true;
                seen[pool].read_only = read->read_only();
                seen[pool].capacity = read->capacity();
                seen[pool].available = read->available();
                seen[pool].inodes = read->inodes();
                seen[pool].free_inodes = read->free_inodes();
                seen[pool].inodes_short = inodes_short(
                  read->inodes(),
                  read->free_inodes(),
                  config_.inode_floor_percent);
            } catch (...) {
                thrown.observe(std::current_exception());
                ++sample_failures_;
            }
        }
        pool_shares shares{};
        for (std::size_t pool = 0; pool != given_.pools.size(); ++pool) {
            auto& found = seen[pool];
            // What a shard owes is not known: nothing is promised anywhere.
            found.sampled = found.sampled && answered;
            if (!found.sampled) continue;
            found.divided = divide_space(
              found.capacity,
              found.available,
              found.owed,
              given_.shards,
              config_);
            found.alert = in_alert(
              found.capacity,
              found.available,
              found.owed,
              found.inodes,
              found.free_inodes,
              config_);
            shares[pool] = device_pool_share{
              .sampled = true,
              .read_only = found.read_only,
              .share = found.divided.share,
              .inodes_short = found.inodes_short,
              .window = byte_count{
                found.divided.floor.value() / given_.shards}};
        }
        for (std::size_t pool = 0; pool != given_.pools.size(); ++pool)
            shares[pool].filesystem = given_.filesystems[pool];
        handed_.clear();
        for (std::uint32_t shard = 0; shard != given_.shards; ++shard) {
            try {
                handed_.push_back(given_.hand(shard, shares));
            } catch (...) {
                thrown.observe(std::current_exception());
            }
        }
        for (auto& handed : handed_) {
            try {
                co_await std::move(handed);
            } catch (...) {
                thrown.observe(std::current_exception());
            }
        }
        handed_.clear();
        last_ = seen;
        // A read that failed leaves the last one that did not standing.
        for (std::size_t pool = 0; pool != given_.pools.size(); ++pool)
            if (seen[pool].capacity.value() != 0) read_[pool] = seen[pool];
        ++samples_;
        counted(thrown);
        sampling_ = false;
    }

    // Samples once, and then every period from the shard's `deadlines`, which
    // outlive stop(); a period that a sample overran is not caught up. Ready
    // once the first pass handed every shard its shares, so nothing that
    // places a segment waits for a first sample: refused, sampling nothing
    // more, when that pass threw. Which pools it left unsampled (last()) is
    // its caller's to judge.
    [[nodiscard]] seastar::future<runtime::result<void>>
    start(runtime::deadlines_handle deadlines) {
        assert_current();
        if (running_ || stopping_ || sampling_)
            co_return runtime::failure(detail::path_error(errc::closed));
        try {
            co_await seastar::with_scheduling_group(
              given_.group, [this] { return sample(); });
        } catch (...) {
            sampling_ = false;
            co_return runtime::failure(detail::answer_thrown(ended_));
        }
        if (failing_ != 0) co_return detail::settled(ended_);
        if (stopping_)
            co_return runtime::failure(detail::path_error(errc::closed));
        deadlines_.emplace(deadlines);
        period_.sampler = this;
        if (!arm_period()) stirred_ = true;
        try {
            running_.emplace(
              seastar::with_scheduling_group(
                given_.group, [this] { return run(); }));
        } catch (...) {
            deadlines_.reset();
            static_cast<void>(period_.cancel());
            co_return runtime::failure(
              detail::path_error(errc::resource_exhausted));
        }
        co_return runtime::result<void>{};
    }
    // Ends the sampling and joins it. The shards' shares then go stale.
    [[nodiscard]] seastar::future<> stop() {
        assert_current();
        stopping_ = true;
        static_cast<void>(period_.cancel());
        wake_.broadcast();
        if (running_) {
            auto joined = std::move(*running_);
            running_.reset();
            joining_ = true;
            co_await std::move(joined);
            joining_ = false;
        }
    }

private:
    // The next period on the shard's deadlines: a node in the sampler.
    struct period_entry final : runtime::wheel_entry {
        period_entry() noexcept
          : wheel_entry(&ended) {}
        period_entry(const period_entry&) = delete;
        period_entry& operator=(const period_entry&) = delete;
        period_entry(period_entry&&) = delete;
        period_entry& operator=(period_entry&&) = delete;
        ~period_entry() = default;

        static void ended(runtime::wheel_entry& entry) noexcept {
            auto& sampler = *static_cast<period_entry&>(entry).sampler;
            sampler.stirred_ = true;
            sampler.wake_.signal();
        }

        space_sampler* sampler{nullptr};
    };

    space_sampler(providers given, space_sampler_config config) noexcept
      : given_(std::move(given))
      , config_(config) {}

    // A pass that threw is counted; one that did not ends the run of them.
    void counted(const runtime::first_failure& thrown) noexcept {
        if (!thrown.failed()) {
            failing_ = 0;
            return;
        }
        ended_ = thrown;
        if (failing_ != config_.failed_passes) ++failing_;
        if (failing_ == config_.failed_passes && !reported_) {
            reported_ = true;
            given_.failed(ended_);
        }
    }

    // Arms the next period: false when it is due already.
    bool arm_period() noexcept {
        const auto next = deadlines_->now().checked_add(
          runtime::monotonic_duration{config_.period_nanoseconds});
        return !next
               || deadlines_->arm(
                    period_, *next, runtime::deadline_wheel::precision::exact)
                    != runtime::deadline_wheel::insertion::due;
    }
    // The sampling's one task: a pass each time a period ends, waiting only
    // on its condition variable.
    seastar::future<> run() {
        for (;;) {
            while (!stirred_ && !stopping_)
                co_await wake_.when();
            if (stopping_) break;
            stirred_ = false;
            if (!arm_period()) stirred_ = true;
            try {
                co_await sample();
            } catch (...) {
                // A pass that could not even begin: counted as one that
                // threw, and the next period samples again.
                sampling_ = false;
                runtime::first_failure thrown;
                thrown.observe(std::current_exception());
                counted(thrown);
            }
        }
    }

    providers given_;
    space_sampler_config config_;
    std::array<view, maximum_pools> last_{};
    std::array<view, maximum_pools> read_{};
    std::vector<seastar::future<runtime::result<owed_bytes>>> asked_;
    std::vector<seastar::future<>> handed_;
    std::uint64_t samples_{0}, sample_failures_{0};
    std::uint32_t failing_{0};
    std::optional<runtime::deadlines_handle> deadlines_;
    period_entry period_;
    seastar::condition_variable wake_;
    std::optional<seastar::future<>> running_;
    runtime::first_failure ended_;
    bool sampling_{false}, stopping_{false}, stirred_{false}, reported_{false};
    bool joining_{false};
};

} // namespace kwaque::storage
