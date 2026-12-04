#pragma once

#include "src/base/error.h"
#include "src/base/units.h"
#include "src/runtime/deadline_wheel.h"
#include "src/runtime/deadlines.h"
#include "src/runtime/error.h"
#include "src/runtime/file_error.h"
#include "src/runtime/shard_affinity.h"
#include "src/runtime/time.h"
#include "src/storage/local_paths.h"
#include "src/storage/local_store_config.h"
#include "src/storage/local_types.h"

#include <seastar/util/noncopyable_function.hh>

#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <memory>
#include <new>
#include <optional>
#include <span>
#include <utility>

namespace kwaque::storage {

// How often the space sampler reads each filesystem by default
// (space_sampler_config::period_nanoseconds). An owner refused for want of
// space asks again no sooner: an earlier try finds what the last sample
// found.
inline constexpr std::uint64_t space_sample_period_nanoseconds{1'000'000'000};

// What a shard holds a device to be. The worst that holds is the state.
enum class device_state : std::uint8_t {
    healthy,
    // Its filesystem has no room left to promise: no new segment.
    low,
    // No sample of its filesystem that is recent enough: no share is
    // trusted, and no new segment.
    stale,
    // A write on it was refused for space: no new segment until a sample
    // shows room again.
    full,
    // Its oldest operation has been in flight for longer than a device
    // answers in: no new segment until that operation ends.
    stalled,
    // It failed. Nothing returns it in this process.
    failed,
};
// Why a device failed.
enum class device_failure : std::uint8_t {
    none,
    io_error,
    read_only,
    gone,
    permission
};

// What a storage failure does to its device, judged once here over the
// whole error, its file failure's detail and its code; every owner that
// asks whether a failure is its device's, or a refusal for want of space,
// asks this (fails_device(), refuses_space()).
// - Space or quota that ran out comes back: no new segment until a sample
//   shows room (full).
// - An I/O error, a file system turned read-only and a device that is gone
//   fail it, and nothing returns it in this process: a failure that may
//   have come after an operation began proves nothing of what the device
//   kept.
// - So does an I/O failure whose cause the file layer could not name: it
//   cannot be told apart from the device's own (the file systems' own
//   corruption answers are among them), and one that is not the device's
//   costs that device's availability, never what it made durable.
// - So does permission refused on the store's own files: their mode or an
//   attribute was changed under the store, and every later write there is
//   refused the same way. It is found before the operation starts and
//   casts no doubt on what the device kept: the device is set aside for
//   its availability.
// - Descriptors exhausted are the process's, a refusal before dispatch
//   never reached the device, and any other code, with no detail, is the
//   file system's named answer (not found, already there, ...) or the
//   store's own state: none is the device's.
struct device_verdict final {
    device_state state{device_state::healthy};
    device_failure cause{device_failure::none};
};
[[nodiscard]] inline device_verdict
device_verdict_of(const runtime::operation_error& why) noexcept {
    const auto detail = runtime::file_detail(why);
    if (!detail) return {};
    switch (*detail) {
    case runtime::file_failure_detail::no_space:
    case runtime::file_failure_detail::quota:
        return {device_state::full, device_failure::none};
    case runtime::file_failure_detail::read_only:
        return {device_state::failed, device_failure::read_only};
    case runtime::file_failure_detail::device_io:
        return {device_state::failed, device_failure::io_error};
    case runtime::file_failure_detail::device_gone:
        return {device_state::failed, device_failure::gone};
    case runtime::file_failure_detail::permission:
        return {device_state::failed, device_failure::permission};
    case runtime::file_failure_detail::unknown:
        if (why.code() == errc::io_failure)
            return {device_state::failed, device_failure::io_error};
        return {};
    case runtime::file_failure_detail::descriptor_limit:
    case runtime::file_failure_detail::admission_not_dispatched:
        return {};
    }
    return {};
}
// Whether `why` fails the device it arose on (device_verdict_of()).
[[nodiscard]] inline bool
fails_device(const runtime::operation_error& why) noexcept {
    return device_verdict_of(why).state == device_state::failed;
}
// Whether `why` is a refusal for want of space or quota on its device, which
// comes back once there is room (device_verdict_of()).
[[nodiscard]] inline bool
refuses_space(const runtime::operation_error& why) noexcept {
    return device_verdict_of(why).state == device_state::full;
}
// What an owner on a device that failed for `cause` fails with, when its
// own operations did not meet the failure: the cause as its file failure.
[[nodiscard]] inline runtime::operation_error
device_failure_error(device_failure cause) noexcept {
    const auto detail = cause == device_failure::read_only
                          ? runtime::file_failure_detail::read_only
                        : cause == device_failure::gone
                          ? runtime::file_failure_detail::device_gone
                        : cause == device_failure::permission
                          ? runtime::file_failure_detail::permission
                          : runtime::file_failure_detail::device_io;
    return runtime::make_file_error(runtime::file_failure_code(detail), detail);
}

struct device_placement_config final {
    // An operation in flight for longer than this makes its device stalled.
    std::uint64_t stalled_nanoseconds{5'000'000'000};
    // A share older than this is trusted no more.
    std::uint64_t stale_nanoseconds{3'000'000'000};
    [[nodiscard]] runtime::result<void> validate() const noexcept {
        if (stalled_nanoseconds == 0 || stale_nanoseconds == 0)
            return runtime::failure(detail::path_error(errc::invalid_argument));
        return {};
    }
};

// One filesystem's sample as a shard is handed it: whether it could be
// read, the bytes this shard may promise to new segments on it, and whether
// its free inodes were below its floor.
struct device_pool_share final {
    bool sampled{false};
    bool read_only{false};
    byte_count share;
    bool inodes_short{false};
};
// A device whose state changed, for whoever acts on it: its segments' owner
// is told, and the segments of a failed device are failed. Each flag is told
// when it is raised and again when it is `cleared`: low, full and stalled,
// and stale for a pool whose sample grew too old or could not be read, told
// cleared when a sample makes it fresh. Failed is never cleared.
struct device_report final {
    device_store_id device;
    device_state state{device_state::healthy};
    device_failure cause{device_failure::none};
    // How long its oldest operation has been in flight, when it is stalled.
    std::uint64_t age_nanoseconds{0};
    bool cleared{false};
};
// Told on the shard, after the table is consistent. It must not throw.
using device_sink
  = seastar::noncopyable_function<void(const device_report&) noexcept>;

// One shard's view of the store's data devices: what each one's state is,
// how many of the shard's writable segments are on it, and how much of its
// filesystem the shard may still promise. It chooses the device of a new
// segment and keeps the shard inside its share.
//
// Devices on one filesystem are one pool: one share, taken from by each.
// The shares come from the one sampler of the process; nothing here
// crosses shards. Every time is the caller's monotonic clock. Given the
// shard's deadlines, which outlive it, each pool's sample is an entry there
// until it grows too old, so that its going stale is told when it happens.
class device_table final : public runtime::shard_affine {
public:
    static constexpr std::size_t maximum_devices = maximum_local_devices;

    [[nodiscard]] static runtime::result<std::unique_ptr<device_table>> make(
      std::span<const local_device_spec> devices,
      device_placement_config config,
      device_sink sink = {},
      std::optional<runtime::deadlines_handle> deadlines = std::nullopt) {
        if (auto valid = config.validate(); !valid)
            return runtime::failure(valid.error());
        if (auto valid = validate_local_device_set(devices); !valid)
            return runtime::failure(valid.error());
        std::unique_ptr<device_table> made;
        try {
            made.reset(new device_table(config, std::move(sink), deadlines));
        } catch (const std::bad_alloc&) {
            return runtime::failure(
              detail::path_error(errc::resource_exhausted));
        }
        for (const auto& spec : devices) {
            if (!spec.stores_data()) continue;
            auto& placed = made->devices_[made->count_++];
            placed.id = spec.owner.device();
            placed.filesystem = spec.directory.device;
        }
        if (made->count_ == 0)
            return runtime::failure(detail::path_error(errc::invalid_argument));
        // In the order of their identities, which decides a tie.
        std::sort(
          made->devices_.begin(),
          made->devices_.begin() + static_cast<std::ptrdiff_t>(made->count_),
          [](const entry& a, const entry& b) {
              return a.id.canonical_less(b.id);
          });
        for (std::size_t i = 0; i != made->count_; ++i) {
            auto& placed = made->devices_[i];
            placed.pool = made->pools_;
            for (std::size_t j = 0; j != i; ++j)
                if (made->devices_[j].filesystem == placed.filesystem)
                    placed.pool = made->devices_[j].pool;
            if (placed.pool == made->pools_) ++made->pools_;
        }
        return made;
    }
    device_table(const device_table&) = delete;
    device_table& operator=(const device_table&) = delete;
    ~device_table() {
        for (auto& held : shares_)
            static_cast<void>(held.fresh.cancel());
    }

    [[nodiscard]] std::size_t size() const noexcept { return count_; }
    [[nodiscard]] std::size_t pools() const noexcept { return pools_; }
    // The pool a device's share is taken from: one for each filesystem, in
    // the order of the lowest identity on it.
    [[nodiscard]] std::optional<std::size_t>
    pool(device_store_id device) const noexcept {
        const auto* found = find(device);
        return found ? std::optional{found->pool} : std::nullopt;
    }
    [[nodiscard]] std::optional<device_store_id>
    device(std::size_t index) const noexcept {
        return index < count_ ? std::optional{devices_[index].id}
                              : std::nullopt;
    }
    [[nodiscard]] std::optional<device_state>
    state(device_store_id device, runtime::monotonic_time now) const noexcept {
        const auto* found = find(device);
        return found ? std::optional{state_of(*found, now)} : std::nullopt;
    }
    [[nodiscard]] device_failure cause(device_store_id device) const noexcept {
        const auto* found = find(device);
        return found ? found->cause : device_failure::none;
    }
    // The shard's writable segments on a device, and what it may still
    // promise on the device's filesystem.
    [[nodiscard]] std::uint32_t
    writable(device_store_id device) const noexcept {
        const auto* found = find(device);
        return found ? found->writable : 0;
    }
    [[nodiscard]] byte_count share(device_store_id device) const noexcept {
        const auto* found = find(device);
        return found ? shares_[found->pool].share : byte_count{};
    }

    // The device of a new segment whose whole obligation is `bound`: among
    // the devices that are healthy and whose share covers it, the one with
    // the fewest of this shard's writable segments, then the larger share,
    // then the lower identity. The same table chooses the same device.
    // `named` is taken when it is eligible and refused when it is not.
    // With no eligible device the refusal says why the best one was not:
    // resource_exhausted for space, unavailable otherwise.
    [[nodiscard]] runtime::result<device_store_id> choose(
      byte_count bound,
      runtime::monotonic_time now,
      std::optional<device_store_id> named = std::nullopt) noexcept {
        assert_current();
        if (named && !find(*named))
            return runtime::failure(detail::path_error(errc::wrong_context));
        entry* chosen = nullptr;
        bool space = false;
        for (std::size_t i = 0; i != count_; ++i) {
            auto& candidate = devices_[i];
            if (named && candidate.id != *named) continue;
            const auto held = state_of(candidate, now);
            if (held == device_state::full) space = true;
            if (held != device_state::healthy && held != device_state::low)
                continue;
            auto& offered = shares_[candidate.pool];
            if (held == device_state::low || offered.share < bound) {
                // What brings a pool back is room for the smallest bound
                // it refused since it last had room: one refused creation
                // then fits.
                offered.wanted = offered.wanted.value() == 0
                                   ? bound
                                   : std::min(offered.wanted, bound);
                space = true;
                continue;
            }
            // In identity order, so the first of equals stays chosen.
            if (
              !chosen || candidate.writable < chosen->writable
              || (candidate.writable == chosen->writable
                  && offered.share > shares_[chosen->pool].share))
                chosen = &candidate;
        }
        if (chosen) return chosen->id;
        return runtime::failure(
          detail::path_error(
            space ? errc::resource_exhausted : errc::unavailable));
    }
    // A segment was placed: it counts on its device, and its bound is taken
    // from the device's share at once.
    void placed(device_store_id device, byte_count bound) noexcept {
        assert_current();
        auto* found = find(device);
        if (!found) return;
        ++found->writable;
        take(shares_[found->pool], bound);
    }
    // A prepared segment's files took `bytes` of the device's share before
    // the segment counts among its writable ones, which its activation
    // places with the rest of its bound; and what a preparation that made
    // nothing gives back.
    void taken(device_store_id device, byte_count bytes) noexcept {
        assert_current();
        auto* found = find(device);
        if (!found) return;
        take(shares_[found->pool], bytes);
    }
    void given(device_store_id device, byte_count bytes) noexcept {
        assert_current();
        auto* found = find(device);
        if (!found) return;
        give(shares_[found->pool], bytes);
    }
    // A segment is written no more: sealed, failed or closed. `unused` is
    // what a creation that made nothing gives back.
    void unplaced(device_store_id device, byte_count unused = {}) noexcept {
        assert_current();
        auto* found = find(device);
        if (!found || found->writable == 0) return;
        --found->writable;
        give(shares_[found->pool], unused);
    }

    // The sampler asks what the shard owes, before it reads a filesystem.
    // From the answer until the shares arrive the shard goes on promising
    // from its last good shares, and what it places meanwhile is in no owed
    // count the sample takes off: sampled() takes it from the new shares,
    // so nothing is refused for room a sample shows. What the window placed
    // beyond its new share is promised twice once, an estimate of placements
    // and not of bytes written, which the next pass counts as owed.
    void await_shares() noexcept {
        assert_current();
        ++asks_;
        window_ = true;
        for (std::size_t pool = 0; pool != pools_; ++pool) {
            shares_[pool].placed = {};
            shares_[pool].returned = {};
        }
    }
    // The shares of one sample, a pool each. A pool that could not be
    // sampled has no share and is stale; one that is read-only failed. A
    // pool with no room, or whose free inodes are below their floor, is low,
    // and returns once its share covers the smallest bound it refused since
    // it last had room. A device a write found full returns on a sample
    // asked after that refusal that shows room and inodes above the floor.
    void sampled(
      std::span<const device_pool_share> shares,
      runtime::monotonic_time now) noexcept {
        assert_current();
        for (std::size_t pool = 0; pool != pools_; ++pool) {
            auto& held = shares_[pool];
            const auto given = pool < shares.size() ? shares[pool]
                                                    : device_pool_share{};
            // What was placed since the answer comes off the new share, and
            // what was given back since goes on it.
            const auto offered = given.sampled
                                   ? given.share.checked_add(held.returned)
                                   : std::optional<byte_count>{};
            const auto unplaced = offered.value_or(
              byte_count{
                given.sampled ? std::numeric_limits<std::uint64_t>::max() : 0});
            held.share = byte_count{
              unplaced.value() > held.placed.value()
                ? unplaced.value() - held.placed.value()
                : 0};
            held.placed = {};
            held.returned = {};
            // The last good sample is not used in place of a failed one.
            held.sampled = given.sampled ? std::optional{now} : std::nullopt;
            const bool room = given.sampled && held.share.value() != 0
                              && held.share >= held.wanted
                              && !given.inodes_short;
            if (room) held.wanted = {};
            const bool returns = given.sampled && held.share.value() != 0
                                 && !given.inodes_short;
            for (std::size_t i = 0; i != count_; ++i) {
                auto& entry = devices_[i];
                if (entry.pool != pool) continue;
                if (given.sampled && given.read_only)
                    change(
                      entry, device_state::failed, device_failure::read_only);
                else if (given.sampled)
                    set(entry.low, !room, entry, device_state::low);
                if (returns && entry.full && entry.full_at < asks_)
                    set(entry.full, false, entry, device_state::full);
            }
            freshen(pool, given.sampled, now);
        }
        window_ = false;
        flush();
    }
    // A storage failure on a device: see device_verdict_of().
    void failed(
      device_store_id device, const runtime::operation_error& why) noexcept {
        assert_current();
        auto* found = find(device);
        if (!found) return;
        const auto verdict = device_verdict_of(why);
        if (verdict.state == device_state::failed)
            change(*found, device_state::failed, verdict.cause);
        else if (verdict.state == device_state::full) {
            // A sample asked before this refusal may have been read before
            // it too: only one asked later can return the device.
            found->full_at = asks_;
            set(found->full, true, *found, device_state::full);
        }
        flush();
    }
    // When a device's oldest operation in flight started, as its file
    // system says; none when nothing is in flight. Older than the first
    // threshold the device is stalled, and it returns when that operation
    // has ended.
    void aged(
      device_store_id device,
      std::optional<runtime::monotonic_time> oldest,
      runtime::monotonic_time now) noexcept {
        assert_current();
        auto* found = find(device);
        if (!found) return;
        const auto age = oldest ? now.checked_elapsed_since(*oldest)
                                : std::nullopt;
        const bool stalled = age
                             && age->nanoseconds()
                                  > config_.stalled_nanoseconds;
        found->age = stalled ? age->nanoseconds() : 0;
        set(found->stalled, stalled, *found, device_state::stalled);
        flush();
    }

private:
    struct entry final {
        device_store_id id;
        std::uint64_t filesystem{0};
        std::size_t pool{0};
        std::uint32_t writable{0};
        device_failure cause{device_failure::none};
        std::uint64_t age{0};
        // The ask the sample that may return a full device must come after.
        std::uint64_t full_at{0};
        bool low{false}, full{false}, stalled{false}, failed{false};
    };
    // A pool's sample on the shard's deadlines, until it grows too old.
    struct freshness final : runtime::wheel_entry {
        freshness() noexcept
          : wheel_entry(&went_stale) {}
        freshness(const freshness&) = delete;
        freshness& operator=(const freshness&) = delete;
        freshness(freshness&&) = delete;
        freshness& operator=(freshness&&) = delete;
        ~freshness() = default;

        device_table* table{nullptr};
        std::size_t pool{0};
    };
    struct pool_state final {
        byte_count share;
        // The smallest bound a request was refused for since the pool last
        // had room: what must fit before the pool is no longer low.
        byte_count wanted;
        std::optional<runtime::monotonic_time> sampled;
        // Bounds placed, and bytes given back, since the shard last answered
        // what it owes.
        byte_count placed, returned;
        freshness fresh;
        // Its devices were told stale and not yet fresh again.
        bool stale{false};
    };

    device_table(
      device_placement_config config,
      device_sink sink,
      std::optional<runtime::deadlines_handle> deadlines) noexcept
      : config_(config)
      , sink_(std::move(sink))
      , deadlines_(deadlines) {}

    // A placement or a give-back changes the share at once and, between
    // the question and the shares, is kept for the new shares too.
    void take(pool_state& pool, byte_count bytes) noexcept {
        pool.share = byte_count{
          pool.share.value() > bytes.value()
            ? pool.share.value() - bytes.value()
            : 0};
        if (!window_) return;
        if (const auto more = pool.placed.checked_add(bytes))
            pool.placed = *more;
    }
    void give(pool_state& pool, byte_count bytes) noexcept {
        if (const auto back = pool.share.checked_add(bytes)) pool.share = *back;
        if (!window_) return;
        if (const auto more = pool.returned.checked_add(bytes))
            pool.returned = *more;
    }
    // A pool's new sample, or none: a fresh one is trusted until it grows
    // too old, told when it does; a pool told stale is told fresh again.
    void freshen(
      std::size_t pool, bool sampled, runtime::monotonic_time now) noexcept {
        auto& held = shares_[pool];
        static_cast<void>(held.fresh.cancel());
        if (!sampled) {
            stale(pool, true);
            return;
        }
        stale(pool, false);
        if (!deadlines_) return;
        held.fresh.table = this;
        held.fresh.pool = pool;
        const auto until = now.checked_add(
          runtime::monotonic_duration{config_.stale_nanoseconds + 1});
        if (
          !until
          || deadlines_->arm(
               held.fresh, *until, runtime::deadline_wheel::precision::exact)
               == runtime::deadline_wheel::insertion::due)
            stale(pool, true);
    }
    static void went_stale(runtime::wheel_entry& entry) noexcept {
        auto& ended = static_cast<freshness&>(entry);
        ended.table->stale(ended.pool, true);
        ended.table->flush();
    }
    // A pool's devices told stale, or fresh again, once a transition.
    void stale(std::size_t pool, bool raised) noexcept {
        auto& held = shares_[pool];
        if (held.stale == raised) return;
        held.stale = raised;
        for (std::size_t i = 0; i != count_; ++i)
            if (devices_[i].pool == pool)
                tell(devices_[i], device_state::stale, !raised);
    }

    [[nodiscard]] entry* find(device_store_id device) noexcept {
        for (std::size_t i = 0; i != count_; ++i)
            if (devices_[i].id == device) return &devices_[i];
        return nullptr;
    }
    [[nodiscard]] const entry* find(device_store_id device) const noexcept {
        for (std::size_t i = 0; i != count_; ++i)
            if (devices_[i].id == device) return &devices_[i];
        return nullptr;
    }
    [[nodiscard]] device_state
    state_of(const entry& of, runtime::monotonic_time now) const noexcept {
        if (of.failed) return device_state::failed;
        if (of.stalled) return device_state::stalled;
        if (of.full) return device_state::full;
        const auto& held = shares_[of.pool];
        const auto age = held.sampled ? now.checked_elapsed_since(*held.sampled)
                                      : std::nullopt;
        if (!age || age->nanoseconds() > config_.stale_nanoseconds)
            return device_state::stale;
        return of.low ? device_state::low : device_state::healthy;
    }
    // One flag of a device changed: whoever acts on it is told, with what
    // the flag means, when it is raised and when it is cleared.
    void
    set(bool& flag, bool raised, entry& of, device_state meaning) noexcept {
        if (flag == raised) return;
        flag = raised;
        tell(of, meaning, !raised);
    }
    void change(entry& of, device_state to, device_failure cause) noexcept {
        if (of.failed) return;
        of.failed = to == device_state::failed;
        of.cause = cause;
        tell(of, to);
    }
    // Kept until the table is consistent: see flush().
    void
    tell(const entry& of, device_state state, bool cleared = false) noexcept {
        if (sink_ && telling_ != told_.size())
            told_[telling_++] = device_report{
              of.id, state, of.cause, of.age, cleared};
    }
    // Tells what changed, once the change is whole: its receiver may read
    // the table and take segments off a device.
    void flush() noexcept {
        if (flushing_) return;
        flushing_ = true;
        for (std::size_t i = 0; i != telling_; ++i)
            sink_(told_[i]);
        telling_ = 0;
        flushing_ = false;
    }

    device_placement_config config_;
    device_sink sink_;
    std::optional<runtime::deadlines_handle> deadlines_;
    std::array<entry, maximum_devices> devices_{};
    std::array<pool_state, maximum_devices> shares_{};
    std::size_t count_{0};
    std::size_t pools_{0};
    // How often the sampler has asked what the shard owes, and whether its
    // shares are still to come.
    std::uint64_t asks_{0};
    bool window_{false};
    // A device changes at most four flags in one call: low, full, stale and
    // failed in a sample.
    std::array<device_report, 4 * maximum_devices> told_{};
    std::size_t telling_{0};
    bool flushing_{false};
};

} // namespace kwaque::storage
