#pragma once

#include "src/base/metric_schema.h"
#include "src/observability/event.h"
#include "src/runtime/file.h"
#include "src/runtime/shard_affinity.h"
#include "src/runtime/time.h"
#include "src/storage/device_placement.h"
#include "src/storage/metrics.h"
#include "src/storage/space_sampler.h"

#include <seastar/util/noncopyable_function.hh>

#include <array>
#include <cstddef>
#include <cstdint>
#include <optional>
#include <span>
#include <string_view>
#include <vector>

namespace kwaque::broker {

// What a shard's devices sink last told of a store device, and whether its
// device table finds it stalled now: one bit each.
enum class told_flag : std::uint8_t {
    low = 1U << 0U,
    full = 1U << 1U,
    // For full: a quota refused the write.
    quota = 1U << 2U,
    stale = 1U << 3U,
    stalled = 1U << 4U,
};
using told_flags = std::uint8_t;
[[nodiscard]] constexpr told_flags told_bit(told_flag flag) noexcept {
    return static_cast<told_flags>(flag);
}

// What one shard tells shard 0 of every store device, in the store's device
// order, with each answer it gives the space sampler.
struct told_devices final {
    std::array<told_flags, storage::maximum_local_devices> flags{};
};

// A store device's broker-wide state as its events name it: the worst any
// shard holds, in this order, or set aside, which is final.
enum class device_event_state : std::uint8_t {
    in_service,
    low,
    stale,
    full,
    set_aside,
};
// What caused a state: none for in service.
enum class device_event_reason : std::uint8_t {
    none,
    space,
    quota,
    inodes,
    unsampled,
    io_error,
    read_only,
    gone,
    permission,
};
[[nodiscard]] constexpr device_event_reason
device_event_reason_of(storage::device_failure cause) noexcept {
    switch (cause) {
    case storage::device_failure::read_only:
        return device_event_reason::read_only;
    case storage::device_failure::gone:
        return device_event_reason::gone;
    case storage::device_failure::permission:
        return device_event_reason::permission;
    case storage::device_failure::io_error:
    case storage::device_failure::none:
        break;
    }
    return device_event_reason::io_error;
}

// The event texts of each state and reason: their words are the events', and
// the log lines' (device_words()).
[[nodiscard]] constexpr observability::event_public_text
device_state_text(device_event_state state) noexcept {
    using observability::event_public_text;
    switch (state) {
    case device_event_state::in_service:
        return event_public_text::state_in_service;
    case device_event_state::low:
        return event_public_text::state_low;
    case device_event_state::stale:
        return event_public_text::state_stale;
    case device_event_state::full:
        return event_public_text::state_full;
    case device_event_state::set_aside:
        return event_public_text::state_set_aside;
    }
    return event_public_text::state_in_service;
}
[[nodiscard]] constexpr std::optional<observability::event_public_text>
device_reason_text(device_event_reason reason) noexcept {
    using observability::event_public_text;
    switch (reason) {
    case device_event_reason::none:
        return std::nullopt;
    case device_event_reason::space:
        return event_public_text::reason_space;
    case device_event_reason::quota:
        return event_public_text::reason_quota;
    case device_event_reason::inodes:
        return event_public_text::reason_inodes;
    case device_event_reason::unsampled:
        return event_public_text::reason_unsampled;
    case device_event_reason::io_error:
        return event_public_text::reason_io_error;
    case device_event_reason::read_only:
        return event_public_text::reason_read_only;
    case device_event_reason::gone:
        return event_public_text::reason_gone;
    case device_event_reason::permission:
        return event_public_text::reason_permission;
    }
    return std::nullopt;
}

// The words the events give a state and a reason, which the log lines use
// too; "none" for no reason.
[[nodiscard]] std::string_view device_words(device_event_state state) noexcept;
[[nodiscard]] std::string_view
device_words(device_event_reason reason) noexcept;

// The one line a store device set aside is told by, wherever it is met: its
// configured index, its path and the cause in the events' words, with the
// start's call that met it, or the shard whose operation did.
void log_set_aside(
  std::uint32_t device,
  std::string_view path,
  device_event_reason cause,
  std::optional<std::string_view> call,
  std::optional<std::uint32_t> shard) noexcept;

// One change of a store device's broker-wide state, by its store ordinal.
struct device_state_change final {
    std::size_t ordinal{0};
    device_event_state state{device_event_state::in_service};
    // For full: a shard holding it was refused by a quota.
    bool quota{false};
};

// What storage_device_state shows for a store device: the worst of what
// holds. A device set aside is failed; one stalled on any shard is stalled;
// then the worst state any shard holds now, with none of the delay an event
// waits; a device whose filesystem has no sample yet, or whose last one failed,
// is stale; one whose sample is in alert is in alert.
struct device_gauge_input final {
    bool aside{false};
    bool stalled{false};
    device_event_state held{device_event_state::in_service};
    bool sampled{false};
    bool alert{false};
};
[[nodiscard]] constexpr metric_device_state
device_gauge_state(const device_gauge_input& of) noexcept {
    if (of.aside || of.held == device_event_state::set_aside)
        return metric_device_state::failed;
    if (of.stalled) return metric_device_state::stalled;
    if (of.held == device_event_state::full) return metric_device_state::full;
    if (of.held == device_event_state::stale || !of.sampled)
        return metric_device_state::stale;
    if (of.held == device_event_state::low) return metric_device_state::low;
    return of.alert ? metric_device_state::alert : metric_device_state::healthy;
}

// Shard 0's view of every store device across the shards: what each shard
// last told of it, combined into the worst state any shard holds. A worse
// state is told at once; a better one once `delay` has passed with no shard
// holding a worse one than it, as readiness restores: what is told then is
// the worst state held within the delay, so a filesystem hovering at its
// floor is told twice, not once a pass. A device set aside is told once and
// never again. Allocated when made.
class broker_device_states final {
public:
    // The changes one judgement found, at most one a device.
    struct changes final {
        std::array<device_state_change, storage::maximum_local_devices> each{};
        std::size_t count{0};
        [[nodiscard]] std::span<const device_state_change>
        view() const noexcept {
            return {each.data(), count};
        }
    };

    // Throws invalid_argument past the store's devices, and what an
    // allocation throws.
    broker_device_states(
      unsigned shards, std::size_t devices, runtime::monotonic_duration delay);

    // Shard `shard`'s answer, kept until it is judged.
    void told(unsigned shard, const told_devices& from) noexcept;
    // Judges the answers kept, at `now`: each device whose told state
    // changed. Judged once every answer of a pass is in, so a state moving
    // from one shard to another inside a pass changes nothing; and on shard
    // 0's own change of a state no pass carries.
    [[nodiscard]] changes judge(runtime::monotonic_time now) noexcept;
    // A device set aside: true the first time only.
    [[nodiscard]] bool set_aside(std::size_t device) noexcept;

    // The worst state any shard held at the last judgement, with no delay:
    // the gauge's.
    [[nodiscard]] device_event_state current(std::size_t device) const noexcept;
    [[nodiscard]] bool aside(std::size_t device) const noexcept;
    // Whether any shard found the device stalled at the last judgement.
    [[nodiscard]] bool stalled(std::size_t device) const noexcept;

private:
    // The states a device can hold before it is set aside, by their order.
    static constexpr std::size_t held_states = 4;
    struct held final {
        // When each state was last held, at a judgement.
        std::array<std::optional<runtime::monotonic_time>, held_states> last{};
        device_event_state current{device_event_state::in_service};
        bool stalled{false};
    };

    [[nodiscard]] std::size_t
    slot(unsigned shard, std::size_t device) const noexcept;
    [[nodiscard]] bool any(std::size_t device, told_flags bits) const noexcept;
    [[nodiscard]] bool quota(std::size_t device) const noexcept;
    [[nodiscard]] device_event_state
    combined(std::size_t device) const noexcept;

    std::vector<told_flags> told_;
    unsigned shards_;
    std::size_t devices_;
    runtime::monotonic_duration delay_;
    std::array<device_event_state, storage::maximum_local_devices> state_{};
    std::array<held, storage::maximum_local_devices> held_{};
    std::array<bool, storage::maximum_local_devices> aside_{};
};

// Shard 0's events of a store device's broker-wide state: its configured
// index, its state and what caused it.
using device_event_sink = seastar::noncopyable_function<void(
  std::uint32_t device, device_event_state, device_event_reason) noexcept>;

// The broker's one view of the store's devices, on shard 0: the states every
// shard tells it (broker_device_states), the event and the log line of each
// change, and the device metrics, which read the space sampler's last pass.
// Made by whoever owns the storage stage and given to shard 0's stage and to
// the sampler, both of which it outlives.
class broker_device_view final : public runtime::shard_affine {
public:
    // One device of the store, in the store's order.
    struct device final {
        // Its index in the configured order: its events', lines' and
        // metrics' name for it.
        std::uint32_t configured{0};
        runtime::file_path root;
        // The filesystem its pool is.
        std::uint64_t filesystem{0};
    };
    // A configured device the store was opened without.
    struct unread final {
        std::uint32_t configured{0};
        storage::device_failure cause{storage::device_failure::none};
    };

    // `pools` are the sampler's pools' filesystems, in its order. Throws as
    // broker_device_states does.
    broker_device_view(
      unsigned shards,
      std::span<const device> devices,
      std::span<const unread> unread,
      std::span<const std::uint64_t> pools,
      device_event_sink events,
      runtime::monotonic_duration delay);

    // The devices the store was opened without, each one event, once.
    void tell_unread() noexcept;
    // Shard `shard`'s answer to a pass.
    void shard_told(unsigned shard, const told_devices& told) noexcept;
    // Once every answer of a pass is in: each change of a device's told state
    // is one event and one log line, with the sample that made it (the pass
    // before, whose shares the answers followed).
    void judge(runtime::monotonic_time now) noexcept;
    // A device set aside reaches the view: one event a device a process.
    void set_aside(std::size_t ordinal, storage::device_failure cause) noexcept;
    // The sampler whose pools the metrics and the lines read, until it stops.
    void sampled_by(const storage::space_sampler* sampler) noexcept;
    // A configured device's worst state across the broker
    // (metric_device_state): failed for one the store was opened without.
    [[nodiscard]] std::int64_t state(std::size_t configured) const noexcept;
    // A configured device's filesystem as its last read that succeeded found
    // it: a failed read says nothing of its bytes, and the state says it
    // failed.
    [[nodiscard]] storage::device_reading
    reading(std::size_t configured) const noexcept;
    // The samples the sampler could not take.
    [[nodiscard]] std::uint64_t sample_failures() const noexcept;

private:
    // The ordinal in the store of a configured device, when the store has it.
    [[nodiscard]] std::optional<std::size_t>
    ordinal_of(std::size_t configured) const noexcept;
    [[nodiscard]] std::optional<std::size_t>
    pool_of(std::size_t ordinal) const noexcept;
    [[nodiscard]] std::optional<storage::space_sampler::view>
    pool_view(std::size_t ordinal) const noexcept;
    void log_state(
      std::size_t ordinal,
      device_event_state state,
      device_event_reason reason,
      const std::optional<storage::space_sampler::view>& view) const noexcept;
    void event(
      std::uint32_t index,
      device_event_state state,
      device_event_reason reason) noexcept;

    broker_device_states states_;
    std::vector<device> devices_;
    std::vector<unread> unread_;
    std::vector<std::uint64_t> pools_;
    device_event_sink events_;
    const storage::space_sampler* sampler_{nullptr};
};

} // namespace kwaque::broker
