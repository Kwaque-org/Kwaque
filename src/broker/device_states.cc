#include "src/broker/device_states.h"

#include "src/base/logging.h"

#include <seastar/util/log.hh>

#include <algorithm>
#include <stdexcept>
#include <utility>

namespace kwaque::broker {

std::string_view device_words(device_event_state state) noexcept {
    const auto* text = observability::descriptor_for(device_state_text(state));
    return text != nullptr ? text->value : std::string_view{"unknown"};
}

std::string_view device_words(device_event_reason reason) noexcept {
    const auto id = device_reason_text(reason);
    if (!id) return "none";
    const auto* text = observability::descriptor_for(*id);
    return text != nullptr ? text->value : std::string_view{"unknown"};
}

void log_set_aside(
  std::uint32_t device,
  std::string_view path,
  device_event_reason cause,
  std::optional<std::string_view> call,
  std::optional<std::uint32_t> shard) noexcept {
    if (call)
        log::broker().error(
          "storage device set aside device={} path={} cause={} call={}",
          device,
          path,
          device_words(cause),
          *call);
    else
        log::broker().error(
          "storage device set aside device={} path={} cause={} shard={}",
          device,
          path,
          device_words(cause),
          shard.value_or(0));
}

broker_device_states::broker_device_states(
  unsigned shards, std::size_t devices, runtime::monotonic_duration delay)
  : told_(static_cast<std::size_t>(shards) * devices, 0)
  , shards_(shards)
  , devices_(devices)
  , delay_(delay) {
    if (devices > storage::maximum_local_devices)
        throw std::invalid_argument("too many store devices");
}

void broker_device_states::told(
  unsigned shard, const told_devices& from) noexcept {
    if (shard >= shards_) return;
    for (std::size_t device = 0; device != devices_; ++device)
        told_[slot(shard, device)] = from.flags[device];
}

broker_device_states::changes
broker_device_states::judge(runtime::monotonic_time now) noexcept {
    changes found;
    for (std::size_t device = 0; device != devices_; ++device) {
        if (aside_[device]) continue;
        auto& kept = held_[device];
        const auto held = combined(device);
        kept.current = held;
        kept.stalled = any(device, told_bit(told_flag::stalled));
        kept.last[static_cast<std::size_t>(held)] = now;
        const auto told = state_[device];
        auto next = held;
        if (held < told) {
            // The worst state held within the delay: each worse one is told
            // only once it has not held for that long.
            for (std::size_t worse = static_cast<std::size_t>(held) + 1;
                 worse != held_states;
                 ++worse) {
                const auto& last = kept.last[worse];
                if (!last) continue;
                const auto since = now.checked_elapsed_since(*last);
                if (!since || since->nanoseconds() < delay_.nanoseconds())
                    next = static_cast<device_event_state>(worse);
            }
            next = std::min(next, told);
        }
        if (next == told) continue;
        state_[device] = next;
        found.each[found.count++] = device_state_change{
          .ordinal = device, .state = next, .quota = quota(device)};
    }
    return found;
}

bool broker_device_states::set_aside(std::size_t device) noexcept {
    if (device >= devices_ || aside_[device]) return false;
    aside_[device] = true;
    state_[device] = device_event_state::set_aside;
    return true;
}

device_event_state
broker_device_states::current(std::size_t device) const noexcept {
    if (device >= devices_) return device_event_state::in_service;
    return aside_[device] ? device_event_state::set_aside
                          : held_[device].current;
}

bool broker_device_states::aside(std::size_t device) const noexcept {
    return device < devices_ && aside_[device];
}

bool broker_device_states::stalled(std::size_t device) const noexcept {
    return device < devices_ && held_[device].stalled;
}

std::size_t
broker_device_states::slot(unsigned shard, std::size_t device) const noexcept {
    return static_cast<std::size_t>(shard) * devices_ + device;
}

bool broker_device_states::any(
  std::size_t device, told_flags bits) const noexcept {
    if (device >= devices_) return false;
    for (unsigned shard = 0; shard != shards_; ++shard)
        if ((told_[slot(shard, device)] & bits) != 0) return true;
    return false;
}

bool broker_device_states::quota(std::size_t device) const noexcept {
    for (unsigned shard = 0; shard != shards_; ++shard) {
        const auto flags = told_[slot(shard, device)];
        if (
          (flags & told_bit(told_flag::full)) != 0
          && (flags & told_bit(told_flag::quota)) != 0)
            return true;
    }
    return false;
}

device_event_state
broker_device_states::combined(std::size_t device) const noexcept {
    if (any(device, told_bit(told_flag::full))) return device_event_state::full;
    if (any(device, told_bit(told_flag::stale)))
        return device_event_state::stale;
    if (any(device, told_bit(told_flag::low))) return device_event_state::low;
    return device_event_state::in_service;
}

broker_device_view::broker_device_view(
  unsigned shards,
  std::span<const device> devices,
  std::span<const unread> unread,
  std::span<const std::uint64_t> pools,
  device_event_sink events,
  runtime::monotonic_duration delay)
  : states_(shards, devices.size(), delay)
  , devices_(devices.begin(), devices.end())
  , unread_(unread.begin(), unread.end())
  , pools_(pools.begin(), pools.end())
  , events_(std::move(events)) {}

void broker_device_view::tell_unread() noexcept {
    assert_current();
    for (const auto& device : unread_)
        event(
          device.configured,
          device_event_state::set_aside,
          device_event_reason_of(device.cause));
}

void broker_device_view::shard_told(
  unsigned shard, const told_devices& told) noexcept {
    assert_current();
    states_.told(shard, told);
}

void broker_device_view::judge(runtime::monotonic_time now) noexcept {
    assert_current();
    const auto found = states_.judge(now);
    for (const auto& changed : found.view()) {
        const auto view = pool_view(changed.ordinal);
        device_event_reason reason = device_event_reason::none;
        switch (changed.state) {
        case device_event_state::low:
            reason = view && view->inodes_short ? device_event_reason::inodes
                                                : device_event_reason::space;
            break;
        case device_event_state::full:
            reason = changed.quota ? device_event_reason::quota
                                   : device_event_reason::space;
            break;
        case device_event_state::stale:
            reason = device_event_reason::unsampled;
            break;
        default:
            break;
        }
        event(devices_[changed.ordinal].configured, changed.state, reason);
        log_state(changed.ordinal, changed.state, reason, view);
    }
}

void broker_device_view::set_aside(
  std::size_t ordinal, storage::device_failure cause) noexcept {
    assert_current();
    if (states_.set_aside(ordinal))
        event(
          devices_[ordinal].configured,
          device_event_state::set_aside,
          device_event_reason_of(cause));
}

void broker_device_view::sampled_by(
  const storage::space_sampler* sampler) noexcept {
    assert_current();
    sampler_ = sampler;
}

std::int64_t broker_device_view::state(std::size_t configured) const noexcept {
    assert_current();
    using state = metric_device_state;
    const auto code = [](state of) { return static_cast<std::int64_t>(of); };
    const auto ordinal = ordinal_of(configured);
    if (!ordinal) return code(state::failed);
    const auto view = pool_view(*ordinal);
    return code(device_gauge_state(
      device_gauge_input{
        .aside = states_.aside(*ordinal),
        .stalled = states_.stalled(*ordinal),
        .held = states_.current(*ordinal),
        .sampled = view && view->sampled,
        .alert = view && view->alert}));
}

storage::device_reading
broker_device_view::reading(std::size_t configured) const noexcept {
    assert_current();
    const auto ordinal = ordinal_of(configured);
    if (!ordinal || !sampler_) return {};
    const auto pool = pool_of(*ordinal);
    if (!pool) return {};
    const auto read = sampler_->last_read(*pool);
    return {
      .available = read.available.value(), .capacity = read.capacity.value()};
}

std::uint64_t broker_device_view::sample_failures() const noexcept {
    assert_current();
    return sampler_ ? sampler_->sample_failures() : 0;
}

std::optional<std::size_t>
broker_device_view::ordinal_of(std::size_t configured) const noexcept {
    for (std::size_t ordinal = 0; ordinal != devices_.size(); ++ordinal)
        if (devices_[ordinal].configured == configured) return ordinal;
    return std::nullopt;
}

std::optional<std::size_t>
broker_device_view::pool_of(std::size_t ordinal) const noexcept {
    for (std::size_t pool = 0; pool != pools_.size(); ++pool)
        if (pools_[pool] == devices_[ordinal].filesystem) return pool;
    return std::nullopt;
}

std::optional<storage::space_sampler::view>
broker_device_view::pool_view(std::size_t ordinal) const noexcept {
    const auto pool = pool_of(ordinal);
    if (!sampler_ || !pool) return std::nullopt;
    return sampler_->last(*pool);
}

void broker_device_view::log_state(
  std::size_t ordinal,
  device_event_state state,
  device_event_reason reason,
  const std::optional<storage::space_sampler::view>& view) const noexcept {
    const auto* config = sampler_ != nullptr ? &sampler_->config() : nullptr;
    const auto keep = view && config
                        ? storage::alert_keep(view->capacity, *config).value()
                        : 0;
    // The inodes a filesystem short of them keeps free.
    const auto inode_floor = view && config ? view->inodes / 100
                                                * config->inode_floor_percent
                                            : 0;
    log::broker().log(
      state == device_event_state::in_service ? seastar::log_level::info
                                              : seastar::log_level::warn,
      "storage device state device={} path={} state={} reason={} "
      "sampled={} capacity={} available={} owed={} floor={} "
      "alert_keep={} alert={} inodes={} free_inodes={} inode_floor={}",
      devices_[ordinal].configured,
      devices_[ordinal].root.value(),
      device_words(state),
      device_words(reason),
      view && view->sampled,
      view ? view->capacity.value() : 0,
      view ? view->available.value() : 0,
      view ? view->owed.value() : 0,
      view ? view->divided.floor.value() : 0,
      keep,
      view && view->alert,
      view ? view->inodes : 0,
      view ? view->free_inodes : 0,
      inode_floor);
}

void broker_device_view::event(
  std::uint32_t index,
  device_event_state state,
  device_event_reason reason) noexcept {
    if (events_) events_(index, state, reason);
}

} // namespace kwaque::broker
