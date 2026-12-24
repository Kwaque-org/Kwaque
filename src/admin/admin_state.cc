#include "src/admin/admin_state.h"

#include "src/base/build_info.h"
#include "src/base/invariant.h"
#include "src/base/metric_schema.h"

#include <seastar/core/smp.hh>

#include <bit>
#include <chrono>
#include <exception>
#include <limits>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

namespace kwaque::admin {

namespace {

const std::chrono::system_clock::time_point process_started
  = std::chrono::system_clock::now();

// Both message paths check the gate before entering it, so the only failure
// left is an allocation, which the header promises ends the process.
[[noreturn]] void message_failed(const std::exception_ptr&) noexcept {
    KWAQUE_INVARIANT(
      invariant_id{"KQ-ADMIN-READINESS-MESSAGE"},
      false,
      "a readiness message could not be sent");
    std::terminate();
}

const metric_descriptor& metric(metric_id id) {
    const auto* descriptor = descriptor_for(id);
    if (descriptor == nullptr) {
        throw std::logic_error("admin metric descriptor is missing");
    }
    return *descriptor;
}

} // namespace

readiness_owner::readiness_owner(
  unsigned shard_count, runtime::monotonic_duration delay)
  : held_(shard_count, 0)
  , devices_(shard_count)
  , sequences_(shard_count, 0)
  , delay_(delay) {}

std::optional<readiness_owner::broadcast> readiness_owner::apply(
  unsigned shard,
  readiness_reasons reasons,
  std::uint64_t sequence,
  const device_sets& devices,
  runtime::monotonic_time now) noexcept {
    if (shard >= held_.size() || sequence <= sequences_[shard]) {
        return std::nullopt;
    }
    sequences_[shard] = sequence;
    const auto before = held_[shard];
    held_[shard] = reasons;
    for (std::size_t bit = 0; bit < reason_bits; ++bit) {
        const auto mask = static_cast<readiness_reasons>(1U << bit);
        devices_[shard][bit] = (reasons & mask) != 0 ? devices[bit] : 0;
        if ((before & mask) != 0 && (reasons & mask) == 0) {
            // The last shard to release it starts its delay.
            if (--holders_[bit] == 0 && delay_.nanoseconds() != 0) {
                released_[bit] = now;
            }
        } else if ((before & mask) == 0 && (reasons & mask) != 0) {
            ++holders_[bit];
            released_[bit].reset();
        }
    }
    return publish(now);
}

std::optional<readiness_owner::broadcast>
readiness_owner::restore(runtime::monotonic_time now) noexcept {
    return publish(now);
}

std::optional<runtime::monotonic_time>
readiness_owner::next_restore() const noexcept {
    std::optional<runtime::monotonic_time> next;
    for (const auto& released : released_) {
        if (!released) {
            continue;
        }
        const auto due = released->checked_add(delay_).value_or(
          runtime::monotonic_time{std::numeric_limits<std::uint64_t>::max()});
        if (!next || due < *next) {
            next = due;
        }
    }
    return next;
}

std::optional<readiness_owner::broadcast>
readiness_owner::publish(runtime::monotonic_time now) noexcept {
    broadcast next{.reasons = 0, .version = published_.version};
    for (std::size_t bit = 0; bit < reason_bits; ++bit) {
        const auto mask = static_cast<readiness_reasons>(1U << bit);
        if (holders_[bit] != 0) {
            next.reasons |= mask;
            for (const auto& held : devices_) {
                next.devices[bit] |= held[bit];
            }
            continue;
        }
        if (!released_[bit]) {
            continue;
        }
        // A delay ends at its time, never sooner; one past the clock's range
        // never ends, as next_restore() answers.
        const auto due = released_[bit]->checked_add(delay_);
        if (!due || now < *due) {
            next.reasons |= mask;
            next.restoring |= mask;
            next.devices[bit] = published_.devices[bit];
        } else {
            released_[bit].reset();
        }
    }
    next.version = published_.version;
    if (next == published_) {
        return std::nullopt;
    }
    ++next.version;
    published_ = next;
    return published_;
}

admin_state::admin_state(readiness_restores restores) {
    // The owner keeps every shard's statement from construction, so a reason
    // held while the broker starts keeps it unready after the start.
    if (owner().value() == 0) {
        owner_.emplace(seastar::this_smp_shard_count(), restores.delay);
        deadlines_ = restores.deadlines;
    }
}

double process_start_time_seconds() noexcept {
    return std::chrono::duration<double>(process_started.time_since_epoch())
      .count();
}

void admin_state::register_metrics() {
    assert_current();
    if (metrics_) {
        throw std::logic_error("admin metrics are already registered");
    }
    namespace metrics = seastar::metrics;
    try {
        metrics_.emplace();
        if (owner().value() != 0) {
            return;
        }
        // Process-wide values have one owner. Aggregating the shard label
        // exposes them without a misleading shard identity.
        const std::vector<metrics::label> aggregate{metrics::shard_label};
        std::vector<metrics::metric_definition> definitions;
        definitions.reserve(5);
        const auto gauge = [&definitions, &aggregate](metric_id id, auto read) {
            const auto& descriptor = metric(id);
            definitions.emplace_back(
              metrics::make_gauge(
                seastar::sstring{descriptor.name},
                std::move(read),
                metrics::description(seastar::sstring{descriptor.help}))
                .aggregate(aggregate));
        };
        gauge(metric_id::broker_process_readiness, [this] {
            return ready() ? 1U : 0U;
        });
        gauge(
          metric_id::broker_draining, [this] { return draining() ? 1U : 0U; });
        gauge(metric_id::broker_shards, [this] { return shard_count(); });
        gauge(metric_id::broker_startup_duration_seconds, [this] {
            return startup_duration_seconds();
        });
        gauge(metric_id::broker_start_time_seconds, [] {
            return process_start_time_seconds();
        });
        metrics_->add_group(
          seastar::sstring{metric(metric_id::broker_process_readiness).group},
          definitions);

        const metrics::label version{"version"};
        const metrics::label revision{"revision"};
        const metrics::label build_mode{"build_mode"};
        const metrics::label dirty{"dirty"};
        constexpr std::string_view is_dirty = "true";
        constexpr std::string_view is_clean = "false";
        static_assert(
          is_dirty.size() <= build_info::maximum_git_dirty_bytes
          && is_clean.size() <= build_info::maximum_git_dirty_bytes);
        metrics_->add_group(
          "build",
          {metrics::make_gauge(
             "info",
             [] { return 1U; },
             metrics::description(
               "Build identity of the running broker; always 1"),
             {version(std::string{build_info::version()}),
              revision(std::string{build_info::git_revision()}),
              build_mode(std::string{build_info::build_mode()}),
              dirty(build_info::git_dirty() ? is_dirty : is_clean)})
             .aggregate(aggregate)});
    } catch (...) {
        metrics_.reset();
        throw;
    }
}

void admin_state::listener_started(unsigned shard_count) {
    assert_current();
    shard_count_ = shard_count;
    lifecycle_ = lifecycle::live;
}

void admin_state::mark_started(double startup_duration_seconds) {
    assert_current();
    startup_duration_seconds_ = startup_duration_seconds;
    if (lifecycle_ == lifecycle::live) {
        lifecycle_ = lifecycle::started;
    }
    notify_if_changed();
}

void admin_state::begin_shutdown() {
    assert_current();
    // Draining is final: no restored reason makes the broker ready again.
    if (lifecycle_ == lifecycle::live || lifecycle_ == lifecycle::started) {
        lifecycle_ = lifecycle::draining;
    }
    notify_if_changed();
}

seastar::future<> admin_state::stop() {
    assert_current();
    lifecycle_ = lifecycle::stopped;
    static_cast<void>(restore_.cancel());
    deadlines_.reset();
    metrics_.reset();
    observer_ = nullptr;
    observed_.reset();
    if (messages_.is_closed()) {
        return seastar::make_ready_future<>();
    }
    // Statements and broadcasts in flight finish before the state goes.
    return messages_.close();
}

void admin_state::report(
  readiness_reason reason, bool held, readiness_devices devices) noexcept {
    assert_current();
    const auto bit = readiness_bit(reason);
    const auto next = static_cast<readiness_reasons>(
      held ? held_ | bit : held_ & ~bit);
    const auto slot = static_cast<std::size_t>(std::countr_zero(bit));
    const auto named = held ? devices : readiness_devices{0};
    if (next == held_ && held_devices_[slot] == named) {
        return;
    }
    held_ = next;
    held_devices_[slot] = named;
    ++statement_;
    if (!statement_in_flight_) {
        send_statement();
    }
}

void admin_state::send_statement() noexcept {
    if (messages_.is_closed()) {
        return;
    }
    statement_in_flight_ = true;
    const statement stated{
      .shard = static_cast<unsigned>(owner().value()),
      .reasons = held_,
      .sequence = statement_,
      .devices = held_devices_};
    static_cast<void>(
      seastar::with_gate(messages_, [this, stated] {
          return container()
            .invoke_on(
              0,
              [stated](admin_state& owner) { owner.apply_statement(stated); })
            .then([this, sequence = stated.sequence] {
                statement_in_flight_ = false;
                if (statement_ != sequence) {
                    send_statement();
                }
            });
      }).handle_exception(&message_failed));
}

admin_state::statement admin_state::latest_statement() const {
    assert_current();
    return statement{
      .shard = static_cast<unsigned>(owner().value()),
      .reasons = held_,
      .sequence = statement_,
      .devices = held_devices_};
}

readiness_owner::broadcast
admin_state::settle(std::span<const statement> statements) {
    assert_current();
    if (!owner_) {
        throw std::logic_error("readiness is settled on shard 0");
    }
    const auto at = now();
    for (const auto& latest : statements) {
        static_cast<void>(owner_->apply(
          latest.shard, latest.reasons, latest.sequence, latest.devices, at));
    }
    arm_restore();
    return owner_->published();
}

void admin_state::observe_readiness(readiness_observer observer) {
    assert_current();
    observer_ = std::move(observer);
    observed_ = std::pair{ready(), reasons_.reasons};
}

runtime::monotonic_time admin_state::now() const noexcept {
    return deadlines_ ? deadlines_->now() : runtime::monotonic_time{};
}

void admin_state::apply_statement(const statement& stated) {
    assert_current();
    if (!owner_) {
        return;
    }
    published(owner_->apply(
      stated.shard, stated.reasons, stated.sequence, stated.devices, now()));
}

void admin_state::published(
  const std::optional<readiness_owner::broadcast>& update) {
    arm_restore();
    if (!update || broadcast_in_flight_) {
        return;
    }
    send_broadcast();
}

void admin_state::arm_restore() noexcept {
    if (!deadlines_ || !owner_) {
        return;
    }
    const auto next = owner_->next_restore();
    if (!next) {
        static_cast<void>(restore_.cancel());
        return;
    }
    static_cast<void>(restore_.cancel());
    if (
      deadlines_->arm(
        restore_, *next, runtime::deadline_wheel::precision::exact)
      == runtime::deadline_wheel::insertion::due) {
        // Its time has passed: restored now, and the next one armed.
        restore_due(restore_);
    }
}

void admin_state::restore_due(runtime::wheel_entry& entry) noexcept {
    auto& state = *static_cast<restore_entry&>(entry).owner;
    if (!state.owner_) {
        return;
    }
    state.published(state.owner_->restore(state.now()));
}

void admin_state::send_broadcast() noexcept {
    if (messages_.is_closed()) {
        return;
    }
    broadcast_in_flight_ = true;
    static_cast<void>(seastar::with_gate(messages_, [this] {
                          return broadcast();
                      }).handle_exception(&message_failed));
}

// Sends what is published until nothing newer was while it was sent.
seastar::future<> admin_state::broadcast() {
    std::uint64_t sent = 0;
    do {
        const auto update = owner_->published();
        sent = update.version;
        co_await container().invoke_on_all(
          [update](admin_state& state) { state.apply_reasons(update); });
    } while (owner_->version() != sent && !messages_.is_closed());
    broadcast_in_flight_ = false;
}

void admin_state::apply_reasons(const readiness_owner::broadcast& update) {
    assert_current();
    // A broadcast that arrives after a newer one changes nothing.
    if (update.version <= reasons_.version) {
        return;
    }
    reasons_ = update;
    notify_if_changed();
}

void admin_state::notify_if_changed() {
    if (!observer_) {
        return;
    }
    const std::pair current{ready(), reasons_.reasons};
    if (observed_ == current) {
        return;
    }
    observed_ = current;
    observer_(current.first, current.second);
}

bool admin_state::live() const {
    assert_current();
    return lifecycle_ == lifecycle::live || lifecycle_ == lifecycle::started
           || lifecycle_ == lifecycle::draining;
}

bool admin_state::started() const {
    assert_current();
    return lifecycle_ == lifecycle::started;
}

bool admin_state::ready() const {
    assert_current();
    return lifecycle_ == lifecycle::started && reasons_.reasons == 0;
}

readiness_reasons admin_state::reasons() const {
    assert_current();
    return reasons_.reasons;
}

readiness_reasons admin_state::restoring() const {
    assert_current();
    return reasons_.restoring;
}

const readiness_owner::device_sets& admin_state::devices() const {
    assert_current();
    return reasons_.devices;
}

std::uint64_t admin_state::reasons_version() const {
    assert_current();
    return reasons_.version;
}

bool admin_state::draining() const {
    assert_current();
    return lifecycle_ == lifecycle::draining;
}

unsigned admin_state::shard_count() const {
    assert_current();
    return shard_count_;
}

double admin_state::startup_duration_seconds() const {
    assert_current();
    return startup_duration_seconds_;
}

} // namespace kwaque::admin
