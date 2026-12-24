#pragma once

#include "src/base/readiness.h"
#include "src/runtime/deadline_wheel.h"
#include "src/runtime/deadlines.h"
#include "src/runtime/shard_affinity.h"
#include "src/runtime/time.h"

#include <seastar/core/future.hh>
#include <seastar/core/gate.hh>
#include <seastar/core/metrics.hh>
#include <seastar/core/sharded.hh>

#include <array>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <optional>
#include <span>
#include <utility>
#include <vector>

namespace kwaque::admin {

// The broker-wide readiness reasons, kept by the owner on shard 0. A
// statement no newer than its shard's last changes nothing, so duplicated and
// reordered statements cannot clear a reason a later one holds. A reason is
// published while any shard holds it and, with a delay, until that long after
// the last shard released it (restoring), so a withdrawal shows at once and a
// restore only after the delay with no shard holding the reason.
class readiness_owner final {
public:
    static constexpr std::size_t reason_bits = 8;
    // Each reason's devices, in reason bit order.
    using device_sets = std::array<readiness_devices, reason_bits>;

    struct broadcast final {
        // Held by a shard, or restoring.
        readiness_reasons reasons;
        std::uint64_t version;
        // Released by every shard, published until their delay ends.
        readiness_reasons restoring{0};
        // The devices each published reason is held for; a restoring
        // reason keeps those it was last held for.
        device_sets devices{};

        bool operator==(const broadcast&) const = default;
    };

    readiness_owner(unsigned shard_count, runtime::monotonic_duration delay);

    // Applies one shard's statement at `now`; answers the new broker-wide
    // publication and its version when it changed.
    [[nodiscard]] std::optional<broadcast> apply(
      unsigned shard,
      readiness_reasons reasons,
      std::uint64_t sequence,
      const device_sets& devices,
      runtime::monotonic_time now) noexcept;
    // Restores each reason whose delay ended by `now`.
    [[nodiscard]] std::optional<broadcast>
    restore(runtime::monotonic_time now) noexcept;
    // When the next restoring reason's delay ends.
    [[nodiscard]] std::optional<runtime::monotonic_time>
    next_restore() const noexcept;

    [[nodiscard]] readiness_reasons reasons() const noexcept {
        return published_.reasons;
    }
    [[nodiscard]] std::uint64_t version() const noexcept {
        return published_.version;
    }
    [[nodiscard]] const broadcast& published() const noexcept {
        return published_;
    }

private:
    [[nodiscard]] std::optional<broadcast>
    publish(runtime::monotonic_time now) noexcept;

    std::vector<readiness_reasons> held_;
    std::vector<device_sets> devices_;
    std::vector<std::uint64_t> sequences_;
    std::array<std::uint32_t, reason_bits> holders_{};
    // When each reason the last shard released was released.
    std::array<std::optional<runtime::monotonic_time>, reason_bits> released_{};
    runtime::monotonic_duration delay_;
    broadcast published_{.reasons = 0, .version = 0};
};

// A reason the last shard released stays published for `delay`, ended by one
// entry on `deadlines`: shard 0's, which outlive the admin's stop.
struct readiness_restores final {
    runtime::deadlines_handle deadlines;
    runtime::monotonic_duration delay;
};

// One shard's view of the admin lifecycle and of the broker's readiness.
// The lifecycle runs stopped, live, started (the start finished), draining;
// the broker is ready while started with no reason held anywhere.
class admin_state final
  : public runtime::shard_affine
  , public seastar::peering_sharded_service<admin_state> {
public:
    // Called on shard 0 at each change of readiness or of the held reasons.
    using readiness_observer
      = std::function<void(bool ready, readiness_reasons reasons)>;

    // Shard 0 owns the broker-wide reasons and restores them by `restores`;
    // every other shard ignores it.
    explicit admin_state(readiness_restores restores);

    void register_metrics();
    void listener_started(unsigned shard_count);
    void mark_started(double startup_duration_seconds);
    void begin_shutdown();
    [[nodiscard]] seastar::future<> stop();

    // This shard holds or releases `reason`, held for `devices`. Each side
    // keeps one message in flight, so a reason that flaps costs no more
    // messages. Running out of memory for the messages ends the process.
    void report(
      readiness_reason reason, bool held, readiness_devices devices) noexcept;

    struct statement final {
        unsigned shard;
        readiness_reasons reasons;
        std::uint64_t sequence;
        readiness_owner::device_sets devices{};
    };
    [[nodiscard]] statement latest_statement() const;
    // On shard 0, before any shard starts: applies every shard's latest
    // statement and answers the broker-wide set the start begins with.
    [[nodiscard]] readiness_owner::broadcast
    settle(std::span<const statement> statements);
    // On shard 0.
    void observe_readiness(readiness_observer observer);

    // A draining broker is still live; only readiness reports that it is
    // leaving service.
    [[nodiscard]] bool live() const;
    [[nodiscard]] bool started() const;
    [[nodiscard]] bool ready() const;
    [[nodiscard]] bool draining() const;
    [[nodiscard]] readiness_reasons reasons() const;
    // The published reasons no shard holds, restored once their delay ends.
    [[nodiscard]] readiness_reasons restoring() const;
    // The devices each published reason is held for.
    [[nodiscard]] const readiness_owner::device_sets& devices() const;
    [[nodiscard]] std::uint64_t reasons_version() const;
    [[nodiscard]] unsigned shard_count() const;
    [[nodiscard]] double startup_duration_seconds() const;

    // Public so the messages and the tests can reach them.
    void apply_statement(const statement& stated);
    void apply_reasons(const readiness_owner::broadcast& update);

private:
    enum class lifecycle : std::uint8_t { stopped, live, started, draining };

    // Shard 0's one deadline: the next restoring reason's delay ending.
    struct restore_entry final : runtime::wheel_entry {
        explicit restore_entry(admin_state& state) noexcept
          : wheel_entry(&restore_due)
          , owner(&state) {}
        admin_state* owner;
    };
    static void restore_due(runtime::wheel_entry& entry) noexcept;

    void notify_if_changed();
    void send_statement() noexcept;
    void send_broadcast() noexcept;
    seastar::future<> broadcast();
    void published(const std::optional<readiness_owner::broadcast>& update);
    void arm_restore() noexcept;
    [[nodiscard]] runtime::monotonic_time now() const noexcept;

    lifecycle lifecycle_{lifecycle::stopped};
    unsigned shard_count_{0};
    double startup_duration_seconds_{0.0};
    readiness_reasons held_{0};
    readiness_owner::device_sets held_devices_{};
    std::uint64_t statement_{0};
    bool statement_in_flight_{false};
    bool broadcast_in_flight_{false};
    readiness_owner::broadcast reasons_{.reasons = 0, .version = 0};
    std::optional<readiness_owner> owner_;
    std::optional<runtime::deadlines_handle> deadlines_;
    restore_entry restore_{*this};
    readiness_observer observer_;
    std::optional<std::pair<bool, readiness_reasons>> observed_;
    seastar::gate messages_;
    std::optional<seastar::metrics::metric_groups> metrics_;
};

// Wall-clock time at which this process initialized its static storage.
[[nodiscard]] double process_start_time_seconds() noexcept;

} // namespace kwaque::admin
