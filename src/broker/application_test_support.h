#pragma once

#include "src/base/units.h"
#include "src/broker/application_internal.h"
#include "src/broker/application_storage.h"
#include "src/broker/storage_plan.h"
#include "src/metadata/commands.h"
#include "src/metadata/group_machine.h"
#include "src/metadata/tests/group_fixture.h"
#include "src/raft/group_log.h"
#include "src/raft/journal.h"
#include "src/raft/journal_types.h"
#include "src/raft/single_voter.h"
#include "src/raft/snapshot_source.h"
#include "src/runtime/stall_watch.h"

#include <seastar/core/coroutine.hh>
#include <seastar/core/future.hh>
#include <seastar/coroutine/maybe_yield.hh>

#include <sys/file.h>

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <expected>
#include <fcntl.h>
#include <filesystem>
#include <stdexcept>
#include <string>
#include <system_error>
#include <unistd.h>
#include <utility>
#include <vector>

namespace kwaque::broker::detail {

class application_start_checkpoint_failure final : public std::runtime_error {
public:
    application_start_checkpoint_failure()
      : std::runtime_error("injected broker startup checkpoint failure") {}
};

// Whether a lock file is at `path` and no open file holds its lock: one of the
// test's own takes it at once.
[[nodiscard]] inline bool
released_lock_file(const std::filesystem::path& path) {
    const int descriptor = ::open(
      path.c_str(), O_RDWR | O_CLOEXEC | O_NOFOLLOW);
    if (descriptor < 0) return false;
    const bool taken = ::flock(descriptor, LOCK_EX | LOCK_NB) == 0;
    ::close(descriptor);
    return taken;
}

class application_test_access final {
public:
    static constexpr std::size_t start_boundary_count{
      application_state::start_checkpoints};
    // The checkpoints before the store's step, the journals', which makes the
    // storage owners, and the engines'.
    static constexpr std::size_t store_boundary{
      application_state::store_checkpoint};
    static constexpr std::size_t journal_boundary{
      application_state::journal_checkpoint};
    static constexpr std::size_t storage_boundary{
      application_state::storage_checkpoint};
    // The checkpoint a refused plan's search passes once its manager runs.
    static constexpr std::size_t floor_search_boundary{
      application_state::floor_search_checkpoint};

    static void configure(
      application_state& target, config::bootstrap_config configuration) {
        target.configuration_identity_ = identify_configuration(
          config::render_config(configuration));
        target.configuration_ = std::move(configuration);
        target.startup_started_at_ = std::chrono::steady_clock::now();
    }

    // Runs the application as the operator command `mode` instead of a
    // broker.
    static void select_mode(application_state& target, operator_mode mode) {
        target.mode_ = std::move(mode);
    }
    [[nodiscard]] static const std::vector<std::string>&
    mode_report(const application_state& target) noexcept {
        return target.mode_report_;
    }
    // The store the start opened, in configured order, and the devices it was
    // opened without.
    [[nodiscard]] static const std::vector<opened_store_device>&
    store_devices(const application_state& target) noexcept {
        return target.store_devices_;
    }
    [[nodiscard]] static const std::vector<storage::engine_unread_device>&
    store_unread(const application_state& target) noexcept {
        return target.store_unread_;
    }

    [[nodiscard]] static seastar::future<> fail_at_start_boundary(
      application_state& target, std::size_t failure_point) {
        return target.start_services_with([failure_point](std::size_t current) {
            if (current == failure_point) {
                throw application_start_checkpoint_failure{};
            }
        });
    }

    // A start that calls `at` with each checkpoint it passes.
    template<typename At>
    [[nodiscard]] static seastar::future<>
    start_with(application_state& target, At at) {
        return target.start_services_with(std::move(at));
    }
    // What the host checks read at a configured device's root, as if its stat
    // had failed with `error`. Between their checkpoint and the store's step.
    static void fail_device_root(
      application_state& target, std::size_t device, std::errc error) {
        target.device_roots_.at(device) = std::unexpected(
          std::make_error_code(error));
    }

    [[nodiscard]] static const runtime::stall_stamps&
    stall_stamps(const application_state& target) {
        return *target.stall_stamps_;
    }

    // The store as if its devices held the records of `shards` shards alone.
    // Between the store's checkpoint and the storage step.
    static void
    hold_records_of(application_state& target, std::uint32_t shards) {
        for (auto& device : target.store_devices_)
            device.spec.identity.shard_count = shards;
    }

    // Fills a group of this shard with topics, while the broker serves, until
    // the metadata holds more than a start with this plan has for it. They go
    // to the state past the log, and to the device in one snapshot.
    [[nodiscard]] static seastar::future<>
    outgrow_plan(application_state& target) {
        const auto& plan = *target.storage_plan_;
        const auto enough = plan.limits.state.bytes.value()
                            + plan.journal.history_bytes.value();
        auto& of = *target.storage_->owners->local().metadata();
        auto& machine = const_cast<metadata::group_machine&>(of.machine());
        metadata::testing::held_group client{
          1,
          static_cast<std::uint32_t>(
            target.configuration_->metadata.ring_size)};
        const auto id = client.objects.group;
        const auto group = of.log()->group(id).value();
        const raft::log_point at{raft::log_term{1}, group->applied()};
        for (std::uint64_t number = 0; machine.state().held().value() < enough;
             ++number) {
            auto name = std::to_string(1'000'000 + number);
            name.insert(0, 230, 'n');
            const auto what = client.made(client.topic_of(client.name(name)));
            auto data = metadata::encode_command(what).value();
            const raft::log_command placed{id, at, data};
            machine.stamp(placed);
            if (!machine.apply(placed))
                throw std::runtime_error("a topic was not made");
            co_await seastar::coroutine::maybe_yield();
        }
        if (co_await of.snapshots()->write(group) != raft::snapshot_end::marked)
            throw std::runtime_error("the group was not written");
    }

    // A start that fails with `failure` at `failure_point`.
    template<typename Exception>
    [[nodiscard]] static seastar::future<> fail_at_start_boundary_with(
      application_state& target, std::size_t failure_point, Exception failure) {
        return target.start_services_with(
          [failure_point, failure](std::size_t current) {
              if (current == failure_point) {
                  throw failure;
              }
          });
    }

    [[nodiscard]] static bool
    services_released(const application_state& target) noexcept {
        return target.stop_signal_ == nullptr && target.lifecycle_ == nullptr
               && target.pid_file_ == nullptr && target.admin_server_ == nullptr
               && target.resource_registry_ == nullptr
               && target.environments_ == nullptr
               && target.crash_limiter_ == nullptr
               && target.crash_recorder_ == nullptr
               && target.start_report_ == nullptr
               && target.stall_judge_ == nullptr
               && target.fatal_action_ == nullptr
               && target.stall_stamps_ == nullptr && target.storage_ == nullptr
               && target.storage_directories_ == nullptr
               && target.store_devices_.empty() && target.store_unread_.empty()
               && target.kept_probes_.empty()
               && target.made_directories_.empty();
    }
    // The storage step's setup, while its owners exist; null otherwise.
    [[nodiscard]] static const production_storage_setup*
    storage_setup(const application_state& target) {
        return target.storage_ && target.storage_->owners
                 ? target.storage_->setup.get()
                 : nullptr;
    }

    [[nodiscard]] static const configuration_identity&
    identity(const application_state& target) {
        return target.configuration_identity_.value();
    }

    [[nodiscard]] static const config::bootstrap_config&
    configuration(const application_state& target) {
        return target.configuration_.value();
    }

    [[nodiscard]] static const std::vector<device_root_observation>&
    device_roots(const application_state& target) noexcept {
        return target.device_roots_;
    }

    // The budget plan and its record; none with no storage device.
    [[nodiscard]] static const storage_plan*
    storage_plan(const application_state& target) noexcept {
        return target.storage_plan_.get();
    }
    [[nodiscard]] static const std::string&
    storage_plan_record(const application_state& target) {
        return target.storage_plan_record_.value();
    }
    [[nodiscard]] static const std::string&
    startup_policy(const application_state& target) {
        return target.startup_policy_.value();
    }

    static void request_stop(application_state& target) {
        target.stop_signal_->request_stop();
    }

    [[nodiscard]] static seastar::future<>
    stop_at_start_boundary(application_state& target, std::size_t stop_point) {
        return target.start_services_with(
          [&target, stop_point](std::size_t current) {
              if (current == stop_point) {
                  target.stop_signal_->request_stop();
                  target.stop_signal_->request_stop();
              }
          });
    }

    [[nodiscard]] static seastar::future<> shutdown_with_readiness(
      application_state& target, service_lifecycle::action notification) {
        return target.shutdown_with(std::move(notification));
    }

    [[nodiscard]] static seastar::future<>
    begin_admin_shutdown(application_state& target) {
        return target.admin_server_->begin_shutdown();
    }

    [[nodiscard]] static seastar::future<>
    add_cleanup(application_state& target, service_lifecycle::action cleanup) {
        return target.lifecycle_->start_step(
          "test_cleanup",
          [] { return seastar::make_ready_future<>(); },
          std::move(cleanup));
    }

    [[nodiscard]] static bool
    shutdown_failed(const application_state& target) noexcept {
        return target.shutdown_failed_;
    }

    [[nodiscard]] static seastar::future<> start_dependent_service(
      application_state& target,
      service_lifecycle::action start,
      service_lifecycle::action stop) {
        return target.lifecycle_->start_step(
          "storage", std::move(start), std::move(stop));
    }

    template<typename Function, typename... Args>
    [[nodiscard]] static seastar::future<> on_environments(
      application_state& target, Function function, Args... args) {
        return target.environments_->invoke_on_all(
          std::move(function), std::move(args)...);
    }
};

} // namespace kwaque::broker::detail
