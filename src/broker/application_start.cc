#include "src/admin/admin_limits.h"
#include "src/base/build_info.h"
#include "src/base/error.h"
#include "src/base/invariant.h"
#include "src/base/logging.h"
#include "src/base/metric_schema.h"
#include "src/base/units.h"
#include "src/broker/application_internal.h"
#include "src/broker/application_storage.h"
#include "src/broker/data_directory.h"
#include "src/broker/device_states.h"
#include "src/broker/exit_code.h"
#include "src/broker/host_checks.h"
#include "src/broker/identity_text.h"
#include "src/broker/metadata_event.h"
#include "src/broker/service_manager.h"
#include "src/broker/start_verdict.h"
#include "src/broker/storage_actions.h"
#include "src/broker/storage_directories.h"
#include "src/broker/storage_plan.h"
#include "src/broker/storage_sampling.h"
#include "src/broker/storage_stage.h"
#include "src/broker/topic_defaults.h"
#include "src/metadata/apply.h"
#include "src/observability/event.h"
#include "src/observability/event_identity.h"
#include "src/raft/journal_types.h"
#include "src/resource/resource_config.h"
#include "src/resource/resource_manager.h"
#include "src/resource/resource_registry.h"
#include "src/resource/workload_class.h"
#include "src/runtime/abort_subscription.h"
#include "src/runtime/deadlines.h"
#include "src/runtime/error.h"
#include "src/runtime/file_error_internal.h"
#include "src/runtime/production/random.h"
#include "src/runtime/time.h"
#include "src/storage/local_engine.h"
#include "src/storage/local_engine_fitting.h"
#include "src/storage/local_paths.h"
#include "src/storage/workload_budget.h"

#include <seastar/core/abort_source.hh>
#include <seastar/core/coroutine.hh>
#include <seastar/core/io_queue.hh>
#include <seastar/core/map_reduce.hh>
#include <seastar/core/memory.hh>
#include <seastar/core/reactor.hh>
#include <seastar/core/smp.hh>

#include <sys/resource.h>
#include <sys/utsname.h>

#include <algorithm>
#include <array>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <exception>
#include <filesystem>
#include <iostream>
#include <iterator>
#include <limits>
#include <memory>
#include <optional>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <system_error>
#include <utility>
#include <variant>
#include <vector>

namespace kwaque::broker::detail {

// A plan refused for its bytes or tasks: what the search of the least shard
// memory whose plan holds prices.
struct storage_refusal final {
    plan_refusal refusal;
    storage::local_engine_config configured;
    raft::journal_config journal;
    byte_count memory;
    std::uint64_t soft_limit{0};
    std::uint64_t descriptors{0};
    // What the metadata of the shard with the most of it holds in memory, where
    // that is what the plan was refused for.
    byte_count state_held;
};

namespace {

// The fitting of the engine a production shard runs.
using production_fitting = storage::local_engine_fitting<
  runtime::production::environment::file_system_type,
  storage_directories,
  runtime::production::environment::monotonic_clock>;

// Cuts each budget from `manager`'s class.
budget_cut manager_cut(resource::resource_manager& manager) {
    return
      [&manager](
        resource::workload_class of, storage::workload_budget_limits limits) {
          return storage::cut_budget(manager.acquire_workload(of), limits);
      };
}

std::uint64_t open_file_soft_limit() noexcept {
    struct ::rlimit limit{};
    if (::getrlimit(RLIMIT_NOFILE, &limit) != 0) return 0;
    return limit.rlim_cur == RLIM_INFINITY
             ? std::numeric_limits<std::uint64_t>::max()
             : static_cast<std::uint64_t>(limit.rlim_cur);
}

// Why a search did not end, as a refusal names it.
std::string failure_text(const std::exception_ptr& failure) {
    try {
        std::rethrow_exception(failure);
    } catch (const std::exception& error) {
        return error.what();
    } catch (...) {
        return "unknown exception";
    }
}

} // namespace

// The least memory a shard is supported with is the storage plan's to derive
// (plan_storage()).
resource::resource_config
broker_resource_config(byte_count minimum_shard_memory) {
    const auto configured = shard_classes(minimum_shard_memory);
    if (!configured) {
        throw std::system_error(
          make_error_code(configured.error().code()),
          "insufficient per-shard broker memory for the reservations");
    }
    return *configured;
}

runtime::result<observability::event_sink_identity>
production_event_identity(std::uint64_t run_nonce) noexcept {
    auto epoch = observability::event_sink_epoch::make(run_nonce);
    if (!epoch) {
        return runtime::failure(epoch.error());
    }
    return observability::event_sink_identity{
      .epoch = *epoch,
      .configuration_digest = {},
    };
}

application_state::application_state() = default;
application_state::~application_state() = default;

seastar::future<byte_count> application_state::observe_minimum_shard_memory() {
    log::broker().info("build {}", build_info::version_line());
    // NOWAIT and io_uring support depend on the running kernel.
    struct ::utsname host{};
    if (::uname(&host) == 0) {
        log::broker().info(
          "host kernel={} nodename={} machine={}",
          host.release,
          host.nodename,
          host.machine);
    }
    if (
      const auto warned = validate_reactor_backend(
        seastar::engine().get_backend_name(), configuration_->developer_mode);
      !warned.empty())
        log::broker().warn("{}", warned);
    const unsigned shard_count = seastar::this_smp_shard_count();
    KWAQUE_INVARIANT(
      invariant_id{"KQ-BROKER-REACTOR-SHARDS"},
      shard_count != 0,
      "running reactor has no shards");
    if (shard_count > admin::max_scrape_shards) {
        throw configuration_error(
          "configured shard count exceeds the bounded admin scrape limit");
    }
#if defined(SEASTAR_DEFAULT_ALLOCATOR)
    if (!configuration_->diagnostic_memory_per_shard_bytes) {
        throw configuration_error(
          "system-allocator diagnostic broker requires "
          "diagnostic_memory_per_shard_bytes");
    }
    const byte_count minimum_shard_memory{
      *configuration_->diagnostic_memory_per_shard_bytes};
    constexpr std::string_view allocator_stats = "synthetic";
    const std::string observed_memory = "unavailable";
#else
    const byte_count minimum_shard_memory = co_await seastar::map_reduce(
      seastar::this_smp_all_shards(),
      [](unsigned shard) {
          return seastar::smp::submit_to(shard, [] {
              return byte_count{static_cast<std::uint64_t>(
                seastar::memory::stats().total_memory())};
          });
      },
      byte_count{std::numeric_limits<std::uint64_t>::max()},
      reduce_minimum_shard_memory);
    constexpr std::string_view allocator_stats = "native";
    const std::string observed_memory = std::to_string(
      minimum_shard_memory.value());
#endif
    log::broker().info(
      "runtime shards={} minimum_shard_memory_bytes={} reactor_backend={} "
      "allocator_stats={} memory_budget_per_shard_bytes={}",
      shard_count,
      observed_memory,
      seastar::engine().get_backend_name(),
      allocator_stats,
      minimum_shard_memory.value());
    if (
      minimum_shard_memory
      < resource::resource_config::recommended_total_memory()) {
        log::broker().log(
          configuration_->developer_mode ? seastar::log_level::warn
                                         : seastar::log_level::error,
          "per-shard memory is below the recommended {} bytes",
          resource::resource_config::recommended_total_memory().value());
    }
    co_return minimum_shard_memory;
}

void application_state::check_io_queue_labels() const {
    // Every shard has the same queues: one for each disk the I/O properties
    // name, labelled with its mount points, and the default one.
    for (const auto* queue : seastar::engine().get_all_io_queues()) {
        const auto label = queue->mountpoint();
        if (label.size() > metric_io_queue_mountpoint_bytes) {
            throw configuration_error(
              "the I/O properties name mount points " + std::string{label}
              + " of " + std::to_string(label.size()) + " bytes, more than the "
              + std::to_string(metric_io_queue_mountpoint_bytes)
              + " an I/O queue's metrics label holds; a disk is the device "
                "its mount point is on, so any shorter path on that file "
                "system, or a link to one, names the same disk");
        }
    }
}

seastar::future<> application_state::start_data_directory() {
    const data_directory_options options{
      .require_mount_marker = configuration_->storage_strict_data_init,
      // Only an initialization makes a missing data directory.
      .create = mode_ && !mode_->add_device};
    try {
        co_await lifecycle_->start_step(
          "data_directory",
          [this, options] {
              return prepare_data_directory(
                configuration_->data_directory,
                options,
                stop_signal_->abort_source(),
                made_directories_);
          },
          [] { return seastar::make_ready_future<>(); });
    } catch (const data_directory_refused& refused) {
        throw configuration_error(refused.what());
    }
    log::broker().info("startup stage=data_directory state=ready");
}

seastar::future<> application_state::check_host(
  const seastar::app_template::seastar_options* runtime_options) {
    raise_descriptor_limit(log::broker());
    const bool configured_io
      = runtime_options != nullptr
        && (runtime_options->smp_opts.io_properties || runtime_options->smp_opts.io_properties_file);
    const auto& devices = configuration_->storage.devices;
    std::vector<std::filesystem::path> roots;
    if (devices.empty()) {
        roots.push_back(configuration_->data_directory);
    }
    for (const auto& device : devices) {
        roots.push_back(device.path);
    }
    const auto report = co_await inspect_host(
      roots, configured_io, stop_signal_->abort_source());
    stop_signal_->abort_source().check();
    log_host_checks(report, log::broker());
    physical_memory_ = report.physical_memory_bytes;
    if (!devices.empty()) {
        device_roots_.clear();
        for (const auto& device : report.devices) {
            device_roots_.push_back(device.identity);
        }
    }
}

seastar::future<> application_state::start_pid_file() {
    stop_signal_->abort_source().check();
    // This ownership ends after crash bookkeeping, outside service rollback.
    try {
        pid_file_ = std::make_unique<pid_file>(
          configuration_->data_directory / storage::local_pid_file_name);
    } catch (const pid_file_refused& refused) {
        throw configuration_error(refused.what());
    } catch (const std::system_error& error) {
        // What a storage device's lock would answer for the same failure.
        if (
          start_error_action(
            runtime::detail::map_file_operation_error(error.code()),
            start_call::lock)
            .action
          == start_action::not_configured) {
            throw configuration_error(error.what());
        }
        throw;
    }
    log::broker().info("startup stage=pid_file state=ready");
    co_return;
}

void application_state::check_damage_marker() const {
    stop_signal_->abort_source().check();
    refuse_if_store_damaged(configuration_->data_directory);
    log::broker().info("startup stage=damage_marker state=absent");
}

seastar::future<> application_state::start_crash_tracking() {
    stop_signal_->abort_source().check();
    if (!pid_file_ || !configuration_identity_) {
        throw std::logic_error(
          "crash tracking requires directory ownership and configuration "
          "identity");
    }
    crash_limiter_ = std::make_unique<crash_limiter>();
    co_await crash_limiter_->start(
      configuration_->data_directory,
      *configuration_identity_,
      configuration_->developer_mode,
      stop_signal_->abort_source(),
      configuration_->crash_loop_limit);
    stop_signal_->abort_source().check();
    crash_recorder_ = std::make_unique<crash_recorder>();
    co_await crash_recorder_->start(
      configuration_->data_directory,
      stop_signal_->abort_source(),
      install_signal_handlers_);
    stop_signal_->abort_source().check();
    log::broker().info("startup stage=crash_tracking state=ready");
}

seastar::future<> application_state::start_resource_registry(
  resource::resource_config configuration) {
    co_await lifecycle_->start_step(
      "resource_registry",
      [this, configuration = std::move(configuration)] {
          return resource_registry_->start(configuration);
      },
      [this] { return resource_registry_->stop(); });
    log::broker().info("startup stage=resource_registry state=ready");
}

seastar::future<> application_state::start_environments() {
    auto random = runtime::production::random_source::make();
    if (!random) {
        throw std::system_error(make_error_code(random.error().code()));
    }
    auto identity = production_event_identity(random->next_u64());
    if (!identity) {
        throw std::system_error(make_error_code(identity.error().code()));
    }
    co_await lifecycle_->start_step(
      "runtime_environment",
      [this, identity = *identity] {
          return environments_->start(
            runtime::production::environment_dependencies{
              resource_registry_->handles(), log::broker(), identity});
      },
      [this] { return environments_->stop(); });
    co_await environments_->invoke_on_all(
      [](runtime::production::environment&) {
          log::broker().info(
            "runtime environment ready shard={}", seastar::this_shard_id());
      });
    log::broker().info("startup stage=runtime_environment state=ready");
}

const storage::local_engine_config&
application_state::storage_engine_configuration() {
    if (!engine_configuration_) {
        auto configured = engine_configuration(
          *configuration_, seastar::this_smp_shard_count());
        if (!configured) {
            throw configuration_error(
              "the storage engine's configuration was refused: "
              + error_text(configured.error()));
        }
        engine_configuration_ = std::make_unique<storage::local_engine_config>(
          std::move(*configured));
    }
    return *engine_configuration_;
}

const model::topic_policy& application_state::default_topic_policy() {
    if (!default_topic_policy_) {
        default_topic_policy_ = topic_defaults(
          *configuration_, storage_engine_configuration());
    }
    return *default_topic_policy_;
}

seastar::future<> application_state::plan_storage() {
    stop_signal_->abort_source().check();
    if (configuration_->storage.devices.empty()) {
        log::broker().info(
          "startup stage=storage_plan state=skipped devices=0");
        co_return;
    }
    const auto shards = seastar::this_smp_shard_count();
    const auto& configured = storage_engine_configuration();
    // A copy: the handle set the registry hands out is a temporary.
    const auto classes = resource_registry_->handles().config();
    const auto memory = classes.total_memory();
    const auto cut = manager_cut(environments_->local().resource_manager());
    const auto soft = open_file_soft_limit();
    const auto reserved = reserved_descriptors(
      shards, configuration_->storage.devices.size());
    if (!reserved) {
        throw configuration_error(
          "the process's open descriptors cannot be listed at /proc/self/fd: "
          + reserved.error().message());
    }
    const auto descriptors = shard_descriptors(soft, *reserved, shards);
    const auto journal = journal_configuration(*configuration_, shards);
    if (!journal) {
        throw configuration_error(
          "the metadata journal's configuration was refused: "
          + error_text(journal.error()));
    }
    if (const auto refusal = journal_file_refusal(*journal))
        throw configuration_error(*refusal);
    auto plan = plan_shard<production_fitting>(
      cut, classes, configured, *journal, descriptors);
    if (!plan) {
        const auto* short_of = std::get_if<plan_shortfall>(&plan.error());
        if (
          short_of != nullptr
          && short_of->unit == storage::engine_unit::handles) {
            // The shard's own classes hold its budgets at any count of
            // descriptors, so its manager prices the least.
            const auto least
              = co_await least_planned_descriptors<production_fitting>(
                cut, classes, configured, *journal, descriptors, *short_of);
            least_holding searched{
              .least = std::nullopt,
              .bound = open_file_limit(
                most_plan_descriptors, *reserved, shards),
              .failure = {}};
            if (!least) {
                searched.failure = error_text(least.error());
            } else if (*least) {
                searched.least = open_file_limit(**least, *reserved, shards);
            }
            throw configuration_error(
              describe_start_refusal(plan.error(), memory, soft, searched));
        }
        if (short_of != nullptr) {
            storage_refusal_ = std::make_unique<storage_refusal>(
              storage_refusal{
                .refusal = plan.error(),
                .configured = configured,
                .journal = *journal,
                .memory = memory,
                .soft_limit = soft,
                .descriptors = descriptors});
        }
        throw configuration_error(
          describe_start_refusal(plan.error(), memory, soft, std::nullopt));
    }
    stop_signal_->abort_source().check();
    // Every shard cuts its budgets from its own classes, and the start's
    // lease closes holding nothing, as it does once the engine's start()
    // returns.
    co_await environments_->invoke_on_all(
      [](
        runtime::production::environment& environment,
        shard_budget_limits limits) {
          auto budgets = cut_shard_budgets(
            manager_cut(environment.resource_manager()), limits);
          if (auto released = release_start_lease(*budgets.lease); !released) {
              throw std::system_error(
                make_error_code(released.error().code()),
                "a shard's start lease was not empty");
          }
      },
      plan->limits);
    storage_plan_record_ = render_storage_plan(*plan);
    log::broker().info("startup storage plan {}", *storage_plan_record_);
    storage_plan_ = std::make_unique<storage_plan>(std::move(*plan));
    log::broker().info("startup stage=storage_plan state=ready");
}

seastar::future<std::string> application_state::describe_storage_refusal(
  seastar::noncopyable_function<void(std::size_t)> checkpoint) {
    const auto refused = std::move(storage_refusal_);
    const byte_count bound{physical_memory_.value_or(most_shard_memory)};
    least_holding searched{
      .least = std::nullopt, .bound = bound.value(), .failure = {}};
    std::exception_ptr failure;
    resource::resource_registry registry;
    std::optional<resource::resource_manager> manager;
    try {
        // With the least reservations, each class of the bound's memory is
        // at least that class of every memory searched, so no budget a plan
        // cuts exceeds its class. Nothing is reserved on them.
        const auto classes = resource::resource_config::from_total_memory(
          bound);
        if (!classes) {
            throw std::system_error(
              classes.error(), "the classes to price the plan with");
        }
        co_await registry.start(*classes);
        manager.emplace(registry.handles());
        co_await manager->start();
        checkpoint(floor_search_checkpoint);
        const auto cut = manager_cut(*manager);
        const auto least = co_await least_planned_memory<production_fitting>(
          cut,
          refused->configured,
          refused->journal,
          refused->descriptors,
          byte_count{refused->memory.value() + 1},
          bound,
          refused->state_held);
        if (!least) {
            searched.failure = error_text(least.error());
        } else if (*least) {
            searched.least = (*least)->value();
        }
    } catch (...) {
        failure = std::current_exception();
    }
    if (manager) {
        try {
            co_await manager->stop();
        } catch (...) {
            if (!failure) failure = std::current_exception();
        }
    }
    try {
        co_await registry.stop();
    } catch (...) {
        if (!failure) failure = std::current_exception();
    }
    if (failure) searched.failure = failure_text(failure);
    co_return describe_start_refusal(
      refused->refusal, refused->memory, refused->soft_limit, searched);
}

seastar::future<>
application_state::start_admin(byte_count memory_reservation) {
    co_await lifecycle_->start_step(
      "admin",
      [this, memory_reservation] {
          // A reason the last shard released is published 10 s more, so
          // readiness changes at most twice in 10 s whatever a reason does.
          return admin_server_->start(
            configuration_->admin_address,
            configuration_->admin_port,
            seastar::this_smp_shard_count(),
            admin::readiness_restores{
              .deadlines
              = runtime::deadlines_handle{environments_->local().deadlines()},
              .delay = runtime::duration_of(readiness_restore_delay)},
            &stop_signal_->abort_source(),
            memory_reservation.value());
      },
      [this] { return admin_server_->stop(); });
    stop_signal_->abort_source().check();
    admin_server_->observe_readiness(
      [this](bool ready, readiness_reasons reasons) {
          emit_readiness_changed(ready, reasons);
      });
    stop_signal_->abort_source().check();
    log::broker().info(
      "startup stage=admin state=ready address={} port={}",
      configuration_->admin_address,
      configuration_->admin_port);
}

seastar::future<std::uint64_t> application_state::completed_operations() {
    const auto counts = co_await environments_->invoke_on_all(
      [](runtime::production::environment& shard) noexcept {
          return completed_file_operations{
            .count = shard.file_system().statistics().completed};
      });
    std::uint64_t total = 0;
    for (const auto& shard : counts)
        total += shard.count;
    co_return total;
}

seastar::future<> application_state::begin_start_report() {
    stop_signal_->abort_source().check();
    start_report_ = std::make_unique<start_report>(
      runtime::deadlines_handle{environments_->local().deadlines()},
      [this] { return completed_operations(); },
      [](std::string_view state, notify_wait wait) noexcept {
          return notify_service_manager(state, wait);
      });
    // A stop request ends the extensions at once, wherever the start is.
    stop_reported_ = runtime::subscribe(
      stop_signal_->abort_source(),
      [report = start_report_.get()](const auto&) noexcept {
          report->stopping();
      });
    co_await start_report_->begin();
}

void application_state::report_step(std::string_view name) {
    if (start_report_) start_report_->step(name);
}

seastar::future<> application_state::mark_started() {
    stop_signal_->abort_source().check();
    co_await admin_server_->mark_started(
      std::chrono::steady_clock::now() - startup_started_at_);
    stop_signal_->abort_source().check();
    log::broker().info("startup stage=ready state=ready");
}

seastar::future<> application_state::start_stall_judge() {
    stop_signal_->abort_source().check();
    const auto& devices = configuration_->storage.devices;
    if (devices.empty()) {
        log::broker().info("startup stage=stall_judge state=skipped devices=0");
        co_return;
    }
    co_await lifecycle_->start_step(
      "stall_judge",
      [this] { return watch_storage_devices(); },
      [this] {
          if (stall_judge_) {
              stall_judge_->stop();
          }
          return seastar::make_ready_future<>();
      });
    log::broker().info(
      "startup stage=stall_judge state=ready devices={} threshold_ms={} "
      "period_ms={}",
      devices.size(),
      std::chrono::duration_cast<std::chrono::milliseconds>(
        storage_stall_judge.threshold)
        .count(),
      storage_stall_judge.period.count());
}

seastar::future<> application_state::watch_storage_devices() {
    std::vector<std::filesystem::path> paths;
    paths.reserve(storage_roots_.size());
    for (const auto& root : storage_roots_) {
        paths.emplace_back(root.value());
    }
    stall_stamps_ = std::make_unique<runtime::stall_stamps>(
      seastar::this_smp_shard_count());
    fatal_action_ = std::make_unique<fatal_action>(fatal_action_config{
      .data_directory = configuration_->data_directory,
      .devices = std::move(paths),
      .ending = stall_stamps_->ending()});
    co_await environments_->invoke_on_all(
      [](
        runtime::production::environment& environment,
        const device_watches& watches) {
          const auto shard = seastar::this_shard_id();
          for (std::size_t device = 0; device != watches.roots.size();
               ++device) {
              const auto watched = environment.file_system().watch_device(
                watches.roots[device],
                {&runtime::production::monotonic_clock::now,
                 watches.stamps->at(shard, device)});
              if (!watched) {
                  throw std::system_error(
                    make_error_code(watched.error().code()),
                    "a storage device's file operations cannot be "
                    "watched");
              }
          }
      },
      device_watches{.roots = storage_roots_, .stamps = stall_stamps_.get()});
    stall_judge_ = std::make_unique<runtime::production::stall_judge>(
      *stall_stamps_,
      storage_stall_judge,
      fatal_action::stalled,
      fatal_action_.get());
    if (auto started = stall_judge_->start(); !started) {
        throw std::system_error(
          make_error_code(started.error().code()),
          "the storage stall judge cannot start");
    }
}

shard_budgets
production_storage_context::cut_budgets(const shard_budget_limits& limits) {
    return cut_shard_budgets(
      manager_cut(environment->resource_manager()), limits);
}

resource::workload_handle
production_storage_context::workload(resource::workload_class of) {
    return environment->resource_manager().acquire_workload(of);
}

seastar::smp_service_group
production_storage_context::service_group(resource::service_lane of) {
    return environment->resource_manager().service_group(of);
}

seastar::future<> application_state::start_journal() {
    stop_signal_->abort_source().check();
    if (configuration_->storage.devices.empty()) {
        log::broker().info("startup stage=journal state=skipped");
        co_return;
    }
    co_await lifecycle_->start_step(
      "journal",
      [this] { return run_journal(); },
      [this] { return close_journal(); });
    log::broker().info(
      "startup stage=journal state=ready shards={}",
      seastar::this_smp_shard_count());
}

seastar::future<> application_state::start_storage() {
    stop_signal_->abort_source().check();
    if (configuration_->storage.devices.empty() || mode_) {
        log::broker().info(
          "startup stage=storage state=skipped devices={}",
          configuration_->storage.devices.size());
        co_return;
    }
    co_await lifecycle_->start_step(
      "storage",
      [this] { return run_storage(); },
      [this] { return stop_storage(); });
    log::broker().info(
      "startup stage=storage state=ready shards={} devices={}",
      seastar::this_smp_shard_count(),
      store_devices_.size());
}

namespace {

// Logs a failure of the step that its end will not name: one of the stop's own
// making says nothing, and a shard logged its own refusal.
void tell_unsaid(const std::exception_ptr& failure) {
    try {
        std::rethrow_exception(failure);
    } catch (const seastar::abort_requested_exception&) {
    } catch (const storage_start_refused&) {
    } catch (...) {
        log::broker().error(
          "storage start failed before the stop: {}", failure_text(failure));
    }
}

// Asks every shard's storage owner to abort once the owners are made and the
// step has not ended. A request before they are made is seen by the step, which
// checks the latch before it does anything with them.
seastar::future<> forward_storage_stop(
  stop_latch& latch,
  runtime::sharded_service<production_storage_shard>& owners) {
    if (co_await latch.asked()) co_await owners.request_abort();
}

// One event through a shard's own sink, on that shard, in the maintenance
// class; one that cannot be recorded is logged as `what`.
void emit_from(
  runtime::production::environment& here,
  observability::event_kind kind,
  observability::event_severity severity,
  std::span<const observability::event_field> fields,
  std::string_view what) noexcept {
    const auto not_recorded =
      [what](const runtime::operation_error& error) noexcept {
          try {
              log::broker().warn(
                "{} event not recorded: {}", what, error_text(error));
          } catch (...) {
          }
      };
    const auto request = observability::event_request::make(
      observability::event_request_context{
        .kind = kind,
        .severity = severity,
        .monotonic = runtime::production::environment::monotonic_clock::now(),
        .wall = runtime::production::environment::wall_clock::now(),
        .workload = resource::workload_class::maintenance,
      },
      fields);
    if (!request) {
        not_recorded(request.error());
        return;
    }
    try {
        if (auto emitted = here.event_sink().emit(*request); !emitted)
            not_recorded(emitted.error());
    } catch (...) {
        // The environment has stopped; what the event tells is unaffected.
    }
}

} // namespace

seastar::future<> application_state::make_storage_owners() {
    const auto shards = seastar::this_smp_shard_count();
    storage_ = std::make_unique<storage_parts>();
    auto& parts = *storage_;
    parts.contexts.assign(shards, production_storage_context{});
    co_await environments_->invoke_on_all(
      [](
        runtime::production::environment& environment,
        storage_context_slots slots) {
          (*slots.slots)[seastar::this_shard_id()] = production_storage_context{
            .environment = &environment, .owner = slots.owner};
      },
      storage_context_slots{
        .slots = &parts.contexts, .owner = storage_directories_.get()});
    std::vector<storage::local_device_spec> specs;
    specs.reserve(store_devices_.size());
    for (const auto& device : store_devices_) {
        specs.push_back(device.spec);
    }
    auto setup = std::make_unique<production_storage_setup>(
      std::move(specs), *fatal_action_, *stall_stamps_);
    setup->contexts.reserve(shards);
    for (auto& context : parts.contexts) {
        setup->contexts.push_back(&context);
    }
    setup->stages.assign(shards, nullptr);
    setup->owners.assign(shards, runtime::owner_shard{});
    for (std::size_t i = 0; i < store_devices_.size(); ++i) {
        const auto& device = store_devices_[i];
        setup->probes.push_back(device.probe);
        setup->configured[i] = device.configured;
    }
    setup->configured_count = static_cast<std::uint32_t>(
      configuration_->storage.devices.size());
    setup->unread = store_unread_;
    setup->configuration = storage_plan_->asked;
    setup->journal = storage_plan_->journal;
    setup->topic_defaults = default_topic_policy();
    setup->producer_expiration = runtime::duration_of(
      std::chrono::milliseconds{
        configuration_->metadata.producer_expiration_ms});
    setup->decisions = [contexts = &parts.contexts](
                         raft::log_index at,
                         const metadata::decision& what) noexcept {
        const auto event = event_of(at, what);
        emit_from(
          *(*contexts)[seastar::this_shard_id()].environment,
          observability::event_kind::metadata_decision,
          event.severity,
          event.fields(),
          "metadata decision");
    };
    setup->commands = [contexts = &parts.contexts](
                        const metadata::applied_command& what) noexcept {
        const auto event = event_of(what);
        emit_from(
          *(*contexts)[seastar::this_shard_id()].environment,
          observability::event_kind::metadata_command,
          event.severity,
          event.fields(),
          "metadata command");
    };
    setup->limits = storage_plan_->limits;
    setup->shared = storage_plan_->shared;
    setup->period = storage_stall_judge.period;
    // Valid on every shard until admin stops, after storage. An operator
    // command starts no admin, and neither its journals nor any engine.
    if (!mode_) {
        setup->readiness = [reporter = admin_server_->reporter()](
                             readiness_reason reason,
                             bool held,
                             readiness_devices devices) noexcept {
            reporter(reason, held, devices);
        };
    }
    setup->view = device_view_of(
      *setup,
      [this](
        std::uint32_t device,
        device_event_state state,
        device_event_reason reason) noexcept {
          emit_device_state_changed(device, state, reason);
      },
      runtime::duration_of(readiness_restore_delay));
    parts.setup = std::move(setup);
    parts.owners
      = std::make_unique<runtime::sharded_service<production_storage_shard>>(
        seastar::default_smp_service_group());
}

seastar::future<> application_state::run_journal() {
    co_await make_storage_owners();
    co_await over_storage_owners([this](this auto) -> seastar::future<> {
        auto& owners = *storage_->owners;
        const auto& setup = *storage_->setup;
        if (!mode_) {
            co_await start_every_metadata(owners, setup);
            co_return;
        }
        const auto made = co_await make_every_metadata(
          owners, setup, [this](const unmade_journals& missing) {
              return check_journal_room(missing);
          });
        // The store is whole once its journals are.
        mode_report_.insert(
          mode_report_.begin(),
          store_was_made_ && made == 0 ? "store already initialized"
                                       : "store initialized");
    });
}

seastar::future<> application_state::run_storage() {
    co_await over_storage_owners([this] {
        return start_every_engine(*storage_->owners, *storage_->setup);
    });
}

seastar::future<> application_state::over_storage_owners(
  seastar::noncopyable_function<seastar::future<>()> work) {
    auto& parts = *storage_;
    stop_latch latch;
    latch.watch(stop_signal_->abort_source());
    auto forwarding = forward_storage_stop(latch, *parts.owners);
    std::exception_ptr failure;
    try {
        const production_storage_setup* shared = parts.setup.get();
        if (
          parts.owners->state()
          == runtime::sharded_service_state::constructed) {
            co_await parts.owners->start(shared);
        }
        latch.made = true;
        if (latch.requested) {
            throw seastar::abort_requested_exception{};
        }
        co_await work();
    } catch (...) {
        failure = std::current_exception();
    }
    latch.finish();
    co_await std::move(forwarding);
    // A start a stop request ended is no failure of the start, but what failed
    // before the request ended it is told here or nowhere.
    if (latch.requested) {
        if (failure) tell_unsaid(failure);
        throw seastar::abort_requested_exception{};
    }
    if (!failure) co_return;
    // The first shard's verdict to come, which stopped the others' starts:
    // damage leaves the marker naming its place and ends with status 13,
    // deleting nothing; what no restart frees ends with status 6.
    try {
        std::rethrow_exception(failure);
    } catch (const storage_start_refused& refused) {
        switch (answered(refused.verdict(), purpose()).action) {
        case start_action::damage:
            end_damaged(
              to_string(refused.verdict().reason),
              refused.what(),
              "the restart's verdict, which a second reading gives again");
        case start_action::not_configured:
            if (const auto& metadata = refused.metadata())
                storage_refusal_ = std::make_unique<storage_refusal>(
                  storage_refusal{
                    .refusal = state_refusal(
                      *storage_plan_, metadata->held, metadata->most),
                    .configured = storage_plan_->asked,
                    .journal = storage_plan_->journal,
                    .memory = storage_plan_->memory,
                    .soft_limit = open_file_soft_limit(),
                    .descriptors = storage_plan_->descriptors,
                    .state_held = metadata->held});
            throw configuration_error(
              std::string{
                mode_ ? "the store was not initialized: "
                      : "the storage start was refused: "}
              + refused.what());
        default:
            throw;
        }
    }
}

seastar::future<> application_state::start_space() {
    stop_signal_->abort_source().check();
    if (!storage_ || !storage_->owners || mode_) {
        log::broker().info("startup stage=space state=skipped");
        co_return;
    }
    co_await lifecycle_->start_step(
      "space", [this] { return run_space(); }, [this] { return stop_space(); });
    log::broker().info(
      "startup stage=space state=ready pools={}",
      storage_->setup->pool_paths.size());
}

seastar::future<> application_state::run_space() {
    // A stale share stops every creation on every shard, as a missed lease
    // would: the sampler's passes, and the asks and hands they send, run in
    // the consensus-critical class.
    auto& parts = *storage_;
    parts.space_workload.emplace(
      environments_->local().resource_manager().acquire_workload(
        resource::workload_class::consensus_critical));
    parts.space
      = std::make_unique<storage_sampling<production_storage_context>>(
        parts.setup.get(),
        parts.space_workload->scheduling_group(),
        parts.space_workload->smp_service_group(),
        storage_space_sampler);
    co_await parts.space->start();
    // The storage entries begin once every shard's start returned and the
    // first sample was taken, so nothing a shard does for itself counts as
    // the start's progress.
    co_await parts.owners->invoke_on_all(
      [](production_storage_shard& shard) { shard.watch_devices(); });
}

seastar::future<> application_state::stop_space() {
    std::exception_ptr failure;
    if (storage_ && storage_->space) {
        try {
            co_await storage_->space->stop();
        } catch (...) {
            failure = std::current_exception();
        }
        storage_->space.reset();
    }
    if (storage_) {
        storage_->space_workload.reset();
    }
    if (failure) {
        std::rethrow_exception(failure);
    }
}

seastar::future<> application_state::stop_storage() {
    if (!storage_ || !storage_->owners) {
        co_return;
    }
    co_await storage_->owners->invoke_on_all(
      [](production_storage_shard& shard) { return shard.stop_engine(); });
}

seastar::future<> application_state::close_journal() {
    std::exception_ptr failure;
    if (storage_ && storage_->owners) {
        try {
            co_await storage_->owners->stop();
        } catch (...) {
            failure = std::current_exception();
        }
        storage_->owners.reset();
    }
    storage_.reset();
    if (failure) {
        std::rethrow_exception(failure);
    }
}

void application_state::emit_event(
  observability::event_kind kind,
  observability::event_severity severity,
  std::span<const observability::event_field> fields,
  std::string_view what) noexcept {
    try {
        emit_from(environments_->local(), kind, severity, fields, what);
    } catch (...) {
        // The environment has stopped; what the event tells is unaffected.
    }
}

namespace {

// One of the event schema's own texts; an empty field, which no event takes,
// for one the schema does not have.
observability::event_field text_field(
  observability::event_field_key key,
  observability::event_public_text text) noexcept {
    const auto made = observability::event_text::make(text);
    if (!made) {
        return {};
    }
    return {
      .key = key, .value = observability::event_field_value::from_text(*made)};
}

} // namespace

void application_state::emit_readiness_changed(
  bool ready, readiness_reasons reasons) noexcept {
    using observability::event_field_key;
    using observability::event_public_text;
    const std::array fields{
      text_field(
        event_field_key::state,
        ready ? event_public_text::state_ready
              : event_public_text::state_not_ready),
      observability::event_field{
        .key = event_field_key::reasons,
        .value = observability::event_field_value::from_unsigned(reasons)},
    };
    emit_event(
      observability::event_kind::readiness_changed,
      ready ? observability::event_severity::info
            : observability::event_severity::warning,
      fields,
      "readiness");
}

void application_state::emit_device_state_changed(
  std::uint32_t device,
  device_event_state state,
  device_event_reason reason) noexcept {
    using observability::event_field_key;
    std::array<observability::event_field, 3> fields{
      text_field(event_field_key::state, device_state_text(state)),
      observability::event_field{
        .key = event_field_key::device,
        .value = observability::event_field_value::from_unsigned(device)},
      observability::event_field{}};
    std::size_t count = 2;
    if (const auto text = device_reason_text(reason)) {
        fields[count++] = text_field(event_field_key::reason, *text);
    }
    emit_event(
      observability::event_kind::device_state_changed,
      state == device_event_state::in_service
        ? observability::event_severity::info
        : observability::event_severity::warning,
      std::span<const observability::event_field>{fields.data(), count},
      "device state");
}

seastar::future<> application_state::start_services() {
    return start_services_with([](std::size_t) noexcept {});
}

seastar::future<> application_state::start_services(
  const seastar::app_template::seastar_options& runtime_options) {
    return start_services_with([](std::size_t) noexcept {}, &runtime_options);
}

void application_state::freeze_startup_policy(
  const seastar::app_template::seastar_options& runtime_options,
  const resource::resource_config& resources) {
    if (!configuration_ || !configuration_identity_ || startup_policy_) {
        throw std::logic_error(
          "startup policy requires one loaded configuration");
    }
    // Owned here; the rendered values borrow them.
    auto mapped = mapped_values(
      *configuration_, storage_engine_configuration());
    std::ranges::move(
      default_policy_values(default_topic_policy()),
      std::back_inserter(mapped));
    std::vector<config::config_value> storage;
    storage.reserve(mapped.size());
    for (const auto& [name, value] : mapped) {
        storage.push_back(
          config::config_value{name, value, config::config_visibility::safe});
    }
    startup_policy_ = render_startup_policy(
      runtime_options,
      *configuration_,
      *configuration_identity_,
      resources,
      seastar::this_smp_shard_count(),
      seastar::engine().get_backend_name(),
      storage);
    log::broker().info("startup policy {}", *startup_policy_);
    if (!admin_is_loopback(configuration_->admin_address)) {
        const std::array address{config::config_value{
          "address",
          configuration_->admin_address,
          config::config_visibility::safe}};
        log::broker().warn(
          "admin API is exposed without authentication or TLS when the "
          "configured non-loopback listener starts: {} port={}",
          config::render_config(address),
          configuration_->admin_port);
    }
}

std::optional<operator_mode>
selected_operator_mode(const boost::program_options::variables_map& options) {
    if (!given(options, "initialize-store")) {
        return std::nullopt;
    }
    operator_mode mode;
    if (given(options, "cluster-id")) {
        mode.cluster_id
          = parse_cluster_id(options["cluster-id"].as<std::string>()).value();
    }
    if (given(options, "add-device")) {
        mode.add_device = options["add-device"].as<std::string>();
    }
    return mode;
}

int application_state::execute(
  const boost::program_options::variables_map& options,
  const seastar::app_template::seastar_options& runtime_options) {
    capture_or_assert_owner();
    int exit_code = KWAQUE_EXIT_FAILURE;
    startup_started_at_ = std::chrono::steady_clock::now();
    try {
        mode_ = selected_operator_mode(options);
        initialize_stop_signal();
        load_configuration(options).get();
        stop_signal_->abort_source().check();
        validate_broker_profile(*configuration_);
        construct_services();
        start_services(runtime_options).get();
        if (mode_) {
            // The outcome alone on standard output; the log is on standard
            // error.
            for (const auto& line : mode_report_) {
                std::cout << line << '\n';
            }
            std::cout << std::flush;
            shutdown().get();
            if (!std::cout) {
                log::broker().error("operator command output was not written");
                return KWAQUE_EXIT_FAILURE;
            }
            return KWAQUE_EXIT_SUCCESS;
        }
        // READY=1 follows the start's end, not readiness: a reason held now
        // keeps the readiness endpoint unready and clears with no restart.
        start_report_->ready().get();
        stop_signal_->wait().get();
        log::broker().info("shutdown requested");
        shutdown().get();
        log::broker().info("shutdown complete");
        return KWAQUE_EXIT_SUCCESS;
    } catch (const seastar::abort_requested_exception&) {
        log::broker().info("startup interrupted; rolling back");
        // An interrupted command did not do what it was asked: a script
        // that runs the broker after it must not go on.
        if (!fully_started_ && !shutdown_failed_ && !mode_) {
            exit_code = KWAQUE_EXIT_SUCCESS;
        }
    } catch (const configuration_error& error) {
        log::broker().error("broker failure: {}", error.what());
        exit_code = KWAQUE_EXIT_NOT_CONFIGURED;
    } catch (const pid_file_locked& error) {
        log::broker().error("broker failure: {}", error.what());
        exit_code = KWAQUE_EXIT_DATA_DIRECTORY_IN_USE;
    } catch (const crash_loop_limit_reached& error) {
        log::broker().error("broker failure: {}", error.what());
        exit_code = KWAQUE_EXIT_CRASH_LOOP;
    } catch (const store_damaged& error) {
        log::broker().error("broker failure: {}", error.what());
        exit_code = KWAQUE_EXIT_STORE_DAMAGED;
    } catch (const std::exception& error) {
        log::broker().error("broker failure: {}", error.what());
    } catch (...) {
        log::broker().error("broker failure: unknown exception");
    }

    try {
        shutdown().get();
    } catch (const std::exception& error) {
        log::broker().error("broker shutdown failure: {}", error.what());
        exit_code = KWAQUE_EXIT_FAILURE;
    } catch (...) {
        log::broker().error("broker shutdown failure: unknown exception");
        exit_code = KWAQUE_EXIT_FAILURE;
    }
    return exit_code;
}

} // namespace kwaque::broker::detail
