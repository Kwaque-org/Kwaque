#pragma once

#include "src/admin/admin_server.h"
#include "src/base/readiness.h"
#include "src/broker/crash_limiter.h"
#include "src/broker/crash_recorder.h"
#include "src/broker/damage_marker.h"
#include "src/broker/device_states.h"
#include "src/broker/fatal_action.h"
#include "src/broker/host_checks.h"
#include "src/broker/pid_file.h"
#include "src/broker/service_lifecycle.h"
#include "src/broker/start_report.h"
#include "src/broker/startup_policy.h"
#include "src/broker/storage_directories.h"
#include "src/broker/store_judgement.h"
#include "src/codec/cooperative.h"
#include "src/config/bootstrap_config.h"
#include "src/model/identity.h"
#include "src/model/topic_policy.h"
#include "src/observability/event.h"
#include "src/observability/event_identity.h"
#include "src/resource/resource_config.h"
#include "src/resource/resource_manager.h"
#include "src/resource/resource_registry.h"
#include "src/resource/workload_class.h"
#include "src/runtime/abort_subscription.h"
#include "src/runtime/cross_shard.h"
#include "src/runtime/file.h"
#include "src/runtime/production/environment.h"
#include "src/runtime/production/stall_judge.h"
#include "src/runtime/shard_affinity.h"
#include "src/runtime/sharded_service.h"
#include "src/runtime/stall_watch.h"
#include "src/runtime/stop_signal.h"
#include "src/storage/idle_probe.h"
#include "src/storage/local_store_bootstrap.h"
#include "src/storage/local_store_config.h"
#include "src/storage/workload_budget.h"

#include <seastar/core/abort_source.hh>
#include <seastar/core/app-template.hh>
#include <seastar/core/coroutine.hh>
#include <seastar/core/future.hh>
#include <seastar/core/iostream.hh>
#include <seastar/core/shared_future.hh>
#include <seastar/core/temporary_buffer.hh>
#include <seastar/util/noncopyable_function.hh>
#include <seastar/util/optimized_optional.hh>

#include <boost/program_options/variables_map.hpp>

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <exception>
#include <expected>
#include <filesystem>
#include <memory>
#include <optional>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <system_error>
#include <type_traits>
#include <utility>
#include <vector>

namespace kwaque::storage {
struct engine_unread_device;
struct local_engine_config;
} // namespace kwaque::storage

namespace kwaque::broker {
struct storage_plan;
struct shard_budgets;
struct shard_budget_limits;
template<typename Context>
class storage_shard;
template<typename Context>
struct storage_stage_setup;
struct unmade_journals;
} // namespace kwaque::broker

namespace kwaque::broker::detail {

struct storage_refusal;

// What each shard watches its storage devices with: their roots in
// configuration order, and the application's stall stamps, whose rows are
// each one shard's and which the judge's thread reads. The table outlives
// every shard's file system.
struct device_watches final {
    std::vector<runtime::file_path> roots;
    runtime::stall_stamps* stamps{nullptr};
};

// A production shard's storage context: its environment's file system,
// timer, deadline wheel and resource manager, and the process's directory
// owner on the owner shard. Each shard's is written on that shard.
struct production_storage_context final {
    using file_system_type = runtime::production::environment::file_system_type;
    using owner_type = storage_directories;
    using clock_type = runtime::production::environment::monotonic_clock;
    using timer_type = runtime::production::environment::timer_type;
    using deadlines_type = runtime::production::environment::deadlines_type;
    using shard_set_type = runtime::production::environment::shard_set_type;
    using wall_clock_type = runtime::production::environment::wall_clock;
    using identity_entropy_type
      = runtime::production::environment::identity_entropy_type;

    runtime::production::environment* environment{nullptr};
    storage_directories* owner{nullptr};

    [[nodiscard]] file_system_type& file_system() {
        return environment->file_system();
    }
    [[nodiscard]] owner_type& ownership() { return *owner; }
    [[nodiscard]] timer_type& timer() { return environment->timer(); }
    [[nodiscard]] deadlines_type& deadlines() {
        return environment->deadlines();
    }
    [[nodiscard]] shard_set_type& shards() { return environment->shards(); }
    [[nodiscard]] identity_entropy_type& identity_entropy() {
        return environment->identity_entropy();
    }
    // The shard's budgets, cut from its own manager's classes.
    [[nodiscard]] shard_budgets cut_budgets(const shard_budget_limits& limits);
    [[nodiscard]] resource::workload_handle workload(resource::workload_class);
    [[nodiscard]] seastar::smp_service_group
      service_group(resource::service_lane);
};
using production_storage_shard = storage_shard<production_storage_context>;
using production_storage_setup
  = storage_stage_setup<production_storage_context>;
// The storage owners and what they share, of the journal step
// (application_storage.h).
struct storage_parts;

// The file operations one shard's file system has completed, which the start
// report sums over every shard.
struct completed_file_operations final {
    std::uint64_t count{0};
};

// A stop request seen while a step's work runs on every shard: latched by an
// allocation-free subscription, which wakes the step's forwarding fiber once,
// and that fiber asks each shard's work to end. The step watches before it
// starts the fiber and finishes once the work ended, then joins the fiber.
struct stop_latch final {
    bool requested{false};
    // The shards' work is made, and has not ended.
    bool made{false};
    bool done{false};
    bool woken{false};
    seastar::promise<> wake;
    seastar::optimized_optional<seastar::abort_source::subscription> watching;

    stop_latch() = default;
    stop_latch(const stop_latch&) = delete;
    stop_latch& operator=(const stop_latch&) = delete;

    void notify() noexcept {
        if (!woken) {
            woken = true;
            wake.set_value();
        }
    }
    // Latches a stop request on `abort` from here, one already made included.
    void watch(seastar::abort_source& abort) {
        watching = runtime::subscribe(abort, [this](const auto&) noexcept {
            requested = true;
            notify();
        });
        if (abort.abort_requested()) {
            requested = true;
            notify();
        }
    }
    // The work ended: a later request is not latched, and the fiber wakes.
    void finish() noexcept {
        done = true;
        watching = {};
        notify();
    }
    // The forwarding fiber's wait: whether to ask the work, made and not
    // ended, to end.
    [[nodiscard]] seastar::future<bool> asked() {
        co_await wake.get_future();
        co_return requested && made && !done;
    }
};

// Where each shard writes its storage context: the table the owner shard
// made, and the directory owner every shard's engine shares.
struct storage_context_slots final {
    std::vector<production_storage_context>* slots{nullptr};
    storage_directories* owner{nullptr};
};

// An operator command run instead of a broker: a reduced start under the
// broker's locks, then its outcome printed and the process ends.
// Its one command is --initialize-store.
struct operator_mode final {
    // --cluster-id.
    std::optional<model::cluster_id> cluster_id;
    // --add-device, as given.
    std::optional<std::filesystem::path> add_device;
};

// One device of the store the store step opened.
struct opened_store_device final {
    storage::local_device_spec spec;
    // Its index in the configured order.
    std::uint32_t configured;
    // Shard 0's idle probe of it; none where its probe file was not kept.
    std::optional<storage::idle_probe_spec> probe;
};
// A configured device through that step.
struct store_step_device;

// The mode the options name, or nothing for a broker. The configuration
// reader has refused every other combination.
[[nodiscard]] std::optional<operator_mode>
selected_operator_mode(const boost::program_options::variables_map& options);

struct loaded_bootstrap_configuration final {
    config::bootstrap_config settings;
    configuration_identity identity;
};

using loaded_configuration_result
  = std::expected<loaded_bootstrap_configuration, config::config_error>;

[[nodiscard]] seastar::future<seastar::temporary_buffer<char>>
read_configuration_bytes(
  seastar::input_stream<char>& input, seastar::abort_source& abort_source);
[[nodiscard]] loaded_configuration_result
decode_configuration_snapshot(std::string_view contents);

[[nodiscard]] constexpr byte_count
reduce_minimum_shard_memory(byte_count current, byte_count observed) noexcept {
    return observed < current ? observed : current;
}

[[nodiscard]] resource::resource_config
broker_resource_config(byte_count minimum_shard_memory);

[[nodiscard]] runtime::result<observability::event_sink_identity>
production_event_identity(std::uint64_t run_nonce) noexcept;

class application_test_access;

class application_state final {
public:
    application_state();
    ~application_state();

    application_state(const application_state&) = delete;
    application_state& operator=(const application_state&) = delete;
    application_state(application_state&&) = delete;
    application_state& operator=(application_state&&) = delete;

    int execute(
      const boost::program_options::variables_map& options,
      const seastar::app_template::seastar_options& runtime_options);

    void initialize_stop_signal(bool install_signal_handlers = true);
    [[nodiscard]] seastar::future<>
    load_configuration(const boost::program_options::variables_map& options);
    void construct_services(bool install_signal_handlers = true);
    [[nodiscard]] seastar::future<> start_services();
    [[nodiscard]] seastar::future<> start_services(
      const seastar::app_template::seastar_options& runtime_options);
    [[nodiscard]] seastar::future<> request_service_abort();
    [[nodiscard]] seastar::future<> shutdown();

    [[nodiscard]] bool services_constructed() const noexcept;
    [[nodiscard]] bool runtime_started() const;
    [[nodiscard]] const service_lifecycle* lifecycle() const noexcept;

private:
    friend class application_test_access;

    void capture_or_assert_owner();
    void assert_owner() const;
    [[nodiscard]] seastar::future<byte_count> observe_minimum_shard_memory();
    // Refuses with status 6, before the memory is observed, an I/O queue whose
    // mount point label is longer than its metrics label holds
    // (metric_io_queue_mountpoint_bytes).
    void check_io_queue_labels() const;
    [[nodiscard]] seastar::future<> start_data_directory();
    [[nodiscard]] seastar::future<> start_pid_file();
    // Refuses with store_damaged while the data directory holds the damage
    // marker: after the PID-file lock, so no other broker writes it meanwhile,
    // and before crash tracking, so a refused start is not counted.
    void check_damage_marker() const;
    [[nodiscard]] seastar::future<> start_crash_tracking();
    [[nodiscard]] seastar::future<>
    shutdown_with(service_lifecycle::action readiness_notification);
    [[nodiscard]] seastar::future<>
    shutdown_after_start(service_lifecycle::action readiness_notification);
    [[nodiscard]] seastar::future<>
    shutdown_once(service_lifecycle::action readiness_notification);
    [[nodiscard]] seastar::future<>
    start_resource_registry(resource::resource_config configuration);
    [[nodiscard]] seastar::future<> start_environments();
    // The shard's storage budget plan, cut from the classes of each shard's
    // resource manager; a plan that cannot hold refuses the start as a
    // configuration error, which names the least open-file soft limit at
    // which it holds when it is short of handles. No plan is made with no
    // storage device configured.
    [[nodiscard]] seastar::future<> plan_storage();
    // The error of a start whose plan was refused for its bytes or tasks,
    // naming the least shard memory whose plan holds. A process runs one
    // resource registry and a shard one manager, so it is searched once the
    // start's are stopped, with a registry and manager made only to price it,
    // both stopped before it returns. It passes the start's checkpoint
    // floor_search_checkpoint once its manager runs.
    [[nodiscard]] seastar::future<std::string> describe_storage_refusal(
      seastar::noncopyable_function<void(std::size_t)> checkpoint);
    [[nodiscard]] seastar::future<> start_admin(byte_count memory_reservation);
    // Readiness follows the start's last step, so a broker is not ready
    // while its store is opening; the admin listener answers liveness from
    // its own step.
    [[nodiscard]] seastar::future<> mark_started();
    // The stall judge, before the first store file opens: every shard watches
    // each configured device root's write-side operations in configuration
    // order, device i's stamp stall_stamps_.at(shard, i), and the judge ends
    // the process through the fatal action's stall end. Its rollback stops
    // the judge after every later step's, so after the last store file closes.
    // Skipped with no storage device configured.
    [[nodiscard]] seastar::future<> start_stall_judge();
    // start_stall_judge's start action, run by the lifecycle step.
    [[nodiscard]] seastar::future<> watch_storage_devices();
    // What the command line and the configuration say of the storage devices,
    // before anything is made, read or locked: each root made absolute, none
    // inside another, and --add-device's one of them. Refused with status 6.
    void resolve_storage_devices();
    // What the store step is for: a broker's start, or the command.
    [[nodiscard]] store_purpose purpose() const noexcept;
    // The store step, once, on this shard: every device's directory locked
    // by its configured path, the deployment probe on each, every identity
    // read as found and judged together, then the store opened must_exist
    // (a broker), or initialized (--initialize-store). A device that fails at
    // any of these calls is judged with the others (judge_store_failures()):
    // a start goes on without a data device while another is left. The locks
    // are held until the step's rollback, after every later step's. Skipped
    // with no storage device configured.
    [[nodiscard]] seastar::future<> start_store();
    // start_store's rollback: the kept probe files, then the locks.
    [[nodiscard]] seastar::future<> close_store();
    // The step's work, and its parts in order (application_store.cc).
    [[nodiscard]] seastar::future<> open_store();
    [[nodiscard]] seastar::future<std::vector<store_step_device>>
    find_store_devices();
    [[nodiscard]] seastar::future<>
    lock_store_devices(std::span<store_step_device> devices);
    [[nodiscard]] seastar::future<>
    probe_store_devices(std::span<store_step_device> devices);
    [[nodiscard]] seastar::future<> read_store_identities(
      std::span<store_step_device> devices,
      storage::workload_budget& budget,
      codec::cooperative_work& work);
    [[nodiscard]] seastar::future<> open_store_devices(
      std::span<store_step_device> devices,
      store_judgement judgement,
      storage::workload_budget& budget,
      codec::cooperative_work& work);
    // Acts on a judgement: returns when it proceeds, the devices it sets aside
    // logged; otherwise throws what the process ends with, or ends it.
    void settle_store(
      const store_judgement& judgement, std::span<store_step_device> devices);
    // The end of a start that found damage: the marker written, what it could
    // not write logged, and store_damaged thrown, which ends with status 13
    // whatever the marker came to.
    [[noreturn]] void end_damaged(
      std::string_view what, std::string_view where, std::string_view error);
    // The metadata journals, once the store is open: one storage owner a
    // shard, each made in turn (which refuses its configuration before any
    // store opens), then every shard's journal read at once, and only once
    // each is judged every shard goes on from its own. An initialization makes
    // those that are missing instead, and serves none. A stop request during
    // the step reaches every shard, and the step raises the abort. Its rollback
    // closes the journals, after the engines and before the locks are let go.
    // Skipped with no storage device configured.
    [[nodiscard]] seastar::future<> start_journal();
    [[nodiscard]] seastar::future<> run_journal();
    [[nodiscard]] seastar::future<> close_journal();
    // Makes the storage owners' setup, none of them started.
    [[nodiscard]] seastar::future<> make_storage_owners();
    // Runs `work` over the storage owners, which a stop request asks to abort
    // once they are made, which the first call does. The first shard's verdict
    // ends the start as it says.
    [[nodiscard]] seastar::future<> over_storage_owners(
      seastar::noncopyable_function<seastar::future<>()> work);
    // The engines, once every shard's metadata serves: every shard's started at
    // once. Each shard's failures are acted on by the storage actions; the
    // devices any start set aside reach every shard before the step returns.
    // Skipped with no storage device configured, and by an operator command.
    [[nodiscard]] seastar::future<> start_storage();
    [[nodiscard]] seastar::future<> run_storage();
    [[nodiscard]] seastar::future<> stop_storage();
    // Before a store's first start fills the WAL, and before an
    // initialization writes anything: refused with status 6 when the control
    // device cannot hold the WAL's files and control reserves of its shards
    // with no WAL head yet, and the metadata journals an initialization makes,
    // above the space kept free (first_start_ceiling()), naming the device and
    // both byte counts. A later start never is. `opened` names each spec's
    // device; `missing` is of the journals that are to be made beside.
    [[nodiscard]] seastar::future<> check_wal_ceiling(
      std::span<store_step_device> devices,
      std::span<const std::size_t> opened,
      std::span<const storage::local_device_spec> specs,
      const unmade_journals& missing);
    // The same for the journals alone that a store already made still lacks.
    [[nodiscard]] seastar::future<>
    check_journal_room(const unmade_journals& missing);
    // Refuses a device at `path` with `space` that cannot hold them.
    void require_first_start_room(
      const std::string& path,
      const runtime::file_system_space& space,
      storage::storage_alignment alignment,
      const unmade_journals& missing) const;
    // The space sampler, once the engines are ready: its first sample is
    // taken before the step returns, and it stops before the engines do.
    // Skipped with no storage device configured, and by an operator command.
    [[nodiscard]] seastar::future<> start_space();
    [[nodiscard]] seastar::future<> run_space();
    [[nodiscard]] seastar::future<> stop_space();
    // The storage engine's configuration the loaded one asks for, derived at
    // its first use and refused with status 6.
    [[nodiscard]] const storage::local_engine_config&
    storage_engine_configuration();
    // What a topic takes where its creator names nothing, the same way.
    [[nodiscard]] const model::topic_policy& default_topic_policy();
    // Emits one event through shard 0's sink, in the maintenance class; one
    // that cannot be recorded is logged as `what`.
    void emit_event(
      observability::event_kind kind,
      observability::event_severity severity,
      std::span<const observability::event_field> fields,
      std::string_view what) noexcept;
    // Recorded as a state-change event on shard 0.
    void emit_readiness_changed(bool ready, readiness_reasons reasons) noexcept;
    // One device_state_changed event through shard 0's sink.
    void emit_device_state_changed(
      std::uint32_t device,
      device_event_state state,
      device_event_reason reason) noexcept;
    // The start's report to the service manager, from the first step after
    // admin: made, subscribed to the stop request (which ends its extensions
    // and sends STOPPING=1), and begun. A broker only.
    [[nodiscard]] seastar::future<> begin_start_report();
    // STATUS=<step> as a step after admin begins.
    void report_step(std::string_view name);
    // The file operations every shard's file system has completed.
    [[nodiscard]] seastar::future<std::uint64_t> completed_operations();
    [[nodiscard]] seastar::future<>
    check_host(const seastar::app_template::seastar_options* runtime_options);
    template<typename Checkpoint>
    [[nodiscard]] seastar::future<> start_services_with(
      Checkpoint checkpoint,
      const seastar::app_template::seastar_options* runtime_options = nullptr);
    void freeze_startup_policy(
      const seastar::app_template::seastar_options& runtime_options,
      const resource::resource_config& resources);

    // The start's checkpoints, passed in order: 0 to start_checkpoints - 1,
    // the named ones just before their step. A refused plan's search passes
    // floor_search_checkpoint after them.
    static constexpr std::size_t store_checkpoint{9};
    static constexpr std::size_t journal_checkpoint{10};
    static constexpr std::size_t storage_checkpoint{11};
    static constexpr std::size_t space_checkpoint{12};
    static constexpr std::size_t started_checkpoint{13};
    static constexpr std::size_t start_checkpoints{started_checkpoint + 1};
    static constexpr std::size_t floor_search_checkpoint{start_checkpoints};

    std::filesystem::path config_path_;
    std::optional<config::bootstrap_config> configuration_;
    std::optional<configuration_identity> configuration_identity_;
    std::optional<std::string> startup_policy_;
    // Every shard's budget plan, which the storage stage makes its engines
    // with, and its record.
    std::unique_ptr<storage_plan> storage_plan_;
    std::optional<std::string> storage_plan_record_;
    // A plan refused for its bytes or tasks, kept for the search of the least
    // shard memory whose plan holds once the start's services are stopped.
    std::unique_ptr<storage_refusal> storage_refusal_;
    // The host's physical memory as the host checks observed it: the most
    // that search tries.
    std::optional<std::uint64_t> physical_memory_;
    // Each configured device root as the host checks read it, in the
    // configuration's order; the store step's device specs carry these
    // identities and its locks compare them. Empty with no device configured.
    std::vector<device_root_observation> device_roots_;
    std::unique_ptr<runtime::stop_signal> stop_signal_;
    std::unique_ptr<service_lifecycle> lifecycle_;
    std::unique_ptr<pid_file> pid_file_;
    std::unique_ptr<crash_limiter> crash_limiter_;
    std::unique_ptr<crash_recorder> crash_recorder_;
    std::unique_ptr<admin::admin_server> admin_server_;
    std::unique_ptr<resource::resource_registry> resource_registry_;
    // Every shard's file flights store to these until their file systems are
    // destroyed with the environments, declared after them.
    std::unique_ptr<runtime::stall_stamps> stall_stamps_;
    // Holds the ending stamp. Made before the judge starts and destroyed after
    // the last caller stops: the judge, and the storage stage's failure
    // actions.
    std::unique_ptr<fatal_action> fatal_action_;
    std::unique_ptr<runtime::production::environment_owner> environments_;
    std::unique_ptr<runtime::production::stall_judge> stall_judge_;
    // The operator command this process runs, or nothing for a broker.
    std::optional<operator_mode> mode_;
    // Each configured storage device's root, absolute, in the configured
    // order, and the one --add-device names.
    std::vector<runtime::file_path> storage_roots_;
    std::optional<std::size_t> added_device_;
    // The directories this run made, outermost first: a run that did not
    // start, or a command that was refused, leaves none that is empty.
    std::vector<std::filesystem::path> made_directories_;
    std::unique_ptr<storage::local_engine_config> engine_configuration_;
    std::optional<model::topic_policy> default_topic_policy_;
    // Every storage device's lock, from the store step until its rollback;
    // the data directory's PID lock is borrowed.
    std::unique_ptr<storage_directories> storage_directories_;
    // The store the step opened, in configured order, which the engines start
    // on; and the devices it was opened without.
    std::vector<opened_store_device> store_devices_;
    // The shards whose store has no WAL head yet, and what their files hold.
    std::uint32_t headless_shards_{0};
    byte_count headless_held_;
    // Whether the store was whole before this start, and whether the control
    // device was found to have room for every shard's journal before anything
    // was made.
    bool store_was_made_{false};
    bool journals_have_room_{false};
    std::vector<storage::engine_unread_device> store_unread_;
    // Every probe file the step kept, removed by its rollback.
    std::vector<runtime::file_path> kept_probes_;
    // The storage owners' parts, from the journal step until its rollback.
    std::unique_ptr<storage_parts> storage_;
    // What an operator command prints when it ends.
    std::vector<std::string> mode_report_;
    // The start's report to the service manager, from the first step after
    // admin until the stop's early notification joins it, and its
    // subscription to the stop request (declared after it: released first).
    std::unique_ptr<start_report> start_report_;
    seastar::optimized_optional<seastar::abort_source::subscription>
      stop_reported_;
    std::chrono::steady_clock::time_point startup_started_at_{};
    std::optional<runtime::owner_shard> owner_;
    seastar::shared_promise<> start_finished_;
    seastar::shared_promise<> shutdown_finished_;
    bool install_signal_handlers_{true};
    bool start_attempted_{false};
    bool start_active_{false};
    bool fully_started_{false};
    bool shutdown_started_{false};
    bool shutdown_failed_{false};
    // The start was refused for what an operator must change, or ended by a
    // stop request: no crash, unless its stop fails.
    bool start_uncounted_{false};
};

template<typename Checkpoint>
seastar::future<> application_state::start_services_with(
  Checkpoint checkpoint,
  const seastar::app_template::seastar_options* runtime_options) {
    assert_owner();
    if (
      !configuration_ || !services_constructed() || start_attempted_
      || shutdown_started_) {
        throw std::logic_error(
          "configuration and services must be ready before startup");
    }
    start_attempted_ = true;
    start_active_ = true;

    std::exception_ptr startup_failure;
    try {
        stop_signal_->abort_source().check();
        resolve_storage_devices();
        check_io_queue_labels();
        const auto minimum_shard_memory
          = co_await observe_minimum_shard_memory();
        stop_signal_->abort_source().check();
        auto resources = [minimum_shard_memory] {
            try {
                return broker_resource_config(minimum_shard_memory);
            } catch (const std::system_error& error) {
                // Retrying without changing the memory cannot succeed.
                throw configuration_error(error.what());
            }
        }();
        const auto admin_memory = resources.admin_memory_reservation();
        // Refuses topic defaults that make no policy before anything is made.
        static_cast<void>(default_topic_policy());
        if (runtime_options != nullptr) {
            // The caller keeps native options alive until startup finishes.
            freeze_startup_policy(*runtime_options, resources);
        }
        // Stages before admin are short, so liveness is reachable soon after
        // start; a stage that grows with stored data, such as recovery, starts
        // after admin.
        // An operator command runs the same stages without crash tracking
        // or admin, so it never counts toward the crash-loop limit and never
        // reports liveness.
        checkpoint(0);
        co_await start_data_directory();
        checkpoint(1);
        co_await start_pid_file();
        checkpoint(2);
        check_damage_marker();
        if (!mode_) {
            co_await start_crash_tracking();
        }
        checkpoint(3);
        co_await check_host(runtime_options);
        checkpoint(4);
        co_await start_resource_registry(std::move(resources));
        checkpoint(5);
        co_await start_environments();
        checkpoint(6);
        co_await plan_storage();
        checkpoint(7);
        if (!mode_) {
            co_await start_admin(admin_memory);
            co_await begin_start_report();
        }
        checkpoint(8);
        report_step("stall_judge");
        co_await start_stall_judge();
        checkpoint(store_checkpoint);
        report_step("store");
        co_await start_store();
        checkpoint(journal_checkpoint);
        report_step("journal");
        co_await start_journal();
        checkpoint(storage_checkpoint);
        report_step("storage");
        co_await start_storage();
        checkpoint(space_checkpoint);
        report_step("space");
        co_await start_space();
        checkpoint(started_checkpoint);
        if (!mode_) {
            co_await mark_started();
        }
        stop_signal_->abort_source().check();
        fully_started_ = true;
    } catch (...) {
        startup_failure = std::current_exception();
    }
    start_active_ = false;
    start_finished_.set_value();

    if (startup_failure) {
        try {
            std::rethrow_exception(startup_failure);
        } catch (const seastar::abort_requested_exception&) {
            start_uncounted_ = true;
        } catch (const store_damaged&) {
            start_uncounted_ = true;
        } catch (const configuration_error&) {
            start_uncounted_ = true;
        } catch (...) {
            if (crash_recorder_) {
                crash_recorder_->record_startup_failure();
            }
        }
        try {
            co_await shutdown();
        } catch (...) {
        }
        if (storage_refusal_) {
            try {
                startup_failure = std::make_exception_ptr(configuration_error(
                  co_await describe_storage_refusal(
                    [&checkpoint](std::size_t point) { checkpoint(point); })));
            } catch (...) {
            }
        }
        std::rethrow_exception(startup_failure);
    }
}

} // namespace kwaque::broker::detail

// Its table is made for every shard's and the judge's thread, so the address
// it carries is the one value that crosses shards.
template<>
struct kwaque::runtime::enable_cross_shard_value<
  kwaque::broker::detail::device_watches> : std::true_type {};

// A count, made and read as a value.
template<>
struct kwaque::runtime::enable_cross_shard_value<
  kwaque::broker::detail::completed_file_operations> : std::true_type {};

// The owner shard's table of contexts, each slot written by its own shard,
// and the directory owner, which outlives every shard's engine.
template<>
struct kwaque::runtime::enable_cross_shard_value<
  kwaque::broker::detail::storage_context_slots> : std::true_type {};
