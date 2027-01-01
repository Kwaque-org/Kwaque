#pragma once

#include "src/base/invariant.h"
#include "src/base/logging.h"
#include "src/base/readiness.h"
#include "src/base/units.h"
#include "src/broker/device_states.h"
#include "src/broker/fatal_action.h"
#include "src/broker/metadata_event.h"
#include "src/broker/metadata_start.h"
#include "src/broker/reactor_headroom.h"
#include "src/broker/shard_metadata.h"
#include "src/broker/start_verdict.h"
#include "src/broker/storage_actions.h"
#include "src/broker/storage_plan.h"
#include "src/broker/storage_pressure.h"
#include "src/broker/topic_defaults.h"
#include "src/codec/cooperative.h"
#include "src/metadata/metrics.h"
#include "src/metadata/service.h"
#include "src/model/identity_mint.h"
#include "src/model/topic_policy.h"
#include "src/raft/journal_files.h"
#include "src/resource/resource_manager.h"
#include "src/resource/workload_class.h"
#include "src/runtime/cross_shard.h"
#include "src/runtime/deadline_wheel.h"
#include "src/runtime/deadlines.h"
#include "src/runtime/error.h"
#include "src/runtime/file.h"
#include "src/runtime/file_error.h"
#include "src/runtime/first_failure.h"
#include "src/runtime/shard_affinity.h"
#include "src/runtime/sharded_service.h"
#include "src/runtime/stall_watch.h"
#include "src/runtime/time.h"
#include "src/storage/device_placement.h"
#include "src/storage/idle_probe.h"
#include "src/storage/local_append.h"
#include "src/storage/local_engine.h"
#include "src/storage/local_metadata.h"
#include "src/storage/local_metadata_file.h"
#include "src/storage/local_paths.h"
#include "src/storage/local_store_config.h"
#include "src/storage/metrics.h"
#include "src/storage/segment_lifecycle.h"
#include "src/storage/space_sampler.h"

#include <seastar/core/abort_source.hh>
#include <seastar/core/condition-variable.hh>
#include <seastar/core/coroutine.hh>
#include <seastar/core/future.hh>
#include <seastar/core/memory.hh>
#include <seastar/core/shared_future.hh>
#include <seastar/core/smp.hh>
#include <seastar/core/when_all.hh>
#include <seastar/coroutine/as_future.hh>

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <concepts>
#include <cstddef>
#include <cstdint>
#include <exception>
#include <memory>
#include <optional>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <system_error>
#include <type_traits>
#include <utility>
#include <variant>
#include <vector>

namespace kwaque::broker {
// What one shard's storage stage is made of, on that shard: its file system,
// the process's directory owner, its timer and deadline wheel, its clocks and
// its source of identities, and its own budgets and workloads, of its resource
// manager.
template<typename Context>
concept storage_shard_context = requires(
  Context& context,
  typename Context::file_system_type& files,
  const shard_budget_limits& limits) {
    typename Context::file_system_type;
    typename Context::owner_type;
    typename Context::clock_type;
    typename Context::timer_type;
    typename Context::deadlines_type;
    typename Context::shard_set_type;
    requires runtime::wall_clock<typename Context::wall_clock_type>;
    requires model::object_id_entropy<typename Context::identity_entropy_type>;
    {
        context.file_system()
    } -> std::same_as<typename Context::file_system_type&>;
    { context.ownership() } -> std::same_as<typename Context::owner_type&>;
    { context.timer() } -> std::same_as<typename Context::timer_type&>;
    { context.deadlines() } -> std::same_as<typename Context::deadlines_type&>;
    { context.shards() } -> std::same_as<typename Context::shard_set_type&>;
    {
        context.identity_entropy()
    } -> std::same_as<typename Context::identity_entropy_type&>;
    { context.cut_budgets(limits) } -> std::same_as<shard_budgets>;
    {
        context.workload(resource::workload_class::consensus_critical)
    } -> std::same_as<resource::workload_handle>;
    // For as long as its caller has a workload of the metadata class.
    {
        context.service_group(resource::service_lane::metadata_step)
    } -> std::same_as<seastar::smp_service_group>;
    {
        files.descriptor_short_since()
    } noexcept -> std::same_as<std::optional<runtime::monotonic_time>>;
};

template<typename Context>
class storage_shard;

// The space sampler's pools of `specs`: one a filesystem holding a data or a
// control device, in the order of the lowest device identity on each, each
// read through that device's root.
inline void space_pools(
  std::span<const storage::local_device_spec> specs,
  std::vector<runtime::file_path>& paths,
  std::vector<std::uint64_t>& filesystems) {
    std::vector<const storage::local_device_spec*> ordered;
    ordered.reserve(specs.size());
    for (const auto& spec : specs)
        ordered.push_back(&spec);
    std::sort(ordered.begin(), ordered.end(), [](const auto* a, const auto* b) {
        return a->owner.device().canonical_less(b->owner.device());
    });
    paths.clear();
    filesystems.clear();
    for (const auto* spec : ordered) {
        if (
          std::find(
            filesystems.begin(), filesystems.end(), spec->directory.device)
          != filesystems.end())
            continue;
        filesystems.push_back(spec->directory.device);
        paths.push_back(spec->root);
    }
}

// What every shard's stage is made from. Made on the stage's owner shard
// before the stage starts and destroyed after it stops; nothing in it changes
// while the stage runs, but each shard's slots in `contexts`, `stages`,
// `unmade` and `owners`, which only that shard writes, and shard 0's view.
template<typename Context>
struct storage_stage_setup final {
    static_assert(storage_shard_context<Context>);

    // The store the store step opened, in the configured order without the
    // devices it set aside: its devices and the sampler's pools follow from
    // it. `fatal` and `stamps` outlive the stage.
    storage_stage_setup(
      std::vector<storage::local_device_spec> opened,
      fatal_action& ends,
      runtime::stall_stamps& watched)
      : specs(std::move(opened))
      , devices(storage_devices::of(specs))
      , fatal(ends)
      , stamps(watched) {
        space_pools(specs, pool_paths, pool_filesystems);
    }

    // Each shard's context, outliving the stage.
    std::vector<Context*> contexts;
    // Each device's once-gate: the first shard to set it aside, by one
    // exchange, logs it and carries it to every other shard. Written once on
    // the failure path; read by no proof.
    mutable std::array<std::atomic<bool>, storage::maximum_local_devices>
      aside_once{};
    // Each shard's stage while it is constructed: a carry from another shard
    // runs on the receiver's shard, so it finds it here or nothing. Each
    // shard writes its own slot.
    mutable std::vector<storage_shard<Context>*> stages;
    // Of each shard whose metadata read found no journal, what the files left
    // there hold; none of another. Written as its slot in `stages` is.
    mutable std::vector<std::optional<byte_count>> unmade;
    // What each shard's read of its metadata found, which decides with the
    // others' whether any shard goes on, and with what. Written the same way.
    mutable std::vector<metadata_read> read;
    // Each shard's metadata service while it serves, by which the others call
    // it. Written the same way.
    typename shard_metadata<
      typename Context::file_system_type,
      typename Context::shard_set_type>::service::peers services;
    // Of a topic whose creator names nothing; none, the standard one.
    std::optional<model::topic_policy> topic_defaults;
    // How long a producer is kept that is not used.
    runtime::monotonic_duration producer_expiration{
      runtime::duration_of(std::chrono::hours{24})};
    // Told on each shard of what its metadata decided; may be empty.
    decision_hook decisions;
    // And of the commands that changed a topic; may be empty.
    command_hook commands;
    // Each shard's owner token, which a carry to that shard is addressed by.
    // Written by its shard as its stage is made, before any engine starts;
    // read by the shard that carries.
    mutable std::vector<runtime::owner_shard> owners;
    const std::vector<storage::local_device_spec> specs;
    // The store's devices in `specs` order, nothing set aside.
    const storage_devices devices;
    // The space sampler's pools: each filesystem holding a store device, in
    // the order of the lowest device identity on each, with that device's
    // root to read it through (space_pools()).
    std::vector<runtime::file_path> pool_paths;
    std::vector<std::uint64_t> pool_filesystems;
    // What each shard's engine is made with, which fits it to the shard's
    // budgets as the budget plan did.
    std::optional<storage::local_engine_config> configuration;
    // What each shard's metadata journal is made with; none where the shards
    // hold no metadata.
    std::optional<raft::journal_config> journal;
    shard_budget_limits limits;
    // The bytes the start's lease shares with the appends and the readers.
    byte_count shared;
    // How many devices are configured, and each store device's index among
    // them: the fatal line's device, its stall stamp's column and its metric
    // series' label.
    std::uint32_t configured_count{0};
    std::array<std::uint32_t, storage::maximum_local_devices> configured{};
    // Ends the process for what the stage cannot serve past.
    fatal_action& fatal;
    // Every device's write-side stamps: what the stall judge's reading
    // publishes of each device, which placement reads, and each device set
    // aside, which the judge then leaves alone.
    runtime::stall_stamps& stamps;
    // Shard 0's idle probes, in `specs` order: none for a device not probed.
    std::vector<std::optional<storage::idle_probe_spec>> probes;
    // The storage entry's period, and how long a descriptor shortage lasts
    // before it ends the process.
    std::chrono::nanoseconds period{storage_stall_judge.period};
    std::chrono::nanoseconds descriptor_window{descriptor_shortage_window};
    // Holds and releases each shard's readiness reasons; empty where no
    // readiness is composed.
    readiness_hook readiness;
    // The devices the store was opened without, each named by its configured
    // index.
    std::vector<storage::engine_unread_device> unread;
    // Shard 0's view of the devices across the broker: made and destroyed on
    // shard 0, and given to its stage and to the space sampler.
    std::unique_ptr<broker_device_view> view;
};

// Shard 0's view of the store `setup` opened: each device by its configured
// index, its root and its filesystem, the devices the store was opened
// without, and the sampler's pools; its events told through `events`, a
// better state after `delay`.
template<typename Context>
[[nodiscard]] std::unique_ptr<broker_device_view> device_view_of(
  const storage_stage_setup<Context>& setup,
  device_event_sink events,
  runtime::monotonic_duration delay) {
    std::vector<broker_device_view::device> devices;
    devices.reserve(setup.specs.size());
    for (std::size_t i = 0; i != setup.specs.size(); ++i)
        devices.push_back(
          {.configured = setup.configured[i],
           .root = setup.specs[i].root,
           .filesystem = setup.specs[i].directory.device});
    std::vector<broker_device_view::unread> unread;
    unread.reserve(setup.unread.size());
    for (const auto& device : setup.unread)
        unread.push_back(
          {.configured = device.index,
           .cause = storage::device_verdict_of(device.why).cause});
    return std::make_unique<broker_device_view>(
      seastar::this_smp_shard_count(),
      devices,
      unread,
      setup.pool_filesystems,
      std::move(events),
      delay);
}

// What the space sampler asks a shard, what the shard answers, and the shares
// it hands it: the setup's address is their one shared part.
template<typename Context>
struct space_ask final {
    const storage_stage_setup<Context>* setup{nullptr};
};
struct space_answer final {
    storage::space_sampler::owed_bytes owed{};
    // What the shard's devices sink last told of each store device.
    told_devices told{};
};
template<typename Context>
struct space_hand final {
    const storage_stage_setup<Context>* setup{nullptr};
    storage::space_sampler::pool_shares shares{};
};

// A device one shard set aside, carried to another shard: the setup, which
// is made before every stage and destroyed after every stage stopped (each
// stop joins the carries it sent), and the device's ordinal and cause.
template<typename Context>
struct device_carry final {
    const storage_stage_setup<Context>* setup{nullptr};
    std::size_t ordinal{0};
    storage::device_failure cause{storage::device_failure::none};
};

// A shard whose storage could not be made: the start step fails with it.
class storage_start_failed final : public std::runtime_error {
public:
    using std::runtime_error::runtime_error;
};

// A start its shard's verdict refused (storage_start_action()): damage, which
// the start step ends with the marker and status 13; a refusal no restart
// frees (status 6); or a failed start (status 1). Its text names the place.
class storage_start_refused final : public std::runtime_error {
public:
    storage_start_refused(
      start_verdict verdict,
      const std::string& text,
      std::optional<metadata_memory> metadata = std::nullopt)
      : std::runtime_error(text)
      , verdict_(verdict)
      , metadata_(metadata) {}

    [[nodiscard]] start_verdict verdict() const noexcept { return verdict_; }
    // Where it was refused for what a shard's metadata holds in memory.
    [[nodiscard]] const std::optional<metadata_memory>&
    metadata() const noexcept {
        return metadata_;
    }

private:
    start_verdict verdict_;
    std::optional<metadata_memory> metadata_;
};

// One shard's storage: its metadata, its engine, the actions on what both
// report, and the storage entry that feeds the device table each period.
// Composed in a runtime::sharded_service: start() makes the engine, which
// refuses its configuration before any store opens; read_metadata() and, once
// every shard's returned, serve_metadata() start the metadata; start_engine(),
// run on every shard at once, starts the engine; watch_devices(), once every
// shard's start returned, begins the entry. The engines stop first, and then
// the metadata.
template<typename Context>
class storage_shard final : public runtime::shard_affine {
    static_assert(storage_shard_context<Context>);

public:
    using file_system_type = typename Context::file_system_type;
    using owner_type = typename Context::owner_type;
    using clock_type = typename Context::clock_type;
    using engine_type
      = storage::local_engine<file_system_type, owner_type, clock_type>;
    using metadata_type
      = shard_metadata<file_system_type, typename Context::shard_set_type>;

    explicit storage_shard(const storage_stage_setup<Context>* setup)
      : setup_(setup)
      , shard_(seastar::this_shard_id())
      , context_(setup->contexts.at(shard_))
      , specs_(setup->specs)
      , devices_(setup->devices) {
        // The slots are this shard's; the vectors were sized before any
        // shard was made.
        setup_->stages.at(shard_) = this;
        setup_->owners.at(shard_) = owner();
    }
    ~storage_shard() {
        assert_current();
        static_cast<void>(period_.cancel());
        setup_->stages.at(shard_) = nullptr;
    }
    storage_shard(const storage_shard&) = delete;
    storage_shard& operator=(const storage_shard&) = delete;
    storage_shard(storage_shard&&) = delete;
    storage_shard& operator=(storage_shard&&) = delete;

    // Cuts the shard's budgets and makes its engine. Opens nothing.
    seastar::future<> start() {
        assert_current();
        budgets_ = context_->cut_budgets(setup_->limits);
        // The store has one device that holds every shard's control record
        // and WAL; one whose identity does not count this shard holds none
        // of its records.
        const auto control = std::find_if(
          specs_.begin(), specs_.end(), [this](const auto& spec) {
              return spec.controls() && spec.shard_owner(shard_);
          });
        if (control == specs_.end())
            throw storage_start_failed(
              "no configured device holds shard " + std::to_string(shard_)
              + "'s control record");
        control_ = static_cast<std::size_t>(control - specs_.begin());
        control_latch_ = seastar::make_lw_shared<storage::device_latch>();
        auto made = engine_type::make(
          typename engine_type::providers{
            .files = context_->file_system(),
            .ownership = context_->ownership(),
            .devices = std::span<const storage::local_device_spec>{specs_},
            .control = *control,
            .unread = setup_->unread,
            .shard = shard_,
            .appends = *budgets_.appends,
            .readers = *budgets_.readers,
            .metadata = *budgets_.metadata,
            .maintenance = *budgets_.maintenance,
            .recovery = *budgets_.lease,
            .shared = setup_->shared,
            .control_latch = control_latch_},
          *setup_->configuration);
        if (!made)
            throw storage_start_failed(
              "shard " + std::to_string(shard_)
              + "'s storage engine refused its configuration: "
              + error_text(made.error()));
        engine_ = std::move(*made);
        // Registered before the start, whose remaining entries it shows.
        register_metrics();
        if (setup_->journal) make_metadata(*control);
        co_return;
    }

    // Reads the shard's metadata journal and changes nothing. There is none
    // where an initialization did not end: a start is refused for that, and
    // that initialization, when it is run again (`making`), is told of it in
    // the setup.
    seastar::future<> read_metadata(bool making) {
        assert_current();
        if (stopping_) throw seastar::abort_requested_exception{};
        auto refused = co_await metadata_->read();
        if (making && metadata_->unmade())
            setup_->unmade.at(shard_) = metadata_->left_by_unmade();
        else if (refused)
            refuse(*refused, making);
        if (!making) setup_->read.at(shard_) = metadata_->found();
    }
    // Makes the shard's metadata journal if the read found none.
    seastar::future<> create_metadata() {
        assert_current();
        if (stopping_) throw seastar::abort_requested_exception{};
        if (!metadata_->unmade()) co_return;
        if (auto refused = co_await metadata_->create()) refuse(*refused, true);
    }
    // Goes on from the journal, once every shard's was read and judged.
    seastar::future<> serve_metadata() {
        assert_current();
        if (stopping_) throw seastar::abort_requested_exception{};
        if (auto refused = co_await metadata_->serve(setup_->read))
            refuse(*refused, false);
        metadata_metrics_.emplace(
          [this]() noexcept { return metadata_->metrics(); },
          [this]() noexcept { return metadata_->waiting(); });
        metadata_metrics_->start();
    }

    // Once every shard's serves: takes what clients ask of the metadata.
    void open_metadata() {
        assert_current();
        if (stopping_) throw seastar::abort_requested_exception{};
        metadata_->open();
    }

    // The early notice of a stop: a start not begun is not begun, one under
    // way ends at its next step, admission closes and the entry's periods
    // end.
    void request_abort() noexcept {
        assert_current();
        stopping_ = true;
        if (engine_) engine_->stop_admission();
        if (metadata_) metadata_->request_abort();
        static_cast<void>(period_.cancel());
        wake_.signal();
    }

    // Stops what is left of the shard's storage: the engine, if it was not
    // stopped yet, and then the metadata, which what stops before it may still
    // write to. The first failure is raised.
    seastar::future<> stop() {
        std::exception_ptr failure;
        try {
            co_await stop_engine();
        } catch (...) {
            failure = std::current_exception();
        }
        metadata_metrics_.reset();
        if (metadata_) {
            try {
                const auto closed = co_await metadata_->close();
                if (!closed && !failure)
                    failure = std::make_exception_ptr(
                      std::system_error(
                        make_error_code(closed.error().code()),
                        "shard " + std::to_string(shard_)
                          + "'s metadata journal did not close cleanly"));
                else if (closed)
                    log::broker().info(
                      "metadata_journal_closed shard={}", shard_);
            } catch (...) {
                if (!failure) failure = std::current_exception();
            }
            metadata_.reset();
        }
        if (failure) std::rethrow_exception(failure);
    }

    // Stops the shard's engine: the storage entry, then the engine, whose
    // failure is raised, then the carries this shard sent and its probes.
    seastar::future<> stop_engine() {
        assert_current();
        stopping_ = true;
        static_cast<void>(period_.cancel());
        wake_.signal();
        // Nothing is read or told once the stop begins.
        metrics_.reset();
        if (pressure_) pressure_->stop();
        // What the entry's periods started ends before the engine stops: a
        // write held on a stuck device holds the stop, which the service
        // manager's stop timeout bounds.
        if (entry_) {
            auto joined = co_await seastar::coroutine::as_future(
              std::move(*entry_));
            joined.ignore_ready_future();
            entry_.reset();
        }
        std::exception_ptr failure;
        if (engine_) {
            try {
                const auto stopped = co_await engine_->stop();
                if (!stopped)
                    failure = std::make_exception_ptr(
                      std::system_error(
                        make_error_code(stopped.error().code()),
                        "shard " + std::to_string(shard_)
                          + "'s storage engine did not stop cleanly"));
            } catch (...) {
                failure = std::current_exception();
            }
        }
        co_await carries_delivered();
        for (auto& slot : probes_)
            if (slot.probe) try {
                    co_await close_probe(slot);
                } catch (...) {
                    // Its frame was refused: the file is still open, and its
                    // owner's end says so.
                }
        probes_.clear();
        engine_.reset();
        pressure_.reset();
        if (failure) std::rethrow_exception(failure);
    }

    // Starts the shard's engine with an empty restart catalog and cut floor
    // 0, its sinks this stage's. Returns once the shard is ready, its start's
    // lease released and every device its start set aside carried to every
    // other shard; a device another shard carried meanwhile is applied here.
    seastar::future<> start_engine() {
        assert_current();
        if (stopping_) throw seastar::abort_requested_exception{};
        typename engine_type::sinks told;
        told.failures =
          [this](const storage::local_storage_failure& report) noexcept {
              failed(report);
          };
        told.devices = [this](const storage::device_report& report) noexcept {
            device_changed(report);
        };
        pressure_.emplace(
          &setup_->readiness,
          runtime::deadlines_handle{context_->deadlines()},
          shard_,
          static_cast<readiness_devices>(1U << setup_->configured[control_]));
        told.pressure =
          [this](const storage::local_retention_pressure& held) noexcept {
              if (pressure_)
                  pressure_->ceiling(
                    held,
                    held.device ? configured_of(*held.device) : std::nullopt);
          };
        told.places =
          [this](const storage::sealed_places_pressure& held) noexcept {
              if (pressure_) pressure_->places(held);
          };
        // The devices the store was opened without are its events, once.
        if (shard_ == 0 && setup_->view) setup_->view->tell_unread();
        const auto began = std::chrono::steady_clock::now();
        auto report = co_await engine_->start(
          context_->timer(),
          context_->deadlines(),
          std::span<const storage::recovery_catalog_entry>{},
          std::move(told),
          0);
        const auto took = std::chrono::steady_clock::now() - began;
        co_await carries_delivered();
        for (std::uint32_t i = 0; i != report.aside_count; ++i)
            if (const auto& aside = report.asides[i]; aside.unread)
                unread_[*aside.unread] = aside.device;
        log_start(report, took);
        if (auto released = release_start_lease(*budgets_.lease); !released)
            throw std::system_error(
              make_error_code(released.error().code()),
              "a shard's start lease was not empty");
        if (stopping_) throw seastar::abort_requested_exception{};
        const auto verdict = storage_start_action(report);
        // A stop request's abort was raised above; any other verdict but
        // serve refuses the start.
        if (verdict.action != start_action::serve) refuse(report, verdict);
        for (std::size_t i = 0; i != devices_.count; ++i)
            if (pending_[i]) apply(i, *pending_[i]);
    }

    // Begins the storage entry, once every shard's start returned and the
    // first space sample was taken: nothing a shard does for itself runs
    // beside another shard's start, so the start's report counts only the
    // start's own work. Each period, on the shard's deadline wheel and while
    // the engine is ready: each data device's stall to the device table, the
    // descriptor clock against its window, and on shard 0 the idle probes.
    // Throws what an allocation throws; a stop asked already begins nothing.
    void watch_devices() {
        assert_current();
        if (stopping_ || entry_) return;
        if (shard_ == 0) probes_.resize(setup_->probes.size());
        deadlines_.emplace(context_->deadlines());
        period_.stage = this;
        entry_.emplace(watch());
        if (!arm_period()) due_ = true;
        wake_.signal();
    }

    // The shard's metadata, where it has any.
    [[nodiscard]] metadata_type* metadata() noexcept {
        assert_current();
        return metadata_ ? &*metadata_ : nullptr;
    }
    // The shard's engine, once made.
    [[nodiscard]] engine_type* engine() noexcept {
        assert_current();
        return engine_.get();
    }
    [[nodiscard]] const storage::device_latch_ptr&
    control_latch() const noexcept {
        assert_current();
        return control_latch_;
    }
    // The first failure of the shard's metadata journal, as the journal tells
    // it: the end of the process, but for what its own stop ends.
    void journal_failed(const runtime::first_failure& why) noexcept {
        failed({storage::local_storage_path::journal, std::nullopt, why});
    }
    // Whether its stop was asked for: its start, if it runs, ends at its next
    // step.
    [[nodiscard]] bool stopping() const noexcept {
        assert_current();
        return stopping_;
    }
    // What this shard knows of the store's devices.
    [[nodiscard]] const storage_devices& devices() const noexcept {
        assert_current();
        return devices_;
    }

    // A device another shard set aside: kept here, and applied to the engine
    // once it is ready. The last data device ends the process here too, as
    // two shards may each set aside one of the last two.
    void
    told_failed(std::size_t ordinal, storage::device_failure cause) noexcept {
        assert_current();
        if (ordinal >= devices_.count) return;
        auto& device = devices_.devices[ordinal];
        if (device.aside) return;
        const auto verdict = device_set_aside_action(device.id, devices_);
        device.aside = true;
        // An end writes its own line, not an event.
        if (verdict.action == storage_action::end_device)
            end(
              fatal_cause::device,
              verdict.reason,
              ordinal,
              nullptr,
              storage::device_failure_error(cause));
        note_aside(ordinal, cause);
        apply(ordinal, cause);
    }

    // The space sampler's question: what this shard owes on each pool, and
    // what its devices sink last told of each device, with the devices its
    // table finds stalled now.
    [[nodiscard]] space_answer space_owed() noexcept {
        assert_current();
        space_answer answer;
        answer.told = told_;
        if (engine_) {
            answer.owed = engine_->space_owed(
              std::span<const std::uint64_t>{setup_->pool_filesystems});
            // What the next snapshot of the shard's metadata may take: no
            // segment is promised that room.
            if (metadata_) {
                const auto pool = std::ranges::find(
                                    setup_->pool_filesystems,
                                    specs_[control_].directory.device)
                                  - setup_->pool_filesystems.begin();
                auto& sum = answer.owed[static_cast<std::size_t>(pool)];
                sum = sum.checked_add(metadata_->owed()).value_or(sum);
            }
            if (const auto* placement = engine_->placement()) {
                const auto now = clock_type::now();
                for (std::size_t i = 0; i != devices_.count; ++i)
                    if (
                      placement->state(devices_.devices[i].id, now)
                      == storage::device_state::stalled)
                        answer.told.flags[i] |= told_bit(told_flag::stalled);
            }
        }
        return answer;
    }
    // Its shares, a pool each.
    void
    space_handed(const storage::space_sampler::pool_shares& shares) noexcept {
        assert_current();
        if (engine_)
            engine_->space_sampled(
              std::span<const storage::device_pool_share>{
                shares.data(),
                std::min(shares.size(), setup_->pool_filesystems.size())});
    }

private:
    // One idle probe of shard 0's: its file once made, and the step a period
    // started, which a later period looks at.
    struct probe_slot final {
        std::optional<storage::idle_probe> probe;
        std::optional<seastar::future<>> step;
        // Its last step failed for something that fails no device: told once
        // until a step succeeds.
        bool failing{false};
    };
    // The entry's next period on the shard's deadline wheel.
    struct period_entry final : runtime::wheel_entry {
        period_entry() noexcept
          : wheel_entry(&ended) {}
        period_entry(const period_entry&) = delete;
        period_entry& operator=(const period_entry&) = delete;
        period_entry(period_entry&&) = delete;
        period_entry& operator=(period_entry&&) = delete;
        ~period_entry() = default;

        static void ended(runtime::wheel_entry& entry) noexcept {
            auto& stage = *static_cast<period_entry&>(entry).stage;
            stage.due_ = true;
            stage.wake_.signal();
        }

        storage_shard* stage{nullptr};
    };

    void make_metadata(const storage::local_device_spec& control) {
        const auto paths = storage::local_paths::make(control.root).value();
        commits_.emplace(
          context_->workload(resource::workload_class::consensus_critical));
        runs_.emplace(context_->workload(resource::workload_class::metadata));
        metadata_.emplace(
          typename metadata_type::providers{
            .files = &context_->file_system(),
            .root = control.root,
            .directory = paths.journal(shard_).value(),
            .owner = control.shard_owner(shard_).value(),
            .shards = control.identity.shard_count,
            .maximum_batch = setup_->configuration->maximum_batch_bytes,
            .config = *setup_->journal,
            .budget = budgets_.journal.get(),
            .state = budgets_.state.get(),
            .low_on_memory =
              []() noexcept {
                  const auto now = seastar::memory::stats();
                  return now.free_memory()
                         < reactor_headroom(byte_count{now.total_memory()})
                             .value();
              },
            .latch = control_latch_,
            .commits = commits_->scheduling_group(),
            .deadlines = runtime::deadlines_handle{context_->deadlines()},
            .wall_clock =
              []() noexcept { return Context::wall_clock_type::now(); },
            .entropy =
              [this](std::span<std::uint8_t, 16> into) noexcept {
                  context_->identity_entropy().fill(into);
              },
            .started_before =
              [this](codec::cooperative_work& work) {
                  return names_a_wal(work);
              },
            .failed =
              [this](const runtime::first_failure& why) noexcept {
                  journal_failed(why);
              },
            .decided =
              [this](
                raft::log_index at, const metadata::decision& what) noexcept {
                  if (setup_->decisions) setup_->decisions(at, what);
              },
            .commanded =
              [this](const metadata::applied_command& what) noexcept {
                  if (setup_->commands) setup_->commands(what);
              },
            .producer_expiration = setup_->producer_expiration,
            // None appends to a stream yet.
            .producers_used = {},
            .readiness = &setup_->readiness,
            .control = static_cast<readiness_devices>(
              1U << setup_->configured[control_]),
            .calls = &context_->shards(),
            .others = &setup_->services,
            .groups = metadata_groups(),
            .runs = runs_->scheduling_group(),
            .topic_defaults = setup_->topic_defaults.value_or(
              model::topic_policy::make(model::standard_topic_policy).value()),
            .empty_segment_takes = empty_segment_room{*setup_->configuration}});
    }
    [[nodiscard]] metadata::service_groups metadata_groups() {
        using resource::service_lane;
        const auto shards = context_->shards().count();
        const auto lane = [shards](service_lane of) {
            return metadata::units_a_pair(
              resource::service_lane_requests(of), shards);
        };
        return {
          .growth = context_->service_group(service_lane::metadata_growth),
          .requests = runs_->smp_service_group(),
          .step_growth = context_->service_group(
            service_lane::metadata_step_growth),
          .steps = context_->service_group(service_lane::metadata_step),
          .installs = context_->service_group(service_lane::metadata_install),
          .units = {
            .growth = lane(service_lane::metadata_growth),
            .requests = metadata::units_a_pair(
              resource::descriptor_for(resource::workload_class::metadata)
                .max_nonlocal_requests,
              shards),
            .step_growth = lane(service_lane::metadata_step_growth),
            .steps = lane(service_lane::metadata_step),
            .installs = lane(service_lane::metadata_install)}};
    }
    // Whether an engine ever started on the shard's store: its control record
    // names the head of a WAL from then on.
    seastar::future<runtime::result<bool>>
    names_a_wal(codec::cooperative_work& work) {
        const auto& control = specs_[control_];
        const auto paths = storage::local_paths::make(control.root).value();
        const auto record = co_await storage::load_local_control(
          context_->file_system(),
          control,
          shard_,
          paths.control(shard_).value(),
          *budgets_.metadata,
          setup_->configuration->metadata,
          work);
        if (!record) co_return runtime::failure(record.error());
        co_return std::get<storage::local_shard_control>(
          record->value.payload())
          .wal_head.has_value();
    }

    // The engine's failures sink: one action for the report. One of the shard's
    // logs is its control device's.
    void failed(const storage::local_storage_failure& report) noexcept {
        assert_current();
        const auto verdict = storage_failure_action(
          report, devices_, stopping_);
        const auto error = storage::detail::recognized(report.failure);
        const auto ordinal = report.device ? devices_.find(*report.device)
                             : storage::is_shard_log(report.path)
                               ? std::optional{control_}
                               : std::nullopt;
        switch (verdict.action) {
        case storage_action::none:
            return;
        case storage_action::set_aside:
            if (report.device && error) set_aside(*report.device, *error);
            return;
        case storage_action::end_device:
            end(fatal_cause::device, verdict.reason, ordinal, &report, error);
        case storage_action::end_defect:
            end(fatal_cause::defect, verdict.reason, ordinal, &report, error);
        case storage_action::end_damage:
            end(fatal_cause::damage, verdict.reason, ordinal, &report, error);
        }
    }

    // The engine's devices sink: a device the device table failed, by any of
    // this shard's operations or its start, is set aside on every shard; low,
    // full and stale are kept as last told, for shard 0's view. Shard 0 judges
    // its own stale at once: its pool's samples stopped coming, which no
    // pass then carries.
    void device_changed(const storage::device_report& report) noexcept {
        assert_current();
        if (report.state == storage::device_state::failed)
            set_aside(
              report.device, storage::device_failure_error(report.cause));
        const auto ordinal = devices_.find(report.device);
        if (!ordinal) return;
        auto& flags = told_.flags[*ordinal];
        const auto mark = [&flags](told_flag flag, bool raised) {
            flags = static_cast<told_flags>(
              raised ? flags | told_bit(flag) : flags & ~told_bit(flag));
        };
        switch (report.state) {
        case storage::device_state::low:
            mark(told_flag::low, !report.cleared);
            break;
        case storage::device_state::full:
            mark(told_flag::full, !report.cleared);
            mark(told_flag::quota, !report.cleared && report.quota);
            break;
        case storage::device_state::stale:
            mark(told_flag::stale, !report.cleared);
            if (shard_ == 0 && setup_->view) {
                setup_->view->shard_told(0, told_);
                setup_->view->judge(clock_type::now());
            }
            break;
        default:
            break;
        }
    }

    // On shard 0, a device set aside reaches the broker's view: one event a
    // device a process, the store step's included.
    void
    note_aside(std::size_t ordinal, storage::device_failure cause) noexcept {
        if (shard_ == 0 && setup_->view)
            setup_->view->set_aside(ordinal, cause);
    }

    // The shard's storage metrics: its budgets' reservations, its append
    // owner's placements, its tail reads and its space; on shard 0 also the
    // broker-wide device families, which summing over shards would multiply.
    void register_metrics() {
        const std::array<const storage::workload_budget*, 5> budgets{
          budgets_.appends.get(),
          budgets_.readers.get(),
          budgets_.metadata.get(),
          budgets_.maintenance.get(),
          budgets_.lease.get()};
        storage::storage_metric_readers readers{
          .devices = setup_->configured_count,
          .placement =
            [this]() noexcept {
                auto* append = engine_ ? engine_->append() : nullptr;
                return append ? append->statistics()
                              : storage::local_append_statistics{};
            },
          .tail_reads = [this]() noexcept -> std::uint64_t {
              auto* table = engine_ ? engine_->table() : nullptr;
              return table ? table->tail_device_reads() : 0;
          },
          .share = [this](std::size_t index) noexcept { return share(index); },
          .space = [this]() noexcept { return space_values(); },
          .device_state = {},
          .device_reading = {},
          .sample_failures = {}};
        if (shard_ == 0 && setup_->view) {
            auto* view = setup_->view.get();
            readers.device_state = [view](std::size_t index) noexcept {
                return view->state(index);
            };
            readers.device_reading = [view](std::size_t index) noexcept {
                return view->reading(index);
            };
            readers.sample_failures = [view]() noexcept {
                return view->sample_failures();
            };
        }
        metrics_.emplace(budgets, std::move(readers));
        try {
            metrics_->start();
        } catch (...) {
            metrics_.reset();
            throw;
        }
    }
    // The shard's share of a configured data device: nothing for another.
    [[nodiscard]] std::uint64_t share(std::size_t index) const noexcept {
        const auto* placement = engine_ ? engine_->placement() : nullptr;
        if (placement == nullptr) return 0;
        for (std::size_t i = 0; i != devices_.count; ++i)
            if (setup_->configured[i] == index && devices_.devices[i].data)
                return placement->share(devices_.devices[i].id).value();
        return 0;
    }
    [[nodiscard]] storage::space_metric_values space_values() const noexcept {
        if (!engine_) return {};
        return {
          .shortfall = engine_->wal_shortfall().value(),
          .start_remaining = engine_->start_remaining(),
          .renames_refused = engine_->wal_renames_refused()};
    }
    // Keeps `cause` for the device in this shard's engine: its latch and its
    // device table, while the engine is ready or its stop still drains. One not
    // ready yet applies it once its start returns.
    void apply(std::size_t ordinal, storage::device_failure cause) noexcept {
        pending_[ordinal] = cause;
        if (!engine_) return;
        const auto applied = engine_->device_failed(
          devices_.devices[ordinal].id, storage::device_failure_error(cause));
        if (applied || applied.error().code() != errc::closed)
            pending_[ordinal].reset();
    }

    // A device that failed for `why` on this shard: set aside here and on
    // every other shard, or the end of the process when it holds the control
    // records or is the last data device in service.
    void set_aside(
      storage::device_store_id id,
      const runtime::operation_error& why) noexcept {
        const auto ordinal = devices_.find(id);
        if (!ordinal) return;
        const auto verdict = device_set_aside_action(id, devices_);
        switch (verdict.action) {
        case storage_action::none:
            return;
        case storage_action::set_aside:
            break;
        default:
            end(fatal_cause::device, verdict.reason, ordinal, nullptr, why);
        }
        const auto cause = storage::device_verdict_of(why).cause;
        devices_.devices[*ordinal].aside = true;
        note_aside(*ordinal, cause);
        // Another shard that set it aside first logs and carries it.
        if (setup_->aside_once[*ordinal].exchange(true)) return;
        // What is still held there waits for the device, not for an end.
        setup_->stamps.set_aside(setup_->configured[*ordinal]);
        log_set_aside(
          setup_->configured[*ordinal],
          specs_[*ordinal].root.value(),
          device_event_reason_of(cause),
          std::nullopt,
          shard_);
        carry(*ordinal, cause);
    }

    // One message to every other shard, under this stage's count of carries
    // in flight. Seastar makes each message in a critical allocation
    // section, so a failure there terminates the process.
    void carry(std::size_t ordinal, storage::device_failure cause) noexcept {
        for (const auto shard : seastar::this_smp_all_shards()) {
            if (shard == shard_) continue;
            ++carries_in_flight_;
            static_cast<void>(
              runtime::invoke_on_owner(
                setup_->owners[shard],
                seastar::default_smp_service_group(),
                [](device_carry<Context> carry) noexcept {
                    const auto here = seastar::this_shard_id();
                    if (auto* stage = carry.setup->stages[here])
                        stage->told_failed(carry.ordinal, carry.cause);
                },
                device_carry<Context>{
                  .setup = setup_, .ordinal = ordinal, .cause = cause})
                .then_wrapped([this](seastar::future<> sent) noexcept {
                    sent.ignore_ready_future();
                    carry_delivered();
                }));
        }
    }
    void carry_delivered() noexcept {
        if (--carries_in_flight_ == 0 && drained_) {
            drained_->set_value();
            drained_.reset();
        }
    }
    // Every waiter is told once the carries in flight are delivered.
    seastar::future<> carries_delivered() {
        if (carries_in_flight_ == 0) return seastar::make_ready_future<>();
        if (!drained_) drained_.emplace();
        return drained_->get_shared_future();
    }

    // Arms the next period: false when it is due already.
    bool arm_period() noexcept {
        const auto next = deadlines_->now().checked_add(
          runtime::duration_of(setup_->period));
        return !next
               || deadlines_->arm(
                    period_, *next, runtime::deadline_wheel::precision::exact)
                    != runtime::deadline_wheel::insertion::due;
    }
    // The storage entry's one task: a period each time one ends, waiting only
    // on its condition variable. Nothing a period starts is awaited by the
    // period, so a write held on a stuck device holds its own step alone, and
    // the stall judge reads it in the stamps as any write. Once the stop
    // begins, what the periods started is joined.
    seastar::future<> watch() {
        for (;;) {
            while (!due_ && !stopping_)
                co_await wake_.when();
            if (stopping_) break;
            due_ = false;
            if (!arm_period()) due_ = true;
            tick();
        }
        if (opening_) co_await std::move(*opening_);
        for (auto& slot : probes_)
            if (slot.step) co_await std::move(*slot.step);
    }
    // One period, with nothing awaited and nothing allocated but what a step
    // it starts takes.
    void tick() noexcept {
        if (!engine_ || engine_->state() != storage::engine_state::ready)
            return;
        // A device another shard holds an operation on is stalled here too:
        // the judge's reading of its column, by the judge's rule, at
        // placement's own threshold.
        if (auto* placement = engine_->placement())
            for (std::size_t i = 0; i != devices_.count; ++i) {
                if (!devices_.devices[i].data || devices_.devices[i].aside)
                    continue;
                placement->aged(
                  devices_.devices[i].id,
                  setup_->stamps.watched(setup_->configured[i]));
            }
        // While the clock is set, one open of the shard's own each period, so
        // a shard that opens nothing after a refusal is judged by an attempt
        // and not by its silence: a success clears the clock.
        auto& files = context_->file_system();
        if (opening_ && opening_->available()) opening_.reset();
        if (!opening_ && files.descriptor_short_since()) try {
                opening_.emplace(open_control_root());
            } catch (...) {
                // Its frame was refused: the next period tries again.
            }
        if (
          descriptor_shortage_persists(
            files.descriptor_short_since(),
            clock_type::now(),
            setup_->descriptor_window))
            end(
              fatal_cause::process,
              "descriptors",
              std::nullopt,
              nullptr,
              runtime::make_file_error(
                errc::resource_exhausted,
                runtime::file_failure_detail::descriptor_limit),
              true);
        for (std::size_t i = 0; i != probes_.size(); ++i) {
            auto& slot = probes_[i];
            if (slot.step) {
                // Held: its write is in its device's stamps.
                if (!slot.step->available()) continue;
                slot.step.reset();
            }
            if (!setup_->probes[i] || devices_.devices[i].aside) continue;
            if (storage::device_written(setup_->stamps, setup_->configured[i]))
                continue;
            try {
                slot.step.emplace(probe_step(i));
            } catch (...) {
                // Its frame was refused: the next period tries again.
            }
        }
    }
    // The shard's control device's root, opened and closed: its outcome is
    // in the descriptor clock.
    seastar::future<> open_control_root() {
        auto& files = context_->file_system();
        try {
            auto cursor = co_await files.open_directory(specs_[control_].root);
            if (cursor)
                static_cast<void>(
                  co_await seastar::coroutine::as_future(cursor->close()));
        } catch (...) {
            // What threw is no answer of the file system: nothing is told.
        }
    }
    // One step of device i's idle probe: made when it has none, which writes
    // its block, and its block overwritten otherwise. A failure that fails
    // the device is a write failure there, as any write's; any other closes
    // the probe, which a later period makes again.
    seastar::future<> probe_step(std::size_t i) {
        auto& slot = probes_[i];
        runtime::result<void> outcome{};
        try {
            if (slot.probe) {
                outcome = co_await slot.probe->touch();
            } else {
                const auto& spec = *setup_->probes[i];
                auto made = co_await storage::idle_probe::make(
                  context_->file_system(), spec.path, spec.block);
                if (made)
                    slot.probe.emplace(std::move(*made));
                else
                    outcome = runtime::failure(made.error());
            }
        } catch (...) {
            outcome = runtime::failure(
              storage::detail::recognized(std::current_exception())
                .value_or(
                  storage::detail::path_error(errc::invariant_violation)));
        }
        if (outcome) {
            if (std::exchange(slot.failing, false))
                log::broker().info(
                  "storage idle probe resumed device={}",
                  setup_->configured[i]);
            co_return;
        }
        // A file whose write failed is fenced: it is closed, and made again.
        if (slot.probe) try {
                co_await close_probe(slot);
            } catch (...) {
                // Its frame was refused: the probe stays, for a later close.
            }
        const auto& error = outcome.error();
        if (storage::fails_device(error)) {
            probe_failed_device(i, error);
            co_return;
        }
        if (!std::exchange(slot.failing, true))
            log::broker().warn(
              "storage idle probe failed device={} error={}",
              setup_->configured[i],
              error_text(error));
    }
    // A probe's write failed its device: the control device's ends the
    // process; a data device's is kept in this shard's latch and fails it in
    // the device table, which sets it aside on every shard.
    void probe_failed_device(
      std::size_t i, const runtime::operation_error& error) noexcept {
        const auto& device = devices_.devices[i];
        if (device.control || !engine_) {
            set_aside(device.id, error);
            return;
        }
        if (!engine_->device_failed(device.id, error))
            set_aside(device.id, error);
    }
    // Closes the slot's probe and drops it, whatever the close answers; one
    // whose close cannot even begin is kept, for a later close.
    seastar::future<> close_probe(probe_slot& slot) {
        std::optional<seastar::future<runtime::result<void>>> closing;
        try {
            closing.emplace(slot.probe->close());
        } catch (...) {
            co_return;
        }
        auto closed = co_await seastar::coroutine::as_future(
          std::move(*closing));
        closed.ignore_ready_future();
        slot.probe.reset();
    }

    // A start its verdict refuses: logged with its place, then the process
    // ends through the fatal action for a device or a defect, and otherwise
    // the step fails with the verdict for the owner shard to act on.
    [[noreturn]] void
    refuse(const storage::engine_start& report, const start_verdict& verdict) {
        const auto text = describe_start(
          report, verdict, shard_, specs_[control_].root.value());
        log::broker().error("storage start refused {}", text);
        refuse(verdict, text, storage::detail::recognized(report.failure));
    }
    // A command ends as any failure does: nothing restarts it, and it holds
    // nothing that a drain would touch.
    [[noreturn]] void refuse(const metadata_refusal& of, bool command) {
        log::broker().error("metadata start refused {}", of.text);
        if (command) throw storage_start_refused(of.verdict, of.text);
        refuse(of.verdict, of.text, of.error, control_);
    }
    [[noreturn]] void refuse(
      const start_verdict& verdict,
      const std::string& text,
      const std::optional<runtime::operation_error>& error,
      // Where the error is of one.
      std::optional<std::size_t> device = std::nullopt) {
        if (verdict.action == start_action::end_device)
            end(
              fatal_cause::device,
              to_string(verdict.reason),
              device,
              nullptr,
              error,
              verdict.reason == start_reason::descriptors);
        if (verdict.action == start_action::end_defect)
            end(
              fatal_cause::defect,
              to_string(verdict.reason),
              std::nullopt,
              nullptr,
              error);
        throw storage_start_refused(verdict, text);
    }

    // `cause` is `device` for every end with status 1 (end_cause()). The
    // open-file limits are named for a shortage of descriptors.
    [[noreturn]] void end(
      fatal_cause cause,
      std::string_view reason,
      std::optional<std::size_t> ordinal,
      const storage::local_storage_failure* report,
      std::optional<runtime::operation_error> error,
      bool open_files = false) noexcept {
        fatal_report ending;
        ending.cause = cause == fatal_cause::device ? end_cause(error) : cause;
        ending.reason = reason;
        ending.shard = shard_;
        if (ordinal) ending.device = setup_->configured[*ordinal];
        storage::local_segment_text segment;
        if (report != nullptr && report->segment) {
            segment = storage::to_text(
              {report->segment->segment(), report->segment->generation()});
            ending.segment = segment.view();
        }
        ending.error = error;
        if (open_files) ending.open_files = read_open_file_limits();
        setup_->fatal.end(ending);
    }

    static std::string_view state_text(storage::engine_state state) noexcept {
        switch (state) {
        case storage::engine_state::constructed:
            return "constructed";
        case storage::engine_state::starting:
            return "starting";
        case storage::engine_state::recovering:
            return "recovering";
        case storage::engine_state::ready:
            return "ready";
        case storage::engine_state::stopping:
            return "stopping";
        case storage::engine_state::stopped:
            return "stopped";
        }
        return "unknown";
    }
    // The configured index of one of the store's devices.
    [[nodiscard]] std::optional<std::uint32_t>
    configured_of(storage::device_store_id device) const noexcept {
        if (const auto ordinal = devices_.find(device))
            return setup_->configured[*ordinal];
        for (std::uint32_t i = 0; i != unread_.size(); ++i)
            if (unread_[i] == device) return i;
        return std::nullopt;
    }
    // One line a shard: its start's counts, the devices it set aside and its
    // duration.
    void log_start(
      const storage::engine_start& report,
      std::chrono::steady_clock::duration took) const {
        // The most the start held at once of the lease the plan cut for it.
        const auto lease = budgets_.lease->snapshot();
        log::broker().info(
          "engine_start shard={} state={} restarted={} recovered={} "
          "adoptable={} unplaced={} unheld={} resumed={} gone={} owed={} "
          "refused={} sealing={} executed={} kept={} unavailable={} "
          "retired={} unretired={} unresolved={} wal_files={} prepared={} "
          "conflicts={} segments={} wal_spares={} segment_spares={} "
          "wal_spares_unmade={} control_reserve_unmade={} "
          "materialized={} repaired={} candidates={} rewritten={} "
          "discarded={} uncertified_tails={} cut_floor={} devices_aside={} "
          "owed_prepared={} owed_removals={} lease_peak_bytes={} "
          "lease_peak_tasks={} lease_peak_handles={} duration_ms={}",
          shard_,
          state_text(report.state),
          report.restarted,
          report.recovered,
          report.adoptable,
          report.unplaced,
          report.unheld,
          report.resumed,
          report.gone,
          report.owed,
          report.refused,
          report.sealing,
          report.executed,
          report.kept,
          report.unavailable,
          report.retired,
          report.unretired,
          report.unresolved,
          report.wal_files,
          report.prepared,
          report.conflicts,
          report.segments,
          report.wal_spares,
          report.segment_spares,
          report.wal_spares_unmade,
          report.control_reserve_unmade,
          report.materialized,
          report.repaired,
          report.candidates,
          report.rewritten,
          report.discarded,
          report.uncertified_tails,
          report.cut_floor,
          report.aside_count,
          report.owed_prepared,
          report.owed_removals,
          lease.peak_bytes,
          lease.peak_tasks,
          lease.peak_handles,
          std::chrono::duration_cast<std::chrono::milliseconds>(took).count());
        for (std::uint32_t i = 0; i != report.aside_count; ++i) {
            const auto& aside = report.asides[i];
            const auto cause = device_words(device_event_reason_of(
              storage::device_verdict_of(aside.why).cause));
            if (const auto index = configured_of(aside.device))
                log::broker().warn(
                  "engine_start shard={} device_aside={} cause={} rows={}",
                  shard_,
                  *index,
                  cause,
                  aside.rows);
            else
                log::broker().warn(
                  "engine_start shard={} cause={} rows={}",
                  shard_,
                  cause,
                  aside.rows);
        }
    }

    const storage_stage_setup<Context>* setup_;
    std::uint32_t shard_;
    Context* context_;
    std::vector<storage::local_device_spec> specs_;
    // The ordinal of the device that holds the control records and the WAL.
    std::size_t control_{0};
    // What the shard's owners on the control device share, the engine's and the
    // metadata journal's.
    storage::device_latch_ptr control_latch_;
    // Whether the metadata journal was opened to serve.
    storage_devices devices_;
    // Declared before the engine, which is destroyed first.
    shard_budgets budgets_;
    std::optional<storage_pressure> pressure_;
    // The class whose group writes the metadata's commits.
    std::optional<resource::workload_handle> commits_;
    // The metadata class: its calls between shards, and who runs them.
    std::optional<resource::workload_handle> runs_;

    std::optional<metadata_type> metadata_;
    // Reads the metadata: destroyed before it.
    std::optional<metadata::shard_metrics> metadata_metrics_;
    std::unique_ptr<engine_type> engine_;
    // Reads the engine: destroyed before it.
    std::optional<storage::storage_metrics> metrics_;
    // What this shard's devices sink last told of each device.
    told_devices told_{};
    // By configured index: the identity of each device the store was opened
    // without, once the engine's start told it.
    std::array<
      std::optional<storage::device_store_id>,
      storage::maximum_local_devices>
      unread_{};
    // Devices another shard carried while this shard was not ready.
    std::array<
      std::optional<storage::device_failure>,
      storage::maximum_local_devices>
      pending_{};
    std::uint32_t carries_in_flight_{0};
    std::optional<seastar::shared_promise<>> drained_;
    // The storage entry: its fiber, its period, and what its periods started.
    std::optional<runtime::deadlines_handle> deadlines_;
    period_entry period_;
    seastar::condition_variable wake_;
    bool due_{false};
    std::optional<seastar::future<>> entry_;
    std::optional<seastar::future<>> opening_;
    std::vector<probe_slot> probes_;
    bool stopping_{false};
};

// Runs one step of a start on every shard at once, one invocation a shard, and
// returns once each has returned: a start grows with stored data, so shards
// started one after another would wait for each other's (sharded_service::start
// runs shard by shard). The first shard's step to fail stops every other at its
// next one, so no shard writes on behind a store whose start was refused; that
// first failure is the step's.
template<typename Context, typename Step>
[[nodiscard]] seastar::future<> on_every_shard(
  runtime::sharded_service<storage_shard<Context>>& owners,
  const storage_stage_setup<Context>& setup,
  Step step) {
    std::exception_ptr first;
    std::optional<seastar::future<>> stopping;
    std::vector<seastar::future<>> starts;
    starts.reserve(setup.owners.size());
    for (const auto& owner : setup.owners)
        starts.push_back(
          owners.invoke_on_owner(owner, step)
            .handle_exception(
              [&first, &stopping, &owners](std::exception_ptr failed) noexcept {
                  if (first) return;
                  first = std::move(failed);
                  try {
                      stopping.emplace(owners.request_abort());
                  } catch (...) {
                      // Its frame was refused: the others end on their own.
                  }
              }));
    co_await seastar::when_all(starts.begin(), starts.end());
    if (stopping) co_await std::move(*stopping);
    if (first) std::rethrow_exception(first);
}

template<typename Context>
[[nodiscard]] seastar::future<> start_every_engine(
  runtime::sharded_service<storage_shard<Context>>& owners,
  const storage_stage_setup<Context>& setup) {
    return on_every_shard(owners, setup, [](storage_shard<Context>& shard) {
        return shard.start_engine();
    });
}

// Reads every shard's metadata journal, and changes none.
template<typename Context>
[[nodiscard]] seastar::future<> read_every_metadata(
  runtime::sharded_service<storage_shard<Context>>& owners,
  const storage_stage_setup<Context>& setup) {
    setup.read.assign(setup.owners.size(), {});
    setup.services.at.assign(setup.owners.size(), nullptr);
    co_await on_every_shard(owners, setup, [](storage_shard<Context>& shard) {
        return shard.read_metadata(false);
    });
}

// Reads every shard's metadata journal; then every shard goes on from its own.
// A start is refused by any shard's before another's changed. For the memory
// that the metadata takes it is refused once all were read, by the shard that
// lacks the most, so that what it is told to have is enough for each.
template<typename Context>
[[nodiscard]] seastar::future<> start_every_metadata(
  runtime::sharded_service<storage_shard<Context>>& owners,
  const storage_stage_setup<Context>& setup) {
    co_await read_every_metadata(owners, setup);
    if (const auto shard = fullest_that_does_not_fit(setup.read)) {
        const auto& memory = setup.read[*shard].memory;
        const auto text = metadata_memory_text(*shard, memory);
        log::broker().error("metadata start refused {}", text);
        throw storage_start_refused(
          {start_action::not_configured, start_reason::budget}, text, memory);
    }
    co_await on_every_shard(owners, setup, [](storage_shard<Context>& shard) {
        return shard.serve_metadata();
    });
    co_await on_every_shard(owners, setup, [](storage_shard<Context>& shard) {
        shard.open_metadata();
    });
}

// Makes the metadata journal of every shard that has none, and leaves the
// others as they are, all of them read before any is made. `check` is asked
// before that whether what is missing may be made, and throws if not. What was
// made is read back from the device before it is answered for. Answers how many
// were.
template<typename Context, typename Check>
[[nodiscard]] seastar::future<std::uint32_t> make_every_metadata(
  runtime::sharded_service<storage_shard<Context>>& owners,
  const storage_stage_setup<Context>& setup,
  Check check) {
    setup.unmade.assign(setup.owners.size(), std::nullopt);
    co_await on_every_shard(owners, setup, [](storage_shard<Context>& shard) {
        return shard.read_metadata(true);
    });
    unmade_journals missing;
    for (const auto& left : setup.unmade) {
        if (!left) continue;
        ++missing.shards;
        missing.held = missing.held.checked_add(*left).value_or(missing.held);
    }
    if (missing.shards == 0) co_return 0;
    co_await check(missing);
    co_await on_every_shard(owners, setup, [](storage_shard<Context>& shard) {
        return shard.create_metadata();
    });
    co_await read_every_metadata(owners, setup);
    co_return missing.shards;
}

} // namespace kwaque::broker

template<typename Context>
struct kwaque::runtime::enable_cross_shard_value<
  kwaque::broker::space_ask<Context>> : std::true_type {};
template<>
struct kwaque::runtime::enable_cross_shard_value<kwaque::broker::space_answer>
  : std::true_type {};
template<typename Context>
struct kwaque::runtime::enable_cross_shard_value<
  kwaque::broker::space_hand<Context>> : std::true_type {};

// The setup's address is the one shared part of a carry; see device_carry.
template<typename Context>
struct kwaque::runtime::enable_cross_shard_value<
  kwaque::broker::device_carry<Context>> : std::true_type {};
