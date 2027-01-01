#pragma once

#include "src/base/units.h"
#include "src/bytes/allocation_profile.h"
#include "src/codec/cooperative.h"
#include "src/codec/digest.h"
#include "src/codec/envelope.h"
#include "src/codec/limits.h"
#include "src/resource/resource_config.h"
#include "src/resource/resource_manager.h"
#include "src/resource/workload_class.h"
#include "src/runtime/error.h"
#include "src/runtime/file_error.h"
#include "src/runtime/first_failure.h"
#include "src/runtime/time.h"
#include "src/runtime/timer.h"
#include "src/storage/checkpoint.h"
#include "src/storage/device_placement.h"
#include "src/storage/fragment_table.h"
#include "src/storage/local_control.h"
#include "src/storage/local_engine.h"
#include "src/storage/local_engine_fitting.h"
#include "src/storage/local_id_allocator.h"
#include "src/storage/local_paths.h"
#include "src/storage/local_publication.h"
#include "src/storage/local_root.h"
#include "src/storage/local_store_bootstrap.h"
#include "src/storage/local_store_config.h"
#include "src/storage/local_store_inspection.h"
#include "src/storage/page_cache.h"
#include "src/storage/recovery_decision.h"
#include "src/storage/recovery_inventory.h"
#include "src/storage/recovery_plan.h"
#include "src/storage/retention.h"
#include "src/storage/sealed_expectation.h"
#include "src/storage/segment_format.h"
#include "src/storage/segment_lifecycle.h"
#include "src/storage/segment_scan.h"
#include "src/storage/tests/engine_budgets.h"
#include "src/storage/tests/local_append_contract.h"
#include "src/storage/tests/local_append_test_access.h"
#include "src/storage/tests/local_engine_configuration.h"
#include "src/storage/tests/local_engine_test_access.h"
#include "src/storage/tests/local_installation_contract.h"
#include "src/storage/tests/local_store_contract.h"
#include "src/storage/tests/local_store_walks.h"
#include "src/storage/tests/recovery_contract.h"
#include "src/storage/tests/recovery_successor_contract.h"
#include "src/storage/tests/segment_lifecycle_contract.h"
#include "src/storage/tests/segment_table_test_access.h"
#include "src/storage/tests/segment_test_support.h"
#include "src/storage/tests/segment_writer_contract.h"
#include "src/storage/tests/uniform_shares.h"
#include "src/storage/tests/wal_writer_contract.h"
#include "src/storage/workload_budget.h"

#include <seastar/core/abort_source.hh>
#include <seastar/core/future.hh>
#include <seastar/core/memory.hh>
#include <seastar/core/semaphore.hh>
#include <seastar/util/alloc_failure_injector.hh>
#include <seastar/util/later.hh>

#include <algorithm>
#include <array>
#include <cinttypes>
#include <compare>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <deque>
#include <exception>
#include <expected>
#include <functional>
#include <limits>
#include <map>
#include <memory>
#include <new>
#include <optional>
#include <span>
#include <stdexcept>
#include <string>
#include <tuple>
#include <type_traits>
#include <utility>
#include <vector>

namespace kwaque::storage::testing::local_engine_contract {
using store_contract::require;
using store_contract::take;
namespace appends = local_append_contract;
namespace lifecycle = segment_lifecycle_contract;
namespace segments = segment_writer_contract;

// An engine and the lease its start holds, as a broker's shard keeps them: the
// lease is closed to every later reservation once the start returns, so an
// owner that charged it after the start would be refused. No start may hold
// more of it than `charge`, what one over the largest catalog holds. `writable`
// is the writable segments the engine was fitted for.
template<typename Engine>
class leased_engine final {
public:
    leased_engine() = default;
    leased_engine(
      std::unique_ptr<workload_budget> lease,
      byte_count charge,
      std::uint32_t writable,
      std::unique_ptr<Engine> engine)
      : lease_(std::move(lease))
      , charge_(charge)
      , writable_(writable)
      , engine_(std::move(engine)) {}

    [[nodiscard]] Engine* operator->() const noexcept { return engine_.get(); }
    [[nodiscard]] Engine& operator*() const noexcept { return *engine_; }
    [[nodiscard]] explicit operator bool() const noexcept {
        return engine_ != nullptr;
    }
    [[nodiscard]] const workload_budget& lease() const noexcept {
        return *lease_;
    }
    [[nodiscard]] std::uint32_t writable() const noexcept { return writable_; }
    void reset() noexcept {
        engine_.reset();
        lease_.reset();
    }
    // The engine's start. One that returns with its lease still charged fails
    // the case.
    template<runtime::timer_service Timer, typename Deadlines>
    [[nodiscard]] seastar::future<engine_start> start(
      Timer& timer,
      Deadlines& deadlines,
      std::span<const recovery_catalog_entry> catalog,
      typename Engine::sinks told,
      std::uint64_t cut_floor) {
        auto began = co_await engine_->start(
          timer, deadlines, catalog, std::move(told), cut_floor);
        lease_->close_admission();
        const auto held = lease_->snapshot();
        require(
          held.tasks == 0 && held.bytes == 0 && held.handles == 0,
          "a start left its lease charged once it returned");
        require(
          held.peak_bytes <= charge_.value(),
          "a start held more of its lease than one over the largest catalog");
        require(
          began.state != engine_state::ready || began.place == engine_place{},
          "a start that ended ready named a place");
        co_return began;
    }

private:
    // Declared first: the engine is destroyed before its lease.
    std::unique_ptr<workload_budget> lease_;
    byte_count charge_;
    std::uint32_t writable_{0};
    std::unique_ptr<Engine> engine_;
};

// As many tasks and handles as any budget of these cases asks for.
inline constexpr std::uint32_t most_units = 65536;
// `config` as local_engine::make() fits it to `budgets`, with the start's lease
// sharing `shared` foreground bytes with the owners: the whole class's unless
// a case gives another.
template<typename Fitting>
engine_fitted<local_engine_config> fit_on(
  const engine_budgets& budgets,
  const local_engine_config& config,
  std::optional<byte_count> shared = std::nullopt) {
    // The lease's tasks and handles are what the start the bytes fit holds.
    return Fitting::fit_start(
      budgets.appends,
      budgets.readers,
      budgets.metadata,
      budgets.maintenance,
      {shared.value_or(budgets.shared), most_units, most_units},
      config);
}
template<typename Fitting>
local_engine_config fitted_on(
  const engine_budgets& budgets,
  const local_engine_config& config,
  std::optional<byte_count> shared = std::nullopt) {
    auto fitted = fit_on<Fitting>(budgets, config, shared);
    if (!fitted)
        take(
          runtime::result<void>{
            runtime::failure(fit_refusal_error(fitted.error()))});
    return std::move(*fitted);
}
// What the owners hold at the writable segments the first stage of the fitting
// keeps of `config`: the most any start of it holds of the two budgets.
template<typename Fitting>
engine_fitted<typename Fitting::owners_charge> first_stage_charge(
  const workload_budget& appends,
  const workload_budget& readers,
  const local_engine_config& config) {
    const auto running = Fitting::fit_running(appends, readers, config);
    if (!running) return std::unexpected(running.error());
    const auto owners = Fitting::fitted_charge(appends, readers, *running);
    if (!owners) return std::unexpected(owners.error());
    return *owners;
}
// The lease a broker cuts for `fitted`, fit_on()'s result on the same budgets
// and bytes, and what a start over its catalog holds of it: those bytes less
// what the owners hold at its W, and that start's tasks and handles.
struct planned_lease final {
    workload_budget_limits limits;
    workload_charge start;
};
template<typename Fitting>
planned_lease plan_lease(
  const engine_budgets& budgets,
  const local_engine_config& fitted,
  std::optional<byte_count> shared = std::nullopt) {
    const auto lease = take(
      Fitting::lease_for(
        budgets.appends,
        budgets.readers,
        budgets.appends,
        fitted,
        shared.value_or(budgets.shared)));
    return {
      {.tasks = static_cast<std::uint32_t>(lease.start.tasks),
       .bytes = lease.bytes,
       .handles = static_cast<std::uint32_t>(lease.start.handles)},
      lease.start};
}
// An engine on `budgets`, and the lease a broker cuts its start: see
// fit_on().
template<runtime::monotonic_clock Clock, typename Backend, typename Owner>
runtime::result<leased_engine<local_engine<Backend, Owner, Clock>>> engine_on(
  Backend& files,
  Owner& owner,
  std::span<const local_device_spec> devices,
  const local_device_spec& control,
  const engine_budgets& budgets,
  local_engine_config config,
  std::optional<byte_count> shared = std::nullopt,
  std::span<const engine_unread_device> unread = {}) {
    using engine_type = local_engine<Backend, Owner, Clock>;
    using fitting = typename engine_type::fitting;
    const auto fitted = fit_on<fitting>(budgets, config, shared);
    if (!fitted) return runtime::failure(fit_refusal_error(fitted.error()));
    const auto planned = plan_lease<fitting>(budgets, *fitted, shared);
    auto lease = budgets.cut_lease(planned.limits);
    auto engine = engine_type::make(
      {.files = files,
       .ownership = owner,
       .devices = devices,
       .control = control,
       .unread = unread,
       .shard = 0,
       .appends = budgets.appends,
       .readers = budgets.readers,
       .metadata = budgets.metadata,
       .maintenance = budgets.maintenance,
       .recovery = *lease,
       .shared = shared.value_or(budgets.shared),
       .control_latch = seastar::make_lw_shared<device_latch>()},
      std::move(config));
    if (!engine) return runtime::failure(engine.error());
    return leased_engine<engine_type>{
      std::move(lease),
      planned.start.bytes,
      fitted->table.maximum_writable,
      std::move(*engine)};
}
// The same for a case that runs every writable segment it configures: budgets
// that hold fewer are the case's fault.
template<runtime::monotonic_clock Clock, typename Backend, typename Owner>
leased_engine<local_engine<Backend, Owner, Clock>> made_engine(
  Backend& files,
  Owner& owner,
  std::span<const local_device_spec> devices,
  const local_device_spec& control,
  const engine_budgets& budgets,
  local_engine_config config,
  std::optional<byte_count> shared = std::nullopt,
  std::span<const engine_unread_device> unread = {}) {
    const auto configured = config.table.maximum_writable;
    auto engine = take(
      engine_on<Clock>(
        files,
        owner,
        devices,
        control,
        budgets,
        std::move(config),
        shared,
        unread));
    require(
      engine.writable() == configured,
      "a case's budgets hold fewer writable segments than it configures");
    return engine;
}
// The most a case's last start may hold of its lease at once; and the bytes its
// lease is cut with, when they are fewer than a broker's, so that the fitting
// lowers its working sets to them.
struct start_bound final {
    byte_count held;
    std::optional<byte_count> lease{};
    // The foreground bytes that leave a start of `config` that lease beside
    // its owners; the whole class's without one.
    template<typename Fitting>
    [[nodiscard]] std::optional<byte_count> shared(
      const engine_budgets& budgets, const local_engine_config& config) const {
        if (!lease) return std::nullopt;
        const auto owners = first_stage_charge<Fitting>(
          budgets.appends, budgets.readers, config);
        require(owners.has_value(), "a start's owners do not fit its budgets");
        return byte_count{
          lease->value() + owners->appends.value() + owners->readers.value()};
    }
    void require_kept(const workload_budget& lease) const {
        const auto most = lease.snapshot().peak_bytes;
        if (most > held.value())
            std::printf(
              "start's lease: held %" PRIu64 " of %" PRIu64 "\n",
              most,
              held.value());
        require(
          most <= held.value(), "a start held more than its bound at once");
    }
};
// The sampler's part: every pool's share for the shard, `bytes` each, as of
// now.
template<runtime::monotonic_clock Clock, typename Engine>
void shared_out(Engine& engine, byte_count bytes = byte_count{1_GiB}) {
    const auto shares = uniform_shares(*engine.placement(), bytes);
    engine.placement()->sampled(shares, Clock::now());
}
// The storage failures an engine told, in the order it told them.
struct failures_heard final {
    failures_heard() { reports.reserve(16); }
    [[nodiscard]] local_failure_sink sink() {
        return [this](const local_storage_failure& failure) noexcept {
            // Reserved, so that nothing here throws.
            if (reports.size() != reports.capacity())
                reports.push_back(failure);
        };
    }
    [[nodiscard]] std::size_t count(local_storage_path path) const noexcept {
        return static_cast<std::size_t>(std::ranges::count_if(
          reports, [path](const local_storage_failure& failure) {
              return failure.path == path;
          }));
    }
    std::vector<local_storage_failure> reports;
};

inline recovery_catalog_entry listed(
  std::uint64_t generation,
  std::optional<deletion_authorization> expiring = std::nullopt) {
    auto described = segments::descriptor();
    described.segment = appends::context(generation);
    const auto header = segment_header::make(
                          described.segment,
                          described.alignment,
                          described.profile)
                          .value();
    return {described, header, appends::segment_origin(), expiring};
}

// The sizes the plan pins for a start's outcome row and found-sealed record.
static_assert(sizeof(engine_entry_outcome) == 120);
static_assert(sizeof(engine_found_sealed) == 488);

// The stop's early notice closes admission and fails nothing accepted: every
// request accepted before it becomes durable, though the stop that follows
// begins while it is in flight. A request offered after it is refused, closed.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer>
seastar::future<> stop_admission_keeps_accepted(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  const engine_budgets& budgets,
  Driver drive,
  Timer& timer) {
    constexpr std::size_t requests = 16;
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    co_await installation_contract::bootstrap(
      files, owner, spec, budgets.metadata, work, drive);
    const std::array devices{spec};
    // Told and borrowed until the engine has stopped.
    lifecycle::told heard;
    // One account per request in flight.
    std::deque<codec::cooperative_work> accounts;
    auto engine = made_engine<Clock>(
      files, owner, devices, spec, budgets, configuration());
    runtime::first_failure failed;
    try {
        const auto began = co_await drive.lifecycle(engine.start(
          timer, timer.deadlines(), {}, {heard.sink(), {}, {}}, 0));
        take(began.failure.outcome());
        shared_out<Clock>(*engine);
        const auto target = take(
          co_await drive.lifecycle(
            engine->table()->create(lifecycle::creation(spec, 1), work)));
        auto& append = *engine->append();
        // No group forms until the stop has begun, however fast the device.
        auto formation = co_await local_append_test_access::hold_formation(
          append);
        std::vector<local_append_stages> offered;
        offered.reserve(requests);
        for (std::size_t i = 0; i != requests; ++i) {
            auto& account = accounts.emplace_back(
              codec::limits::defaults(), abort);
            auto request = co_await appends::request(
              appends::child_wire(100 + i, 1), budgets.appends, account);
            offered.push_back(
              append.append(target, std::move(request), account));
        }
        for (auto& stages : offered)
            co_await appends::require_accepted(stages, drive);
        engine->stop_admission();
        engine->stop_admission();
        auto& late_account = accounts.emplace_back(
          codec::limits::defaults(), abort);
        auto late = co_await appends::request(
          appends::child_wire(100 + requests, 1),
          budgets.appends,
          late_account);
        auto refused = append.append(target, std::move(late), late_account);
        // The stop begins with what was accepted still in flight.
        require(
          std::ranges::none_of(
            offered,
            [](const local_append_stages& stages) {
                return stages.result.available();
            }),
          "an accepted request was decided before the stop began");
        auto stopping = engine->stop();
        formation.return_all();
        runtime::first_failure unkept;
        for (auto& stages : offered) {
            try {
                static_cast<void>(
                  co_await appends::durable_result(stages, drive));
            } catch (...) {
                unkept.observe(std::current_exception());
            }
        }
        const bool closed = co_await appends::refused_with(
          std::move(refused), drive, errc::closed);
        failed.observe(co_await drive.lifecycle(std::move(stopping)));
        take(unkept.outcome());
        require(
          closed,
          "a request offered after the stop's early notice was not refused");
    } catch (...) {
        failed.observe(std::current_exception());
    }
    failed.observe(co_await drive.lifecycle(engine->stop()));
    take(failed.outcome());
}

// One shard's storage through three lives of its process: a start does not fail
// on a segment that was sealed before a clean stop.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer>
seastar::future<> started_and_restarted(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  const engine_budgets& budgets,
  Driver drive,
  Timer& timer) {
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    co_await installation_contract::bootstrap(
      files, owner, spec, budgets.metadata, work, drive);
    const std::array devices{spec};
    const auto a = appends::context(1);
    const auto b = appends::context(2);
    const auto make = [&] {
        return made_engine<Clock>(
          files, owner, devices, spec, budgets, configuration());
    };
    const auto begin = [&](
                         auto& engine,
                         lifecycle::told& heard,
                         std::span<const recovery_catalog_entry> catalog) {
        return drive.lifecycle(engine.start(
          timer, timer.deadlines(), catalog, {heard.sink(), {}, {}}, 0));
    };

    {
        lifecycle::told heard;
        auto engine = make();
        runtime::first_failure failed;
        try {
            const auto began = co_await begin(engine, heard, {});
            take(began.failure.outcome());
            require(
              began.state == engine_state::ready && !began.restarted
                && began.recovered == 0 && began.resumed == 0
                && engine->state() == engine_state::ready && engine->table()
                && engine->append() && engine->checkpoint(),
              "a store that was never used did not start ready");
            shared_out<Clock>(*engine);
            const auto target = take(
              co_await drive.lifecycle(
                engine->table()->create(lifecycle::creation(spec, 1), work)));
            co_await lifecycle::append_one<Clock>(
              *engine->append(),
              target,
              100,
              1,
              budgets.appends,
              work,
              drive,
              timer);
        } catch (...) {
            failed.observe(std::current_exception());
        }
        failed.observe(co_await drive.lifecycle(engine->stop()));
        require(
          engine->state() == engine_state::stopped && !engine->table(),
          "a stopped shard still serves");
        take(failed.outcome());
    }
    {
        lifecycle::told heard;
        auto engine = make();
        runtime::first_failure failed;
        try {
            const std::array catalog{listed(1)};
            const auto began = co_await begin(engine, heard, catalog);
            take(began.failure.outcome());
            require(
              began.state == engine_state::ready && began.restarted
                && began.recovered == 1 && began.resumed == 0 && began.gone == 0
                && began.refused == 0 && began.sealing == 0
                && began.unresolved == 0
                && engine->table()->life(a) == segment_life::recovering
                && !engine->table()->target(a),
              "a restart did not take in the segment its catalog lists as "
              "recovered");
            require(
              co_await lifecycle::eventually<Clock>(
                drive,
                timer,
                [&] {
                    return heard.count(a, segment_roll_reason::recovered) == 1;
                }),
              "a recovered segment was not told to its owner");
            shared_out<Clock>(*engine);
            const auto next = take(
              co_await drive.lifecycle(
                engine->table()->create(lifecycle::creation(spec, 2), work)));
            co_await lifecycle::append_one<Clock>(
              *engine->append(),
              next,
              100,
              2,
              budgets.appends,
              work,
              drive,
              timer);
            // The durable checkpoint pins its last footer: the removal has it
            // let go first.
            const auto gone = co_await drive.lifecycle(
              engine->table()->remove({a, std::nullopt}));
            take(gone.failure.outcome());
            require(
              gone.verdict == authorization_verdict::authorized && gone.gone
                && !gone.settling && gone.removed >= 3
                && !engine->table()->life(a),
              "a recovered segment was not removed as not sealed");
            // The stop below takes the checkpoint that lets go of it, so the
            // next catalog need not list the segment.
            const auto c = appends::context(3);
            shared_out<Clock>(*engine);
            const auto third = take(
              co_await drive.lifecycle(
                engine->table()->create(lifecycle::creation(spec, 3), work)));
            co_await lifecycle::append_one<Clock>(
              *engine->append(),
              third,
              100,
              3,
              budgets.appends,
              work,
              drive,
              timer);
            const auto sealed = co_await drive.lifecycle(
              engine->table()->seal(c));
            take(sealed.failure.outcome());
            require(
              sealed.extent && sealed.expected
                && sealed.expected->extent == *sealed.extent
                && sealed.expected->publication.segment == c,
              "a seal did not answer with what the sealed segment is "
              "opened against");
        } catch (...) {
            failed.observe(std::current_exception());
        }
        failed.observe(co_await drive.lifecycle(engine->stop()));
        take(failed.outcome());
    }
    {
        lifecycle::told heard;
        auto engine = make();
        runtime::first_failure failed;
        try {
            const std::array catalog{
              listed(1, deletion_authorization{a, std::nullopt}), listed(2)};
            const auto began = co_await begin(engine, heard, catalog);
            take(began.failure.outcome());
            require(
              began.state == engine_state::ready && began.restarted
                && began.gone == 1 && began.recovered == 1 && began.resumed == 0
                && began.unresolved == 0 && !engine->table()->life(a)
                && engine->table()->life(b) == segment_life::recovering,
              "a removal that finished was not reported gone, or the "
              "segment beside it was not recovered");
        } catch (...) {
            failed.observe(std::current_exception());
        }
        failed.observe(co_await drive.lifecycle(engine->stop()));
        take(failed.outcome());
    }
}

// A stop asked while a start runs ends the start, changing no more of the store
// than a crash there would have; the next start reads the store and is ready.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer,
  typename Step>
seastar::future<> stopped_while_starting(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  const engine_budgets& budgets,
  Driver drive,
  Timer& timer,
  Step step) {
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    co_await installation_contract::bootstrap(
      files, owner, spec, budgets.metadata, work, drive);
    const std::array devices{spec};
    const auto make = [&] {
        return made_engine<Clock>(
          files, owner, devices, spec, budgets, configuration());
    };
    const std::array catalog{listed(1)};
    {
        lifecycle::told heard;
        auto engine = make();
        runtime::first_failure failed;
        try {
            const auto began = co_await drive.lifecycle(engine.start(
              timer, timer.deadlines(), {}, {heard.sink(), {}, {}}, 0));
            take(began.failure.outcome());
            shared_out<Clock>(*engine);
            const auto target = take(
              co_await drive.lifecycle(
                engine->table()->create(lifecycle::creation(spec, 1), work)));
            co_await lifecycle::append_one<Clock>(
              *engine->append(),
              target,
              100,
              1,
              budgets.appends,
              work,
              drive,
              timer);
        } catch (...) {
            failed.observe(std::current_exception());
        }
        failed.observe(co_await drive.lifecycle(engine->stop()));
        take(failed.outcome());
    }
    {
        lifecycle::told heard;
        auto engine = make();
        runtime::first_failure failed;
        try {
            auto starting = engine.start(
              timer, timer.deadlines(), catalog, {heard.sink(), {}, {}}, 0);
            while (engine->state() != engine_state::recovering
                   && co_await step(starting)) {
            }
            for (int i = 0; i != 4 && co_await step(starting); ++i) {
            }
            require(
              !starting.available(),
              "the start ended before a stop could be asked");
            auto stopping = engine->stop();
            const auto began = co_await drive.lifecycle(std::move(starting));
            const auto stopped = co_await drive.lifecycle(std::move(stopping));
            require(
              stopped.has_value(),
              "a stop asked while a start ran was refused");
            require(
              began.state == engine_state::stopped && began.failure.error()
                && began.failure.error()->code() == errc::aborted
                && engine->state() == engine_state::stopped && !engine->table(),
              "a start a stop was asked during did not end stopped by it");
        } catch (...) {
            failed.observe(std::current_exception());
        }
        failed.observe(co_await drive.lifecycle(engine->stop()));
        take(failed.outcome());
        budgets.require_released();
    }
    lifecycle::told heard;
    auto engine = make();
    runtime::first_failure failed;
    try {
        const auto began = co_await drive.lifecycle(engine.start(
          timer, timer.deadlines(), catalog, {heard.sink(), {}, {}}, 0));
        take(began.failure.outcome());
        require(
          began.state == engine_state::ready && began.restarted
            && began.recovered == 1,
          "a start after one a stop ended did not take its segment in");
    } catch (...) {
        failed.observe(std::current_exception());
    }
    failed.observe(co_await drive.lifecycle(engine->stop()));
    take(failed.outcome());
}

// A control record older than its store is refused before anything is written:
// one that never handed out the WAL's incarnations, and one that did but names
// no head while there is one with more than its header. The newer record put
// back again restarts the store as it was.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer>
seastar::future<> stale_control_record_refused(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  const engine_budgets& budgets,
  Driver drive,
  Timer& timer) {
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    co_await installation_contract::bootstrap(
      files, owner, spec, budgets.metadata, work, drive);
    const std::array devices{spec};
    auto config = configuration();
    config.wal = wal_writer_contract::with_defaults();
    config.wal.capacity_bytes = byte_count{64_KiB};
    const auto make = [&] {
        return made_engine<Clock>(files, owner, devices, spec, budgets, config);
    };
    const auto control = take(take(local_paths::make(spec.root)).control(0));
    const auto made = co_await store_contract::read_all_bytes(
      files, control, drive);
    // The record as it stands once incarnations are handed out, more of them
    // than a start takes, and before one of them is the head.
    {
        using control_type = local_control_owner<Backend, Owner>;
        auto record = take(
          co_await drive.lifecycle(
            control_type::open(
              files,
              owner,
              spec,
              0,
              false,
              budgets.metadata,
              store_contract::limits(),
              work)));
        auto ids = take(
          local_id_allocator<Backend, Owner>::make(
            *record, budgets.metadata, 1024));
        take(co_await drive.lifecycle(ids->allocate_wal(work)));
        take(co_await drive.lifecycle(ids->close()));
        ids.reset();
        take(co_await drive.lifecycle(record->close()));
    }
    const auto handed = co_await store_contract::read_all_bytes(
      files, control, drive);
    co_await store_contract::write_bytes(files, control, made, drive);
    const auto life = [&]() -> seastar::future<engine_start> {
        lifecycle::told heard;
        auto engine = make();
        runtime::first_failure failed;
        engine_start began;
        try {
            began = co_await drive.lifecycle(engine.start(
              timer, timer.deadlines(), {}, {heard.sink(), {}, {}}, 0));
        } catch (...) {
            failed.observe(std::current_exception());
        }
        failed.observe(co_await drive.lifecycle(engine->stop()));
        take(failed.outcome());
        co_return began;
    };

    const auto first = co_await life();
    take(first.failure.outcome());
    require(
      first.state == engine_state::ready && !first.restarted,
      "a store that was never used did not start");
    const auto used = co_await store_contract::read_all_bytes(
      files, control, drive);
    require(used != made, "a start left the record it was made with");

    const auto there = co_await wal_writer_contract::wal_files_held(
      files, spec, drive);
    for (const auto& older : {made, handed}) {
        co_await store_contract::write_bytes(files, control, older, drive);
        const auto refused = co_await life();
        require(
          refused.failure.failed() && refused.state == engine_state::stopped
            && !refused.restarted,
          "a store with a WAL its record does not name was taken as unused");
        const auto kept = refused.failure.outcome();
        require(
          !kept && kept.error().code() == errc::wrong_context
            && refused.place.wal && !refused.place.segment,
          "a record older than its store was refused for another reason, or "
          "with no WAL file named");
        require(
          co_await store_contract::read_all_bytes(files, control, drive)
            == older,
          "a refused start wrote over the record");
        const auto left = co_await wal_writer_contract::wal_files_held(
          files, spec, drive);
        require(
          left.files == there.files && left.bytes == there.bytes,
          "a refused start removed a file of the WAL");
    }

    co_await store_contract::write_bytes(files, control, used, drive);
    const auto again = co_await life();
    take(again.failure.outcome());
    require(
      again.state == engine_state::ready && again.restarted,
      "the store a refused start was given did not restart");
}

// A spare is no WAL file a control record hands out: the check that refuses a
// record older than its store passes it over.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer>
seastar::future<> stale_control_check_passes_spares(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  const engine_budgets& budgets,
  Driver drive,
  Timer& timer) {
    using control_type = local_control_owner<Backend, Owner>;
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    co_await installation_contract::bootstrap(
      files, owner, spec, budgets.metadata, work, drive);
    const std::array devices{spec};
    const auto paths = take(local_paths::make(spec.root));
    const auto control = take(paths.control(0));
    const auto made = co_await store_contract::read_all_bytes(
      files, control, drive);
    const auto life = [&]() -> seastar::future<engine_start> {
        lifecycle::told heard;
        auto engine = made_engine<Clock>(
          files, owner, devices, spec, budgets, configuration());
        runtime::first_failure failed;
        engine_start began;
        try {
            began = co_await drive.lifecycle(engine.start(
              timer, timer.deadlines(), {}, {heard.sink(), {}, {}}, 0));
        } catch (...) {
            failed.observe(std::current_exception());
        }
        failed.observe(co_await drive.lifecycle(engine->stop()));
        take(failed.outcome());
        co_return began;
    };

    take((co_await life()).failure.outcome());
    std::optional<model::wal_incarnation_id> head;
    {
        auto opened = take(
          co_await drive.lifecycle(
            control_type::open(
              files,
              owner,
              spec,
              0,
              false,
              budgets.metadata,
              store_contract::limits(),
              work)));
        const auto fields = take(opened->snapshot()).fields;
        if (fields.wal_head) head = fields.wal_head->incarnation;
        take(co_await drive.lifecycle(opened->close()));
    }
    require(head.has_value(), "a store's first start made no WAL file");
    const auto spare = take(paths.spare(0, *head));
    const auto kept = co_await store_contract::read_all_bytes(
      files, take(paths.wal(0, *head)), drive);
    take(
      co_await drive.lifecycle(files.create_directories(
        take(paths.spares(0, local_spare_kind::wal)))));
    take(
      co_await drive.lifecycle(files.rename(
        take(paths.wal(0, *head)),
        spare,
        runtime::file_rename_policy::no_replace)));
    co_await store_contract::write_bytes(files, control, made, drive);

    const auto began = co_await life();
    take(began.failure.outcome());
    require(
      began.state == engine_state::ready && !began.restarted,
      "a store whose only WAL file is a spare was refused or restarted");
    require(
      co_await store_contract::read_all_bytes(files, spare, drive) == kept,
      "a start changed a spare");
    const auto inspected = take(
      co_await drive.lifecycle(inspect_local_recovery(
        files,
        owner,
        devices,
        0,
        budgets.metadata,
        store_contract::limits(),
        work)));
    require(
      inspected.inspected == 1
        && inspected.verdict == recovery_store_verdict::ready,
      "a store that keeps spares did not pass restart's inspection");
}

// An empty file at `path`, its directories made first; nothing is synced.
template<typename Backend, typename Driver>
seastar::future<>
plant(Backend& files, const runtime::file_path& path, Driver drive) {
    take(
      co_await drive.lifecycle(
        files.create_directories(recovery_contract::parent_of(path))));
    auto made = take(
      co_await drive.lifecycle(files.open(
        path,
        {.access = runtime::file_access::read_write,
         .create = true,
         .exclusive = true})));
    take(co_await drive.lifecycle(made.close()));
}
template<typename Backend, typename Driver>
seastar::future<bool>
there(Backend& files, const runtime::file_path& path, Driver drive) {
    co_return take(co_await drive.lifecycle(files.exists(path)));
}
// A broker's start runs the store step before its engines.
template<typename Backend, typename Owner, typename Driver>
seastar::future<local_bootstrap_outcome> store_step(
  Backend& files,
  Owner& owner,
  std::span<const local_device_spec> devices,
  workload_budget& budget,
  codec::cooperative_work& work,
  Driver drive,
  local_store_intent intent = local_store_intent::must_exist) {
    co_return co_await drive.lifecycle(initialize_local_stores(
      files,
      owner,
      devices,
      {intent},
      budget,
      store_contract::limits(),
      work,
      storage::testing::local_walks_here{}));
}

// What interrupted publications left is removed by the store step, before
// anything a start publishes; a WAL file's is left to the WAL: a first start's
// unlinks it, a restart's takes it in.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer>
seastar::future<> temporaries_removed_at_start(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  const engine_budgets& budgets,
  Driver drive,
  Timer& timer) {
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    co_await installation_contract::bootstrap(
      files, owner, spec, budgets.metadata, work, drive);
    const std::array devices{spec};
    const auto paths = take(local_paths::make(spec.root));
    const auto life = [&]() -> seastar::future<engine_start> {
        lifecycle::told heard;
        auto engine = made_engine<Clock>(
          files, owner, devices, spec, budgets, configuration());
        runtime::first_failure failed;
        engine_start began;
        try {
            began = co_await drive.lifecycle(engine.start(
              timer, timer.deadlines(), {}, {heard.sink(), {}, {}}, 0));
        } catch (...) {
            failed.observe(std::current_exception());
        }
        failed.observe(co_await drive.lifecycle(engine->stop()));
        take(failed.outcome());
        co_return began;
    };

    std::vector<runtime::file_path> planted;
    const auto control = take(paths.control(0));
    for (std::uint8_t attempt = 0; attempt != local_publication_attempts;
         ++attempt)
        planted.push_back(recovery_contract::temporary_of(control, 2, attempt));
    for (const auto kind :
         {local_sequence_file::checkpoint,
          local_sequence_file::evidence,
          local_sequence_file::decision,
          local_sequence_file::deletion})
        planted.push_back(
          recovery_contract::temporary_of(
            take(paths.sequence_file(0, kind, 7)), 1, 3));
    const auto interrupted = sc(0x31);
    const local_segment_name created{
      interrupted.segment(), interrupted.generation()};
    for (const auto file :
         {local_segment_file::descriptor,
          local_segment_file::data,
          local_segment_file::published})
        planted.push_back(
          recovery_contract::temporary_of(
            take(paths.segment_file(0, created, file)), 1, 0));
    const auto whole = sc(0x32);
    const local_segment_name holding{whole.segment(), whole.generation()};
    for (const auto file :
         {local_segment_file::descriptor,
          local_segment_file::data,
          local_segment_file::published})
        co_await plant(
          files, take(paths.segment_file(0, holding, file)), drive);
    planted.push_back(
      recovery_contract::temporary_of(
        take(paths.object(0, holding, take(local_object_sequence::make(5)))),
        1,
        0));
    const auto wal = recovery_contract::temporary_of(
      take(paths.wal(0, id<model::wal_incarnation_id>(0x51))), 1, 0);
    for (const auto& path : planted)
        co_await plant(files, path, drive);
    co_await plant(files, wal, drive);
    // The store record's temporary of its first generation holds the store's
    // identity, as an interrupted bootstrap's does.
    {
        const auto store = take(paths.store());
        const auto temporary = recovery_contract::temporary_of(store, 1, 0);
        co_await store_contract::write_bytes(
          files,
          temporary,
          co_await store_contract::read_all_bytes(files, store, drive),
          drive);
        planted.push_back(temporary);
    }

    const auto made = co_await store_step(
      files, owner, devices, budgets.metadata, work, drive);
    take(made.failure.outcome());
    std::size_t left = 0;
    for (const auto& path : planted)
        if (co_await there(files, path, drive)) ++left;
    const bool wal_left = co_await there(files, wal, drive);

    const auto first = co_await life();
    require(
      !first.failure.failed() && first.state == engine_state::ready
        && !first.restarted,
      "a publication whose every attempt a crash left was refused after "
      "the store step");
    require(
      made.temporaries_removed == planted.size()
        && made.temporaries_unremoved == 0 && made.temporaries_beyond == 0
        && !made.mutation_attempted && !made.last_publication,
      "the store step did not remove every temporary it found, or wrote");
    require(left == 0, "a temporary was still there when the store step ended");
    require(wal_left, "the store step removed a WAL file's temporary");
    require(
      !co_await there(files, wal, drive),
      "a first start's WAL left a WAL file's temporary");
    co_await plant(files, wal, drive);
    take((co_await store_step(
            files, owner, devices, budgets.metadata, work, drive))
           .failure.outcome());
    require(
      co_await there(files, wal, drive),
      "a WAL file's temporary was not left to the WAL");
    const auto second = co_await life();
    take(second.failure.outcome());
    require(
      second.state == engine_state::ready && second.restarted
        && !co_await there(files, wal, drive),
      "a restart's WAL did not take in a WAL file's temporary");
}

// Every file of a store and its bytes, by path.
template<typename Backend, typename Driver>
seastar::future<std::map<std::string, std::string>>
store_bytes(Backend& files, const local_device_spec& spec, Driver drive) {
    std::map<std::string, std::string> found;
    std::vector<runtime::file_path> directories{spec.root};
    while (!directories.empty()) {
        const auto directory = std::move(directories.back());
        directories.pop_back();
        const auto listed = take(
          co_await drive.lifecycle(files.list(directory, {})));
        for (const auto& entry : listed.entries()) {
            auto path = take(local_child_path(directory, entry.name));
            const auto status = take(
              co_await drive.lifecycle(files.stat(path)));
            if (status.kind == runtime::file_kind::directory)
                directories.push_back(std::move(path));
            else
                found.emplace(
                  path.value(),
                  co_await store_contract::read_all_bytes(files, path, drive));
        }
    }
    co_return found;
}

// A control record put back to the one that named the WAL's head before a
// rotation: the files after that head hold groups, which only a newer record
// can have named, so the start is refused before anything is changed, and the
// newest record put back restarts the store with every group. A file after the
// head that holds no group of its own is what a cut rotation left, whatever an
// earlier life of its blocks wrote there, and is retired. `writes()` is the
// native writes so far, where the backend counts them.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer,
  typename Writes = std::uint64_t (*)()>
seastar::future<> record_before_rotation_refused(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  const engine_budgets& budgets,
  Driver drive,
  Timer& timer,
  Writes writes = [] { return std::uint64_t{0}; }) {
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    co_await installation_contract::bootstrap(
      files, owner, spec, budgets.metadata, work, drive);
    const std::array devices{spec};
    const auto a = appends::context(1);
    const auto paths = take(local_paths::make(spec.root));
    const auto control = take(paths.control(0));
    auto config = wal_placed();
    config.wal = wal_writer_contract::with_defaults();
    config.wal.capacity_bytes = byte_count{64_KiB};
    config.wal.retained_files = 8;
    // The record hands out more incarnations at once than the case takes.
    config.id_block = 64;
    const std::array catalog{listed(1)};
    const auto record = [&] {
        return store_contract::read_all_bytes(files, control, drive);
    };
    std::uint64_t logical = 100;
    std::string older;
    std::optional<local_wal_cursor> newest_end;
    {
        lifecycle::told heard;
        auto engine = made_engine<Clock>(
          files, owner, devices, spec, budgets, config);
        runtime::first_failure failed;
        try {
            take((co_await drive.lifecycle(engine.start(
                    timer, timer.deadlines(), {}, {heard.sink(), {}, {}}, 0)))
                   .failure.outcome());
            shared_out<Clock>(*engine);
            engine->checkpoint()->keep_cutoff();
            const auto target = take(
              co_await drive.lifecycle(
                engine->table()->create(lifecycle::creation(spec, 1), work)));
            auto& append = *engine->append();
            const auto appended = [&] {
                return lifecycle::append_one<Clock>(
                  append,
                  target,
                  logical++,
                  1,
                  budgets.appends,
                  work,
                  drive,
                  timer);
            };
            const auto file_of = [&append] {
                return take(append.wal_end()).incarnation();
            };
            co_await appended();
            older = co_await record();
            const auto head = file_of();
            while (file_of() == head && logical != 4100)
                co_await appended();
            require(file_of() != head, "the WAL did not rotate");
            for (int i = 0; i != 4; ++i)
                co_await appended();
            newest_end = take(append.wal_end());
        } catch (...) {
            failed.observe(std::current_exception());
        }
        failed.observe(co_await drive.lifecycle(engine->stop()));
        take(failed.outcome());
    }
    const auto started = [&]() -> seastar::future<engine_start> {
        lifecycle::told heard;
        auto engine = made_engine<Clock>(
          files, owner, devices, spec, budgets, config);
        runtime::first_failure failed;
        engine_start began;
        try {
            began = co_await drive.lifecycle(engine.start(
              timer, timer.deadlines(), catalog, {heard.sink(), {}, {}}, 0));
            if (began.state == engine_state::ready) {
                const auto boundary = engine->table()->recovered_boundary(a);
                require(
                  began.recovered == 1 && boundary
                    && boundary->logical_end.value() == logical,
                  "a start did not recover every group");
            }
        } catch (...) {
            failed.observe(std::current_exception());
        }
        failed.observe(co_await drive.lifecycle(engine->stop()));
        take(failed.outcome());
        co_return began;
    };

    const auto newest = co_await record();
    co_await store_contract::write_bytes(files, control, older, drive);
    const auto there = co_await store_bytes(files, spec, drive);
    // No name is above what the older record handed out: the inspection of a
    // start has nothing to refuse.
    take((co_await store_step(
            files, owner, devices, budgets.metadata, work, drive))
           .failure.outcome());
    const auto written = writes();
    runtime::first_failure unkept;
    engine_start refused;
    try {
        refused = co_await started();
    } catch (...) {
        unkept.observe(std::current_exception());
    }
    require(
      writes() == written && co_await store_bytes(files, spec, drive) == there,
      "a start under a record older than its store wrote to it or changed a "
      "file of it");
    take(unkept.outcome());
    const auto why = refused.failure.outcome();
    require(
      !why && why.error().code() == errc::wrong_context
        && refused.state == engine_state::stopped
        && refused.place == engine_place{.wal = newest_end->incarnation()},
      "a start under a record older than its store was not refused for it, or "
      "did not name the file that is newer");

    co_await store_contract::write_bytes(files, control, newest, drive);
    take((co_await started()).failure.outcome());

    // A successor a crash left named and its record not yet written, its body
    // an earlier file of the WAL's: that file's groups, under the successor's
    // header.
    const auto fields = [&]() -> seastar::future<local_shard_control> {
        auto opened = take(
          co_await drive.lifecycle(
            local_control_owner<Backend, Owner>::open(
              files,
              owner,
              spec,
              0,
              false,
              budgets.metadata,
              store_contract::limits(),
              work)));
        const auto snapshot = opened->snapshot();
        take(co_await drive.lifecycle(opened->close()));
        co_return take(snapshot).fields;
    };
    const auto now = co_await fields();
    const auto named = take(now.wal_high.incarnation());
    const auto path = take(paths.wal(0, named));
    const auto old = there.find(
      take(paths.wal(0, newest_end->incarnation())).value());
    require(
      old != there.end() && now.wal_head->incarnation.canonical_less(named)
        && !take(co_await drive.lifecycle(files.exists(path))),
      "the case found no name for a successor");
    const local_wal_descriptor descriptor{
      named,
      local_wal_cursor::make(
        now.wal_head->incarnation, runtime::file_position{8192})
        .value(),
      config.wal.alignment,
      config.wal.profile,
      runtime::file_position{8192},
      config.wal.capacity_bytes};
    const auto header = local_metadata_header::make(
                          local_metadata_kind::wal_descriptor,
                          spec.shard_owner(0).value(),
                          local_publication_generation::make(1).value())
                          .value();
    auto encoded = co_await drive.lifecycle(encode_local_metadata(
      {header, config.wal.alignment},
      local_metadata_payload{descriptor},
      work,
      store_contract::limits().operation_bytes,
      store_contract::limits().charge));
    require(encoded.has_value(), "the successor's header was not encoded");
    auto leftover = kwaque::storage::testing::flat(encoded->bytes);
    require(
      leftover.size() == descriptor.data_start.value()
        && old->second.size() == config.wal.capacity_bytes.value()
        && old->second[leftover.size()] != 0,
      "the case's earlier file holds no group at its data start");
    leftover += old->second.substr(leftover.size());
    take(
      co_await drive.lifecycle(
        files.create_directories(recovery_contract::parent_of(path))));
    // With a header that does not decode, it says nothing of itself: the start
    // answers what the inspection before it does, and leaves it.
    auto damaged = leftover;
    damaged[0] = static_cast<char>(damaged[0] ^ 1);
    co_await store_contract::write_bytes(files, path, damaged, drive);
    const auto inspected
      = (co_await store_step(
           files, owner, devices, budgets.metadata, work, drive))
          .failure.outcome();
    const auto unread = co_await started();
    const auto undecoded = unread.failure.outcome();
    require(
      !inspected && !undecoded
        && undecoded.error().code() == inspected.error().code()
        && unread.place == engine_place{.wal = named}
        && take(co_await drive.lifecycle(files.exists(path))),
      "a start did not answer a damaged header as the inspection does");
    co_await store_contract::write_bytes(files, path, leftover, drive);
    const auto after = co_await started();
    take(after.failure.outcome());
    require(
      after.state == engine_state::ready
        && !take(co_await drive.lifecycle(files.exists(path)))
        && (co_await wal_writer_contract::wal_files_held(files, spec, drive))
               .files
             == config.wal.retained_files,
      "a successor with another file's groups in it was not retired");
}

// One start keeps at most maximum_start_temporaries: those beyond are
// counted and left, and the next start removes them.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer>
seastar::future<> temporaries_beyond_one_start(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  const engine_budgets& budgets,
  Driver drive,
  Timer&) {
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    co_await installation_contract::bootstrap(
      files, owner, spec, budgets.metadata, work, drive);
    const std::array devices{spec};
    const auto paths = take(local_paths::make(spec.root));
    constexpr std::uint32_t left = 300;
    std::vector<runtime::file_path> planted;
    for (std::uint32_t i = 1; i <= left; ++i)
        planted.push_back(
          recovery_contract::temporary_of(
            take(paths.sequence_file(0, local_sequence_file::decision, i)),
            1,
            0));
    for (const auto& path : planted)
        co_await plant(files, path, drive);
    const auto count = [&]() -> seastar::future<std::uint32_t> {
        std::uint32_t found = 0;
        for (const auto& path : planted)
            if (co_await there(files, path, drive)) ++found;
        co_return found;
    };
    const auto first = co_await store_step(
      files, owner, devices, budgets.metadata, work, drive);
    take(first.failure.outcome());
    require(
      first.temporaries_removed == maximum_start_temporaries
        && first.temporaries_beyond == left - maximum_start_temporaries
        && first.temporaries_unremoved == 0,
      "one start did not remove as many temporaries as it keeps and count "
      "the rest");
    require(
      co_await count() == left - maximum_start_temporaries,
      "the temporaries one start left are not those beyond what it keeps");
    const auto second = co_await store_step(
      files, owner, devices, budgets.metadata, work, drive);
    take(second.failure.outcome());
    require(
      second.temporaries_removed == left - maximum_start_temporaries
        && second.temporaries_beyond == 0 && co_await count() == 0,
      "the next start did not remove what the first left");
}

// An identity is authoritative only once published. A store whose store.meta
// is gone while its shards remain is not resumed from a temporary of it, by a
// start or by an initialization, and nothing is removed; once the identity is
// published, a temporary of it is removed like any other.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer>
seastar::future<> temporaries_kept_before_bootstrap(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  const engine_budgets& budgets,
  Driver drive,
  Timer&) {
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    co_await installation_contract::bootstrap(
      files, owner, spec, budgets.metadata, work, drive);
    const std::array devices{spec};
    const auto paths = take(local_paths::make(spec.root));
    const auto identity = take(paths.store());
    const auto unpublished = recovery_contract::temporary_of(identity, 1, 0);
    take(
      co_await drive.lifecycle(files.rename(
        identity, unpublished, runtime::file_rename_policy::no_replace)));
    for (const auto intent :
         {local_store_intent::must_exist,
          local_store_intent::create_or_resume}) {
        const auto refused = co_await store_step(
          files, owner, devices, budgets.metadata, work, drive, intent);
        require(
          refused.failure.failed() && refused.temporaries_removed == 0
            && co_await there(files, unpublished, drive)
            && !co_await there(files, identity, drive),
          "a store whose identity is not published started, was resumed from "
          "a temporary, or lost it");
    }
    take(
      co_await drive.lifecycle(files.rename(
        unpublished, identity, runtime::file_rename_policy::no_replace)));
    const auto later = recovery_contract::temporary_of(identity, 1, 1);
    co_await plant(files, later, drive);
    const auto existing = co_await store_step(
      files, owner, devices, budgets.metadata, work, drive);
    take(existing.failure.outcome());
    require(
      existing.temporaries_removed == 1 && !co_await there(files, later, drive),
      "an existing store kept its identity's temporary");

    const auto control = take(paths.control(0));
    const auto stray = take(local_child_path(
      recovery_contract::parent_of(control),
      take(runtime::file_name::make("stray"))));
    const auto decision = recovery_contract::temporary_of(
      take(paths.sequence_file(0, local_sequence_file::decision, 9)), 1, 0);
    co_await plant(files, stray, drive);
    co_await plant(files, decision, drive);
    const auto unknown = co_await store_step(
      files, owner, devices, budgets.metadata, work, drive);
    const auto why = unknown.failure.outcome();
    require(
      !why && why.error().code() == errc::unsupported_format
        && unknown.reports[0].state == local_store_state::unsupported
        && unknown.temporaries_removed == 0
        && co_await there(files, stray, drive)
        && co_await there(files, decision, drive),
      "a name the inspection does not know was removed, passed, or let a "
      "temporary be removed");
}

// A WAL that zero-writes its files whole holds retained_files of them on its
// device, beside the control reserve, through restarts and lost spares; a
// restart on a full device is still ready, one file short and with no reserve.
//
// What fills a device: given bytes to keep, it fills the device but for
// them and answers true; given none, it gives back what it filled. One
// that cannot fill answers false.
struct no_fill final {
    template<typename Backend, typename Driver>
    seastar::future<bool>
    operator()(Backend&, Driver, std::optional<std::uint64_t>) const {
        co_return false;
    }
};
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer,
  typename Fill = no_fill>
seastar::future<> wal_files_held_across_starts(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  const engine_budgets& budgets,
  Driver drive,
  Timer& timer,
  Fill fill = {}) {
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    co_await installation_contract::bootstrap(
      files, owner, spec, budgets.metadata, work, drive);
    const std::array devices{spec};
    const auto paths = take(local_paths::make(spec.root));
    auto config = configuration();
    config.wal = wal_writer_contract::with_defaults();
    config.wal.capacity_bytes = byte_count{64_KiB};
    config.wal.prepare_ahead = false;
    const auto life = [&](std::uint32_t kept) -> seastar::future<engine_start> {
        lifecycle::told heard;
        auto configured = config;
        configured.wal.retained_files = kept;
        auto engine = made_engine<Clock>(
          files, owner, devices, spec, budgets, configured);
        runtime::first_failure failed;
        engine_start began;
        try {
            began = co_await drive.lifecycle(engine.start(
              timer, timer.deadlines(), {}, {heard.sink(), {}, {}}, 0));
        } catch (...) {
            failed.observe(std::current_exception());
        }
        failed.observe(co_await drive.lifecycle(engine->stop()));
        take(failed.outcome());
        co_return began;
    };
    const auto held =
      [&](std::uint32_t kept, const char* after) -> seastar::future<> {
        const auto found = co_await wal_writer_contract::wal_files_held(
          files, spec, drive);
        require(
          found.files == kept
            && found.bytes == kept * config.wal.capacity_bytes.value(),
          after);
    };

    const auto refused = co_await life(0);
    const auto why = refused.failure.outcome();
    require(
      !why && why.error().code() == errc::invalid_argument
        && refused.state == engine_state::stopped
        && (co_await wal_writer_contract::wal_files_held(files, spec, drive))
               .files
             == 0,
      "a start configured to keep no WAL file was not refused before it "
      "wrote");

    const auto reserve_path = take(paths.reserve(0));
    const auto reserve_held = [&]() -> seastar::future<bool> {
        auto found = co_await drive.lifecycle(files.stat(reserve_path));
        if (!found || found->size.value() == 0) co_return false;
        const auto bytes = co_await store_contract::read_all_bytes(
          files, reserve_path, drive);
        co_return bytes == std::string(found->size.value(), '\0');
    };
    const auto first = co_await life(4);
    take(first.failure.outcome());
    co_await held(4, "the first start did not hold the WAL's files");
    const bool first_held = co_await reserve_held();
    require(
      first.control_reserve && first.control_reserve_unmade == 0 && first_held,
      "the first start did not make the control reserve whole");
    const auto again = co_await life(4);
    take(again.failure.outcome());
    const bool again_held = co_await reserve_held();
    require(
      again.control_reserve && again_held,
      "a restart did not hold the control reserve it found");
    require(
      again.restarted && again.wal_spares == 2,
      "a restart did not take in the WAL's spares");
    co_await held(4, "a restart did not hold the WAL's files");

    // A spare lost: its name never made durable before a crash.
    const auto directory = take(paths.spares(0, local_spare_kind::wal));
    const auto listed = take(
      co_await drive.lifecycle(files.list(directory, {})));
    require(!listed.entries().empty(), "the WAL kept no spare to lose");
    take(
      co_await drive.lifecycle(files.remove_file(
        take(local_child_path(directory, listed.entries()[0].name)))));
    // A file of another size among them is no spare.
    const auto odd = take(paths.spare(0, id<model::wal_incarnation_id>(0x52)));
    co_await store_contract::write_bytes(
      files, odd, std::string(8192, 'z'), drive);
    take((co_await life(4)).failure.outcome());
    co_await held(4, "a restart did not make the spare a crash lost");
    require(
      !take(co_await drive.lifecycle(files.exists(odd))),
      "a restart kept a file of another size as a spare");

    take((co_await life(3)).failure.outcome());
    co_await held(3, "a restart did not remove spares beyond the count");
    take((co_await life(6)).failure.outcome());
    co_await held(6, "a restart did not make the spares a larger count asks");

    const auto relisted = take(
      co_await drive.lifecycle(files.list(directory, {})));
    require(!relisted.entries().empty(), "the WAL kept no spare to lose");
    take(
      co_await drive.lifecycle(files.remove_file(
        take(local_child_path(directory, relisted.entries()[0].name)))));
    take(co_await drive.lifecycle(files.sync_directory(directory)));
    take(co_await drive.lifecycle(files.remove_file(reserve_path)));
    take(
      co_await drive.lifecycle(
        files.sync_directory(recovery_contract::parent_of(reserve_path))));
    if (!co_await fill(
          files,
          drive,
          std::optional{config.wal.capacity_bytes.value() - 16_KiB}))
        co_return;
    const auto short_one = co_await life(6);
    require(
      !short_one.failure.failed() && short_one.restarted
        && short_one.wal_spares_unmade == 1 && !short_one.control_reserve
        && short_one.control_reserve_unmade == 1,
      "a restart with no room for a spare a crash lost, or for the reserve, "
      "did not start, or did not report it");
    co_await held(
      5, "a restart left part of a spare it could not make, or made one");
    const bool reserve_left = take(
      co_await drive.lifecycle(files.exists(reserve_path)));
    require(
      !reserve_left,
      "a restart left part of a control reserve it could not make");
    require(
      co_await fill(files, drive, std::nullopt),
      "the device's filler was not given back");
    const auto remade = co_await life(6);
    take(remade.failure.outcome());
    require(
      remade.wal_spares_unmade == 0 && remade.control_reserve
        && remade.control_reserve_unmade == 0,
      "a restart with room again reported a spare or the reserve it did not "
      "make");
    co_await held(6, "a restart with room again did not make the spare");
    const bool remade_held = co_await reserve_held();
    require(
      remade_held,
      "a restart with room again did not make the control reserve whole");
}

// What a start could not make of the WAL's held files and its control
// reserve is owed on the control device's filesystem, so no share promises it,
// and the first sample with room makes it again while the shard runs; a
// sample with no room makes nothing.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer,
  typename Fill>
seastar::future<> shortfall_owed_until_remade(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  const engine_budgets& budgets,
  Driver drive,
  Timer& timer,
  Fill fill) {
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    co_await installation_contract::bootstrap(
      files, owner, spec, budgets.metadata, work, drive);
    const std::array devices{spec};
    const auto paths = take(local_paths::make(spec.root));
    auto config = configuration();
    config.wal = wal_writer_contract::with_defaults();
    config.wal.capacity_bytes = byte_count{64_KiB};
    config.wal.prepare_ahead = false;
    config.wal.retained_files = 4;
    const auto make = [&] {
        return made_engine<Clock>(files, owner, devices, spec, budgets, config);
    };
    const auto reserve_path = take(paths.reserve(0));
    std::uint64_t reserve_bytes = 0;
    {
        lifecycle::told heard;
        auto engine = make();
        runtime::first_failure failed;
        try {
            const auto began = co_await drive.lifecycle(engine.start(
              timer, timer.deadlines(), {}, {heard.sink(), {}, {}}, 0));
            take(began.failure.outcome());
            const std::array filesystems{spec.directory.device};
            const auto owed = engine->space_owed(filesystems);
            engine->space_sampled(uniform_shares(*engine->placement(), {}));
            reserve_bytes
              = take(co_await drive.lifecycle(files.stat(reserve_path)))
                  .size.value();
            require(
              reserve_bytes != 0 && owed[0].value() == 0,
              "a start that held every file and the reserve owes them");
        } catch (...) {
            failed.observe(std::current_exception());
        }
        failed.observe(co_await drive.lifecycle(engine->stop()));
        take(failed.outcome());
    }
    // A spare and the reserve lost, and no room to make them again.
    const auto directory = take(paths.spares(0, local_spare_kind::wal));
    const auto listed = take(
      co_await drive.lifecycle(files.list(directory, {})));
    require(!listed.entries().empty(), "the WAL kept no spare to lose");
    take(
      co_await drive.lifecycle(files.remove_file(
        take(local_child_path(directory, listed.entries()[0].name)))));
    take(co_await drive.lifecycle(files.sync_directory(directory)));
    take(co_await drive.lifecycle(files.remove_file(reserve_path)));
    take(
      co_await drive.lifecycle(
        files.sync_directory(recovery_contract::parent_of(reserve_path))));
    require(
      co_await fill(
        files,
        drive,
        std::optional{config.wal.capacity_bytes.value() - 16_KiB}),
      "the device was not filled");
    lifecycle::told heard;
    auto engine = make();
    runtime::first_failure failed;
    try {
        const auto short_one = co_await drive.lifecycle(engine.start(
          timer, timer.deadlines(), {}, {heard.sink(), {}, {}}, 0));
        take(short_one.failure.outcome());
        require(
          short_one.wal_spares_unmade == 1 && !short_one.control_reserve,
          "a start with no room made a spare or the reserve");
        const std::array filesystems{spec.directory.device};
        const auto owed = engine->space_owed(filesystems)[0].value();
        require(
          owed == config.wal.capacity_bytes.value() + reserve_bytes
            && engine->wal_shortfall().value() == owed,
          "the WAL's missing file and reserve are not owed on the control "
          "device's filesystem, or not shown as its shortfall");
        // A filesystem the shard holds nothing on owes nothing.
        const std::array elsewhere{spec.directory.device + 1};
        require(
          engine->space_owed(elsewhere)[0].value() == 0,
          "a shortfall was owed on another filesystem");
        // No room: nothing is made.
        engine->space_sampled(uniform_shares(*engine->placement(), {}));
        co_await lifecycle::pass<Clock>(drive, timer, 8);
        require(
          !take(co_await drive.lifecycle(files.exists(reserve_path))),
          "a sample with no room made the reserve");
        require(
          co_await fill(files, drive, std::nullopt),
          "the device's filler was not given back");
        // One sample, then only time.
        static_cast<void>(engine->space_owed(filesystems));
        engine->space_sampled(
          uniform_shares(*engine->placement(), byte_count{1_GiB}));
        const bool remade = co_await lifecycle::eventually<Clock>(
          drive, timer, [&] { return engine->wal_shortfall().value() == 0; });
        require(
          remade
            && take(co_await drive.lifecycle(files.stat(reserve_path)))
                   .size.value()
                 == reserve_bytes
            && (co_await wal_writer_contract::wal_files_held(
                  files, spec, drive))
                   .files
                 == 4,
          "the first sample with room did not make the spare and the "
          "reserve again");
    } catch (...) {
        failed.observe(std::current_exception());
    }
    failed.observe(co_await drive.lifecycle(engine->stop()));
    take(failed.outcome());
}

// The size of each of a running engine's WAL files, found while the WAL moves
// none of them: the successor it makes ahead takes one of its spares, and the
// spares take the files it gives up, each move inside the spares' turn.
template<typename Engine, typename Backend, typename Driver>
seastar::future<wal_writer_contract::wal_file_sizes> wal_sizes_at_rest(
  Engine& engine, Backend& files, const local_device_spec& spec, Driver drive) {
    auto* wal = local_engine_test_access::wal(engine);
    static_cast<void>(co_await drive.lifecycle(wal->successor_made()));
    const auto turn = co_await drive.lifecycle(wal->spares().turn());
    co_return co_await wal_writer_contract::wal_sizes_found(files, spec, drive);
}

// A WAL file size changed between two starts is taken at the second: every
// file the WAL makes from then on, its spares among them, has the new size;
// every chain file keeps the size its descriptor records for as long as it
// is kept; and every acknowledged append survives, here through a store
// whose WAL never checkpointed past any of them, so that the start reads
// them back from files of the old size.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer>
seastar::future<> wal_file_size_taken_at_start(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  const engine_budgets& budgets,
  Driver drive,
  Timer& timer,
  byte_count made,
  byte_count started) {
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    co_await installation_contract::bootstrap(
      files, owner, spec, budgets.metadata, work, drive);
    const std::array devices{spec};
    const auto a = appends::context(1);
    const auto make = [&](byte_count capacity) {
        auto config = wal_placed();
        config.wal = wal_writer_contract::with_defaults();
        config.wal.capacity_bytes = capacity;
        config.wal.prepare_ahead = true;
        config.wal.retained_files = 8;
        return made_engine<Clock>(files, owner, devices, spec, budgets, config);
    };
    // Appends to `target`, a segment of `generation` whose next batch is at
    // `logical`, until the WAL has rotated `times` times, and a few more
    // after; each is acknowledged durable.
    const auto rotating = [&](
                            auto& engine,
                            const local_append_target& target,
                            std::uint64_t generation,
                            std::uint64_t& logical,
                            int times) -> seastar::future<> {
        auto& append = *engine.append();
        const auto file_of = [&append] {
            return take(append.wal_end()).incarnation();
        };
        const auto first = logical;
        for (int rotation = 0; rotation != times; ++rotation) {
            const auto head = file_of();
            while (file_of() == head && logical != first + 4000)
                co_await lifecycle::append_one<Clock>(
                  append,
                  target,
                  logical++,
                  generation,
                  budgets.appends,
                  work,
                  drive,
                  timer);
            require(file_of() != head, "the WAL did not rotate");
        }
        for (int i = 0; i != 4; ++i)
            co_await lifecycle::append_one<Clock>(
              append,
              target,
              logical++,
              generation,
              budgets.appends,
              work,
              drive,
              timer);
    };
    std::uint64_t logical = 100;

    {
        lifecycle::told heard;
        auto engine = make(made);
        runtime::first_failure failed;
        try {
            take((co_await drive.lifecycle(engine.start(
                    timer, timer.deadlines(), {}, {heard.sink(), {}, {}}, 0)))
                   .failure.outcome());
            shared_out<Clock>(*engine);
            // No checkpoint passes what is appended: the WAL keeps it all.
            engine->checkpoint()->keep_cutoff();
            const auto target = take(
              co_await drive.lifecycle(
                engine->table()->create(lifecycle::creation(spec, 1), work)));
            co_await rotating(*engine, target, 1, logical, 2);
        } catch (...) {
            failed.observe(std::current_exception());
        }
        failed.observe(co_await drive.lifecycle(engine->stop()));
        take(failed.outcome());
    }
    const auto first = co_await wal_writer_contract::wal_sizes_found(
      files, spec, drive);
    require(
      first.chain.size() >= 3 && !first.spares.empty(),
      "the first life kept no chain of WAL files and no spare");
    for (const auto* found : {&first.chain, &first.spares})
        for (const auto& [name, size] : *found)
            require(
              size == made.value(),
              "a WAL file was not of the size the store was made with");

    // A start whose catalog names no segment pins what the WAL holds of the
    // segment it does not know: every chain file stays, at the size its
    // descriptor records, beside spares of the new size.
    {
        lifecycle::told heard;
        auto engine = make(started);
        runtime::first_failure failed;
        try {
            const auto began = co_await drive.lifecycle(engine.start(
              timer, timer.deadlines(), {}, {heard.sink(), {}, {}}, 0));
            take(began.failure.outcome());
            require(
              began.state == engine_state::ready,
              "a start that changed the WAL's size was not ready");
            const auto pinned = co_await wal_sizes_at_rest(
              *engine, files, spec, drive);
            std::size_t kept = 0;
            for (const auto& [name, size] : first.chain) {
                if (!name.ends_with(".wal")) continue;
                const auto found = pinned.chain.find(name);
                require(
                  found != pinned.chain.end() && found->second == made.value(),
                  "a chain file the WAL still holds was not kept at the size "
                  "its descriptor records");
                ++kept;
            }
            require(
              kept >= 3 && !pinned.spares.empty(),
              "the start kept no chain beside its spares");
            for (const auto& [name, size] : pinned.spares)
                require(
                  size == started.value(),
                  "a spare was not of the size the start was configured with");
            for (const auto& [name, size] : pinned.chain)
                require(
                  first.chain.contains(name) || size == started.value(),
                  "a file made at the start did not take the new size");
            std::printf(
              "WAL files made at %" PRIu64 " B, started at %" PRIu64
              " B over no catalog: %zu chain files kept at their size, %zu "
              "spares and %zu chain files at the new size\n",
              made.value(),
              started.value(),
              kept,
              pinned.spares.size(),
              pinned.chain.size() - kept);
        } catch (...) {
            failed.observe(std::current_exception());
        }
        failed.observe(co_await drive.lifecycle(engine->stop()));
        take(failed.outcome());
    }

    {
        lifecycle::told heard;
        auto engine = make(started);
        runtime::first_failure failed;
        try {
            const std::array catalog{listed(1)};
            const auto began = co_await drive.lifecycle(engine.start(
              timer, timer.deadlines(), catalog, {heard.sink(), {}, {}}, 0));
            take(began.failure.outcome());
            const auto boundary = engine->table()->recovered_boundary(a);
            require(
              began.state == engine_state::ready && began.recovered == 1
                && boundary && boundary->logical_end.value() == logical,
              "an append acknowledged in a WAL file of the old size did not "
              "survive the start that changed the size");
            const auto restarted = co_await wal_sizes_at_rest(
              *engine, files, spec, drive);
            require(
              !restarted.spares.empty(),
              "the start that changed the size kept no spare");
            for (const auto& [name, size] : restarted.spares)
                require(
                  size == started.value(),
                  "a spare was not of the size the start was configured with");
            for (const auto& [name, size] : restarted.chain) {
                const auto kept = first.chain.find(name);
                require(
                  kept != first.chain.end() ? size == made.value()
                                            : size == started.value(),
                  "a chain file did not keep the size its descriptor records, "
                  "or a file made at the start did not take the new size");
            }
            shared_out<Clock>(*engine);
            engine->checkpoint()->keep_cutoff();
            const auto target = take(
              co_await drive.lifecycle(
                engine->table()->create(lifecycle::creation(spec, 2), work)));
            std::uint64_t next = 100;
            co_await rotating(*engine, target, 2, next, 2);
            const auto later = co_await wal_sizes_at_rest(
              *engine, files, spec, drive);
            std::size_t resized = 0;
            for (const auto* found : {&later.chain, &later.spares})
                for (const auto& [name, size] : *found) {
                    const auto kept = first.chain.find(name);
                    const bool old = kept != first.chain.end();
                    require(
                      size == (old ? made : started).value(),
                      "a WAL file made after the size changed was not of the "
                      "new size");
                    resized += old ? 0 : 1;
                }
            require(
              resized >= 2,
              "the WAL made no file at the new size after it rotated");
            std::printf(
              "WAL files made at %" PRIu64 " B, started at %" PRIu64
              " B: %zu chain files and %zu spares before; %zu chain files "
              "and %zu spares at the start, %zu of the chain kept at their "
              "size; %zu files at the new size after it rotated\n",
              made.value(),
              started.value(),
              first.chain.size(),
              first.spares.size(),
              restarted.chain.size(),
              restarted.spares.size(),
              static_cast<std::size_t>(std::ranges::count_if(
                restarted.chain,
                [&first](const auto& file) {
                    return first.chain.contains(file.first);
                })),
              resized);
        } catch (...) {
            failed.observe(std::current_exception());
        }
        failed.observe(co_await drive.lifecycle(engine->stop()));
        take(failed.outcome());
    }
}

// A shard's share of the broker's unsealed bytes below the 128 MiB restart
// roll floor starts, and its table tells no segment below the floor to roll,
// however far past the share what its segments hold goes.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer>
seastar::future<> small_unsealed_share(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  const engine_budgets& budgets,
  Driver drive,
  Timer& timer) {
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    co_await installation_contract::bootstrap(
      files, owner, spec, budgets.metadata, work, drive);
    const std::array devices{spec};
    constexpr std::uint64_t share = 256_KiB;
    constexpr std::size_t block = 32_KiB;
    static_assert(share < minimum_restart_roll_bytes.value());
    auto config = configuration();
    config.table.unsealed_target = byte_count{share};
    lifecycle::told heard;
    auto engine = made_engine<Clock>(
      files, owner, devices, spec, budgets, config);
    runtime::first_failure failed;
    try {
        take((co_await drive.lifecycle(engine.start(
                timer, timer.deadlines(), {}, {heard.sink(), {}, {}}, 0)))
               .failure.outcome());
        shared_out<Clock>(*engine);
        auto& table = *engine->table();
        auto& append = *engine->append();
        std::vector<local_append_target> targets;
        for (std::uint64_t segment : {1U, 2U})
            targets.push_back(take(
              co_await drive.lifecycle(
                table.create(lifecycle::creation(spec, segment), work))));
        // Each segment's batches continue its own logical offsets.
        std::array<std::uint64_t, 2> next{100, 100};
        std::uint64_t written = 0;
        for (std::size_t turn = 0; written <= 4 * share; ++turn) {
            const auto at = turn % 2;
            static_cast<void>(appends::durable(
              co_await appends::settle(
                append.append(
                  targets[at],
                  co_await appends::request(
                    lifecycle::sized_wire(next[at]++, block, at + 1),
                    budgets.appends,
                    work,
                    appends::large_width),
                  work),
                drive)));
            co_await appends::covered<Clock>(append, drive, timer);
            written += block;
        }
        co_await lifecycle::pass<Clock>(drive, timer, 8);
        for (std::uint64_t segment : {1U, 2U})
            require(
              heard.count(
                appends::context(segment), segment_roll_reason::restart_bound)
                == 0,
              "a segment below the restart roll floor was told to roll");
        std::printf(
          "a share of %" PRIu64 " B: %" PRIu64 " B written, %zu rolls told\n",
          share,
          written,
          heard.reports.size());
    } catch (...) {
        failed.observe(std::current_exception());
    }
    failed.observe(co_await drive.lifecycle(engine->stop()));
    take(failed.outcome());
}

// With not a byte free on the device, a rotation publishes the control record
// in what the control reserve held; the next is refused for want of space with
// nothing failed and nothing changed, and is not asked again for one sample
// period.
enum class space_refusal_end : std::uint8_t {
    room_given_back,
    stopped_while_full,
};
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer,
  typename Fill>
seastar::future<> rotation_refused_for_space(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  const engine_budgets& budgets,
  Driver drive,
  Timer& timer,
  space_refusal_end end,
  Fill fill) {
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    co_await installation_contract::bootstrap(
      files, owner, spec, budgets.metadata, work, drive);
    const std::array devices{spec};
    const auto paths = take(local_paths::make(spec.root));
    const auto reserved = take(paths.reserve(0));
    auto config = wal_placed();
    config.wal = wal_writer_contract::with_defaults();
    config.wal.capacity_bytes = byte_count{64_KiB};
    config.wal.prepare_ahead = false;
    config.wal.retained_files = 4;
    lifecycle::told heard;
    auto engine = made_engine<Clock>(
      files, owner, devices, spec, budgets, config);
    runtime::first_failure failed;
    try {
        const auto began = co_await drive.lifecycle(engine.start(
          timer, timer.deadlines(), {}, {heard.sink(), {}, {}}, 0));
        take(began.failure.outcome());
        const bool made = take(
          co_await drive.lifecycle(files.exists(reserved)));
        require(
          began.control_reserve && made,
          "a start whose WAL holds its files did not make the control "
          "reserve");
        const auto reserve
          = local_engine_test_access::control(*engine)->reserve()->value();
        shared_out<Clock>(*engine);
        auto& append = *engine->append();
        // Its segment's writes land in a window zero-written before the device
        // fills, so that only the control device's publications meet the full
        // device.
        auto creation = lifecycle::creation(spec, 1);
        creation.writer.preallocation_extension_bytes = {};
        const auto target = take(
          co_await drive.lifecycle(engine->table()->create(creation, work)));
        const bool filled = co_await fill(
          files, drive, std::optional<std::uint64_t>{0});
        require(filled, "the device was not filled");
        const auto file_of = [&] {
            return take(append.wal_end()).incarnation();
        };
        std::uint64_t logical = 100;
        // Only a durable one moves the offset on, as a client asks again at the
        // offset of one not written.
        const auto attempt = [&]() -> seastar::future<local_append_outcome> {
            auto stages = append.append(
              target,
              co_await appends::request(
                appends::child_wire(logical, 1), budgets.appends, work),
              work);
            static_cast<void>(
              co_await drive.lifecycle(std::move(stages.accepted)));
            auto outcome = co_await drive.lifecycle(std::move(stages.result));
            if (outcome.status == local_append_status::durable) ++logical;
            co_return outcome;
        };
        const auto head = file_of();
        while (file_of() == head && logical != 2100) {
            const auto outcome = co_await attempt();
            static_cast<void>(appends::durable(outcome));
        }
        const bool reserve_left = take(
          co_await drive.lifecycle(files.exists(reserved)));
        require(
          file_of() != head && !reserve_left && !engine->failure().failed(),
          "a rotation with not a byte free did not publish in what the "
          "control reserve held");
        const bool emptied = co_await fill(files, drive, std::nullopt);
        const bool refilled = co_await fill(
          files, drive, std::optional<std::uint64_t>{0});
        require(emptied && refilled, "the device was not filled again");
        const auto second = file_of();
        std::optional<local_append_outcome> refused;
        while (!refused && logical != 4100) {
            auto outcome = co_await attempt();
            if (outcome.status != local_append_status::durable)
                refused.emplace(std::move(outcome));
        }
        require(
          refused && refused->status == local_append_status::not_written
            && file_of() == second && !engine->failure().failed()
            && !engine->checkpoint()->failure().failed(),
          "a rotation refused for want of space with nothing visible failed "
          "the shard, or moved the WAL");
        // Its successor, named and waiting for the control record, is one of
        // the files the WAL holds: only the reserve is missing.
        require(
          engine->wal_shortfall().value() == reserve
            && (co_await wal_writer_contract::wal_files_held(
                  files, spec, drive))
                   .files
                 == 4,
          "a successor that waits for its rotation is not counted among the "
          "WAL's files");
        if (end == space_refusal_end::stopped_while_full) {
            const auto stopped = co_await drive.lifecycle(engine->stop());
            std::printf(
              "a stop on a full device answered %s\n",
              stopped ? "success" : stopped.error().render().c_str());
            require(
              engine->state() == engine_state::stopped
                && (stopped || !fails_device(stopped.error())),
              "a shard stopped while its device was full did not stop, or "
              "failed the device");
            require(
              co_await fill(files, drive, std::nullopt),
              "the device's filler was not given back");
            const auto made = co_await store_step(
              files, owner, devices, budgets.metadata, work, drive);
            take(made.failure.outcome());
            require(
              made.temporaries_removed == 0 && made.temporaries_unremoved == 0
                && made.temporaries_beyond == 0,
              "a stop on a full device left a publication's temporary");
            lifecycle::told after;
            auto next = made_engine<Clock>(
              files, owner, devices, spec, budgets, config);
            const std::array catalog{listed(1)};
            runtime::first_failure again;
            try {
                const auto restarted = co_await drive.lifecycle(next.start(
                  timer,
                  timer.deadlines(),
                  catalog,
                  {after.sink(), {}, {}},
                  0));
                take(restarted.failure.outcome());
                require(
                  restarted.state == engine_state::ready && restarted.restarted
                    && restarted.recovered == 1,
                  "a start after a stop on a full device was not ready");
            } catch (...) {
                again.observe(std::current_exception());
            }
            again.observe(co_await drive.lifecycle(next->stop()));
            take(again.outcome());
            co_return;
        }
        // lifecycle::pass() takes steps of 10 ms.
        constexpr auto period = static_cast<unsigned>(
          space_sample_period_nanoseconds / 10'000'000);
        const bool given_back = co_await fill(files, drive, std::nullopt);
        require(given_back, "the device's filler was not given back");
        co_await lifecycle::pass<Clock>(drive, timer, period / 5);
        const auto early = co_await attempt();
        require(
          early.status == local_append_status::not_written
            && file_of() == second,
          "a rotation refused for want of space was asked again before one "
          "sample period had passed");
        co_await lifecycle::pass<Clock>(drive, timer, period + period / 10);
        const auto late = co_await attempt();
        static_cast<void>(appends::durable(late));
        require(
          file_of() != second && !engine->failure().failed(),
          "a rotation refused for want of space was not asked again once a "
          "sample period had passed with room");
        require(
          !take(co_await drive.lifecycle(files.exists(reserved))),
          "the control reserve given up for a rotation was made again while "
          "the shard ran");
    } catch (...) {
        failed.observe(std::current_exception());
    }
    failed.observe(co_await drive.lifecycle(engine->stop()));
    take(failed.outcome());
}

// What a sample with room makes of a shortfall, and what it leaves.
enum class remake_end : std::uint8_t {
    made,
    // The spare's first write is refused for want of descriptors.
    refused,
    // Its one flush fails for the device.
    device_failed,
};
// A sample makes no more than it was told the shard owes: what goes missing
// after the question is in no share's deduction, and is the next sample's. A
// refusal that is not the device's leaves the shortfall owed and the shard
// serving, and the next sample makes it; a failure of the device is the WAL's.
// `found(path)` is told the spare a sample made; true runs the case with the
// fault that `end` names set there.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer,
  typename Fill,
  typename Found>
seastar::future<> remake_makes_what_was_asked(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  const engine_budgets& budgets,
  Driver drive,
  Timer& timer,
  Fill fill,
  remake_end end,
  Found found) {
    using access = local_engine_test_access;
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    co_await installation_contract::bootstrap(
      files, owner, spec, budgets.metadata, work, drive);
    const std::array devices{spec};
    const auto directory = take(
      take(local_paths::make(spec.root)).spares(0, local_spare_kind::wal));
    auto config = configuration();
    config.wal = wal_writer_contract::with_defaults();
    config.wal.capacity_bytes = byte_count{64_KiB};
    config.wal.prepare_ahead = false;
    const auto file = config.wal.capacity_bytes.value();
    const auto spares = [&] {
        return wal_writer_contract::wal_sizes_found(files, spec, drive);
    };
    {
        lifecycle::told heard;
        auto engine = made_engine<Clock>(
          files, owner, devices, spec, budgets, config);
        const auto began = co_await drive.lifecycle(engine.start(
          timer, timer.deadlines(), {}, {heard.sink(), {}, {}}, 0));
        take(co_await drive.lifecycle(engine->stop()));
        take(began.failure.outcome());
    }
    // A spare lost, the reserve kept, and no room to make the spare again.
    const auto before = (co_await spares()).spares;
    require(before.size() == 3, "the first start did not keep its spares");
    take(
      co_await drive.lifecycle(files.remove_file(take(local_child_path(
        directory, take(runtime::file_name::make(before.begin()->first)))))));
    take(co_await drive.lifecycle(files.sync_directory(directory)));
    require(
      co_await fill(files, drive, std::optional{file - 16_KiB}),
      "the device was not filled");
    lifecycle::told heard;
    failures_heard failures;
    auto engine = made_engine<Clock>(
      files, owner, devices, spec, budgets, config);
    runtime::first_failure failed;
    bool device_failed = false;
    try {
        const auto began = co_await drive.lifecycle(engine.start(
          timer,
          timer.deadlines(),
          {},
          {heard.sink(), failures.sink(), {}},
          0));
        take(began.failure.outcome());
        require(
          began.wal_spares_unmade == 1 && began.control_reserve
            && co_await fill(files, drive, std::nullopt),
          "a start with no room made the spare, or lost the reserve");
        const std::array filesystems{spec.directory.device};
        const auto reserve = access::control(*engine)->reserve()->value();
        const auto sampled = [&] {
            engine->space_sampled(
              uniform_shares(*engine->placement(), byte_count{1_GiB}));
        };
        const auto settled = [&](std::uint64_t left) {
            return lifecycle::eventually<Clock>(drive, timer, [&engine, left] {
                return engine->wal_shortfall().value() == left;
            });
        };
        const auto kept = (co_await spares()).spares;
        require(
          engine->space_owed(filesystems)[0].value() == file,
          "a missing spare is not what the shard owes");
        // The reserve is given up after the question.
        require(
          co_await drive.lifecycle(access::control(*engine)->release_reserve()),
          "the control reserve was not given up");
        sampled();
        co_await lifecycle::pass<Clock>(drive, timer, 20);
        const bool faulty = end != remake_end::made && found(std::nullopt);
        if (!faulty) {
            require(
              engine->wal_shortfall().value() == reserve
                && (co_await wal_writer_contract::wal_files_held(
                      files, spec, drive))
                       .files
                     == 4,
              "a sample did not make the spare it was told of, or made the "
              "reserve it was not");
            for (const auto& [name, bytes] : (co_await spares()).spares)
                if (!kept.contains(name))
                    static_cast<void>(found(
                      std::optional{take(local_child_path(
                        directory, take(runtime::file_name::make(name))))}));
            require(
              engine->space_owed(filesystems)[0].value() == reserve,
              "the reserve given up is not what the shard owes");
            sampled();
            require(
              co_await settled(0), "the next sample did not make the reserve");
        } else if (end == remake_end::refused) {
            require(
              engine->wal_shortfall().value() == file + reserve
                && failures.reports.empty() && !engine->failure().failed(),
              "a remake refused for want of descriptors failed the shard, or "
              "is owed no more");
            static_cast<void>(engine->space_owed(filesystems));
            sampled();
            require(
              co_await settled(0),
              "the sample after a refused remake did not make what it left");
        } else {
            device_failed = engine->failure().failed()
                            && failures.count(local_storage_path::wal) == 1;
            require(
              device_failed,
              "a remake that met its device's failure did not fail the WAL");
        }
    } catch (...) {
        failed.observe(std::current_exception());
    }
    auto stopped = co_await drive.lifecycle(engine->stop());
    if (!device_failed) failed.observe(std::move(stopped));
    take(failed.outcome());
}

// The names the WAL asks its device for as it rotates.
enum class wal_name : std::uint8_t {
    // A spare taken under the successor's temporary name.
    spare_taken,
    // The directory the successor lies in.
    directory_made,
    // The successor's own name, at the rotation that takes it.
    successor_named,
};
enum class name_refusal : std::uint8_t {
    // Refused for space with nothing changed: once, or again once the control
    // reserve was given up.
    once,
    twice,
    // Refused for space after the name changed.
    changed,
};
// A name refused for space at a rotation is asked for once more with the
// control reserve given up, and then waits for a sample with room, with nothing
// failed and no file lost or made beside those the WAL keeps. One whose answer
// came after the name changed is no refusal: the successor's own name fails the
// WAL; a spare under its temporary name, which nothing names, is taken back.
// `found(path)` is told the file whose name the rotation changes next, or
// nothing for a directory not there yet, and answers whether that is refused.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer,
  typename Found>
seastar::future<> wal_name_refused_for_space(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  const engine_budgets& budgets,
  Driver drive,
  Timer& timer,
  wal_name which,
  name_refusal how,
  Found found) {
    using access = local_engine_test_access;
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    co_await installation_contract::bootstrap(
      files, owner, spec, budgets.metadata, work, drive);
    const std::array devices{spec};
    const auto paths = take(local_paths::make(spec.root));
    auto config = wal_placed();
    config.wal = wal_writer_contract::with_defaults();
    config.wal.capacity_bytes = byte_count{64_KiB};
    config.wal.prepare_ahead = which == wal_name::successor_named;
    lifecycle::told heard;
    auto engine = made_engine<Clock>(
      files, owner, devices, spec, budgets, config);
    runtime::first_failure failed;
    bool fenced = false;
    try {
        take((co_await drive.lifecycle(engine.start(
                timer, timer.deadlines(), {}, {heard.sink(), {}, {}}, 0)))
               .failure.outcome());
        shared_out<Clock>(*engine);
        auto& append = *engine->append();
        auto* wal = access::wal(*engine);
        const auto target = take(
          co_await drive.lifecycle(
            engine->table()->create(lifecycle::creation(spec, 1), work)));
        const auto held = [&] {
            return wal_writer_contract::wal_sizes_found(files, spec, drive);
        };
        std::optional<runtime::file_path> next;
        if (which == wal_name::successor_named) {
            require(
              co_await drive.lifecycle(wal->successor_made()),
              "no successor was made ahead");
            for (const auto& [name, bytes] : (co_await held()).chain)
                if (name.contains(".tmp-")) {
                    const auto buckets = take(
                      paths.buckets(0, local_bucket_kind::wal));
                    const auto file = take(runtime::file_name::make(name));
                    for (const auto& bucket :
                         take(co_await drive.lifecycle(files.list(buckets, {})))
                           .entries()) {
                        const auto at = take(local_child_path(
                          take(local_child_path(buckets, bucket.name)), file));
                        if (take(co_await drive.lifecycle(files.exists(at))))
                            next = at;
                    }
                }
            require(next.has_value(), "a successor made ahead has no body");
        } else if (which == wal_name::spare_taken) {
            next = take(paths.spare(
              0,
              take(parse_local_wal_spare(
                (co_await held()).spares.begin()->first))));
        }
        const bool refused = found(next);
        const auto file_of = [&] {
            return take(append.wal_end()).incarnation();
        };
        std::uint64_t logical = 100;
        const auto head = file_of();
        // Until the WAL moves on, or a request is not made durable.
        bool durable = true;
        while (durable && file_of() == head && logical != 400) {
            auto stages = append.append(
              target,
              co_await appends::request(
                appends::child_wire(logical, 1), budgets.appends, work),
              work);
            static_cast<void>(
              co_await drive.lifecycle(std::move(stages.accepted)));
            durable
              = (co_await drive.lifecycle(std::move(stages.result))).status
                == local_append_status::durable;
            if (durable) ++logical;
        }
        // Once no successor is being made, which moves one between two names.
        const auto counted = [&]() -> seastar::future<bool> {
            static_cast<void>(co_await drive.lifecycle(wal->successor_made()));
            const auto now = co_await held();
            co_return now.chain.size() + now.spares.size() == 4;
        };
        if (
          refused && how == name_refusal::changed
          && which == wal_name::successor_named) {
            fenced = true;
            require(
              !durable && wal->failure().failed() && engine->failure().failed(),
              "a successor whose name changed as it was refused did not fail "
              "the WAL");
        } else {
            const auto refusals = wal->statistics().renames_refused;
            require(
              !engine->failure().failed() && co_await counted()
                && refusals
                     == (!refused || how == name_refusal::changed ? 0U
                         : how == name_refusal::once              ? 1U
                                                                  : 2U),
              "a name refused for space failed the shard, was not counted, or "
              "lost a file of the WAL's");
            require(
              engine->wal_shortfall().value() == 0
                || !access::control(*engine)->reserve(),
              "the WAL owes a file it has");
            require(
              !refused || how != name_refusal::once
                || (durable && file_of() != head),
              "a name refused once was not asked for again with the control "
              "reserve given up");
            if (!durable) {
                require(
                  file_of() == head,
                  "a rotation refused a name moved the WAL on");
                // A sample with room asks for it again, sooner than the
                // rotation would by itself.
                const auto asked = Clock::now();
                const std::array filesystems{spec.directory.device};
                static_cast<void>(engine->space_owed(filesystems));
                engine->space_sampled(
                  uniform_shares(*engine->placement(), byte_count{1_GiB}));
                co_await lifecycle::append_one<Clock>(
                  append,
                  target,
                  logical,
                  1,
                  budgets.appends,
                  work,
                  drive,
                  timer);
                require(
                  Clock::now().checked_elapsed_since(asked)->nanoseconds()
                    < space_sample_period_nanoseconds / 2,
                  "a sample with room did not wake the rotation it refused");
            }
            require(
              file_of() != head && !engine->failure().failed()
                && co_await counted(),
              "a rotation refused a name did not end after a sample with "
              "room, or left other than the files the WAL keeps");
        }
    } catch (...) {
        failed.observe(std::current_exception());
    }
    auto stopped = co_await drive.lifecycle(engine->stop());
    if (!fenced) failed.observe(std::move(stopped));
    take(failed.outcome());
}

// A rotation that finds no spare, on a device with no room for a file, waits
// for room with nothing failed and nothing of a file left; a sample with room
// makes the WAL's missing files and the rotation's successor once each,
// whichever of the two comes to the spares first: with `rotation_first`, the
// rotation makes one of the missing itself.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer,
  typename Fill>
seastar::future<> fresh_successor_refused_for_space(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  const engine_budgets& budgets,
  Driver drive,
  Timer& timer,
  bool rotation_first,
  Fill fill) {
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    co_await installation_contract::bootstrap(
      files, owner, spec, budgets.metadata, work, drive);
    const std::array devices{spec};
    const auto directory = take(
      take(local_paths::make(spec.root)).spares(0, local_spare_kind::wal));
    auto config = wal_placed();
    config.wal = wal_writer_contract::with_defaults();
    config.wal.capacity_bytes = byte_count{64_KiB};
    config.wal.prepare_ahead = false;
    // The recovered head, the successor that closes it, and one missing file,
    // which is the rotation's.
    config.wal.retained_files = 3;
    const auto file = config.wal.capacity_bytes.value();
    const auto held = [&] {
        return wal_writer_contract::wal_files_held(files, spec, drive);
    };
    {
        lifecycle::told heard;
        auto engine = made_engine<Clock>(
          files, owner, devices, spec, budgets, config);
        const auto began = co_await drive.lifecycle(engine.start(
          timer, timer.deadlines(), {}, {heard.sink(), {}, {}}, 0));
        take(co_await drive.lifecycle(engine->stop()));
        take(began.failure.outcome());
    }
    // Every spare lost, and room for the one file a restart closes the head
    // with.
    for (const auto& entry :
         take(co_await drive.lifecycle(files.list(directory, {}))).entries())
        take(
          co_await drive.lifecycle(
            files.remove_file(take(local_child_path(directory, entry.name)))));
    take(co_await drive.lifecycle(files.sync_directory(directory)));
    require(
      co_await fill(files, drive, std::optional{file + 48_KiB}),
      "the device was not filled");
    lifecycle::told heard;
    auto engine = made_engine<Clock>(
      files, owner, devices, spec, budgets, config);
    runtime::first_failure failed;
    try {
        const auto began = co_await drive.lifecycle(engine.start(
          timer, timer.deadlines(), {}, {heard.sink(), {}, {}}, 0));
        take(began.failure.outcome());
        require(
          began.wal_spares == 0 && began.wal_spares_unmade != 0,
          "a start with room for one file made a spare");
        // Its segment's window, zero-written while there is room for it.
        require(
          co_await fill(files, drive, std::nullopt),
          "the device's filler was not given back");
        shared_out<Clock>(*engine);
        auto creation = lifecycle::creation(spec, 1);
        creation.writer.preallocation_extension_bytes = {};
        const auto target = take(
          co_await drive.lifecycle(engine->table()->create(creation, work)));
        const auto files_then = (co_await held()).files;
        require(
          co_await fill(files, drive, std::optional<std::uint64_t>{16_KiB}),
          "the device was not filled again");
        auto& append = *engine->append();
        const auto file_of = [&] {
            return take(append.wal_end()).incarnation();
        };
        // Rotations take what spares a reclaim gives back, and then none is
        // left.
        engine->checkpoint()->keep_cutoff();
        std::uint64_t logical = 100;
        bool durable = true;
        while (durable && logical != 400) {
            auto stages = append.append(
              target,
              co_await appends::request(
                appends::child_wire(logical, 1), budgets.appends, work),
              work);
            static_cast<void>(
              co_await drive.lifecycle(std::move(stages.accepted)));
            durable
              = (co_await drive.lifecycle(std::move(stages.result))).status
                == local_append_status::durable;
            if (durable) ++logical;
        }
        const auto head = file_of();
        require(
          !durable && !engine->failure().failed(),
          "a rotation with no spare and no room for a file did not wait, or "
          "failed the shard");
        require(
          (co_await held()).files == files_then
            && local_engine_test_access::control(*engine)
                 ->reserve()
                 .has_value(),
          "a rotation refused for space left part of a file, or gave the "
          "reserve up for a file it cannot hold");
        std::optional<seastar::semaphore_units<>> turn;
        if (rotation_first)
            turn.emplace(
              co_await local_engine_test_access::wal(*engine)->spares().turn());
        require(
          co_await fill(files, drive, std::nullopt),
          "the device's filler was not given back");
        const std::array filesystems{spec.directory.device};
        const auto sampled = [&] {
            static_cast<void>(engine->space_owed(filesystems));
            engine->space_sampled(
              uniform_shares(*engine->placement(), byte_count{1_GiB}));
        };
        // Past the rotation's wait for room, so that the request starts it.
        if (rotation_first)
            co_await lifecycle::pass<Clock>(drive, timer, 110);
        else
            sampled();
        auto next = append.append(
          target,
          co_await appends::request(
            appends::child_wire(logical, 1), budgets.appends, work),
          work);
        if (rotation_first) {
            co_await lifecycle::pass<Clock>(drive, timer, 5);
            sampled();
        }
        turn.reset();
        static_cast<void>(co_await appends::durable_result(next, drive));
        require(
          co_await lifecycle::eventually<Clock>(
            drive, timer, [&] { return engine->wal_shortfall().value() == 0; })
            && file_of() != head
            && (co_await held()).files == config.wal.retained_files,
          "a sample with room did not end the rotation and make the WAL's "
          "files once each");
    } catch (...) {
        failed.observe(std::current_exception());
    }
    failed.observe(co_await drive.lifecycle(engine->stop()));
    take(failed.outcome());
}

// A WAL file nothing reads any more is unlinked when its move in among the
// spares is refused for space, by a running shard's reclaim and by a restart
// that finds a successor's body no rotation took: an unlink needs no room, and
// gives a whole file back. `found(path)` is told the file that is moved next
// and answers whether its move is refused.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer,
  typename Found>
seastar::future<> reclaimed_unlinked_for_space(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  const engine_budgets& budgets,
  Driver drive,
  Timer& timer,
  bool restart,
  Found found) {
    using access = local_engine_test_access;
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    co_await installation_contract::bootstrap(
      files, owner, spec, budgets.metadata, work, drive);
    const std::array devices{spec};
    const auto paths = take(local_paths::make(spec.root));
    auto config = wal_placed();
    config.wal = wal_writer_contract::with_defaults();
    config.wal.capacity_bytes = byte_count{64_KiB};
    config.wal.prepare_ahead = restart;
    const auto held = [&] {
        return wal_writer_contract::wal_files_held(files, spec, drive);
    };
    const auto make = [&] {
        return made_engine<Clock>(files, owner, devices, spec, budgets, config);
    };
    std::vector<recovery_catalog_entry> catalog;
    bool refused = false;
    {
        lifecycle::told heard;
        auto engine = make();
        runtime::first_failure failed;
        try {
            take((co_await drive.lifecycle(engine.start(
                    timer, timer.deadlines(), {}, {heard.sink(), {}, {}}, 0)))
                   .failure.outcome());
            shared_out<Clock>(*engine);
            auto& append = *engine->append();
            auto* wal = access::wal(*engine);
            if (restart) {
                require(
                  co_await drive.lifecycle(wal->successor_made()),
                  "no successor was made ahead");
                refused = found(std::nullopt);
            } else {
                const auto target = take(
                  co_await drive.lifecycle(engine->table()->create(
                    lifecycle::creation(spec, 1), work)));
                const auto head = take(append.wal_end()).incarnation();
                refused = found(std::optional{take(paths.wal(0, head))});
                // Each request is a write of its own, which ends on the WAL's
                // alignment: the head holds no more of them than units.
                const auto units = config.wal.capacity_bytes.value()
                                   / config.wal.alignment.bytes().value();
                for (std::uint64_t logical = 100;
                     take(append.wal_end()).incarnation() == head;
                     ++logical) {
                    require(
                      logical - 100 < units,
                      "the WAL's head did not rotate within its capacity");
                    co_await lifecycle::append_one<Clock>(
                      append,
                      target,
                      logical,
                      1,
                      budgets.appends,
                      work,
                      drive,
                      timer);
                }
                auto& checkpoint = *engine->checkpoint();
                checkpoint.release_marks();
                static_cast<void>(
                  co_await drive.lifecycle(checkpoint.request()));
                require(
                  co_await lifecycle::eventually<Clock>(
                    drive,
                    timer,
                    [&] { return append.retained_wal().files() == 1; })
                    && !take(
                      co_await drive.lifecycle(
                        files.exists(take(paths.wal(0, head))))),
                  "a file below a durable cutoff whose move was refused for "
                  "space was not removed");
                const auto missing = refused ? 1U : 0U;
                require(
                  (co_await held()).files == 4 - missing
                    && engine->wal_shortfall().value()
                         == missing * config.wal.capacity_bytes.value()
                    && !engine->failure().failed(),
                  "an unlinked file of the WAL's is not what it is short of");
            }
        } catch (...) {
            failed.observe(std::current_exception());
        }
        failed.observe(co_await drive.lifecycle(engine->stop()));
        take(failed.outcome());
    }
    if (!restart) co_return;
    lifecycle::told heard;
    auto engine = make();
    runtime::first_failure failed;
    try {
        const auto began = co_await drive.lifecycle(engine.start(
          timer, timer.deadlines(), {}, {heard.sink(), {}, {}}, 0));
        lifecycle::succeeded(
          "a start over a body no rotation took", began.failure.outcome());
        const auto sizes = co_await wal_sizes_at_rest(
          *engine, files, spec, drive);
        require(
          began.state == engine_state::ready
            && sizes.chain.size() + sizes.spares.size() == 4
            && began.wal_spares_unmade == 0,
          "a start whose move of a body among the spares was refused for "
          "space did not make the WAL's files whole");
    } catch (...) {
        failed.observe(std::current_exception());
    }
    failed.observe(co_await drive.lifecycle(engine->stop()));
    take(failed.outcome());
}

// A checkpoint whose bundle is refused for want of space with nothing of it
// visible gives up the control reserve and publishes the same bundle once more
// at once.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer,
  typename Fill>
seastar::future<> bundle_published_in_reserve(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  const engine_budgets& budgets,
  Driver drive,
  Timer& timer,
  Fill fill) {
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    co_await installation_contract::bootstrap(
      files, owner, spec, budgets.metadata, work, drive);
    const std::array devices{spec};
    const auto paths = take(local_paths::make(spec.root));
    const auto reserved = take(paths.reserve(0));
    auto config = wal_placed();
    config.wal = wal_writer_contract::with_defaults();
    config.wal.retained_files = 4;
    lifecycle::told heard;
    auto engine = made_engine<Clock>(
      files, owner, devices, spec, budgets, config);
    runtime::first_failure failed;
    try {
        const auto began = co_await drive.lifecycle(engine.start(
          timer, timer.deadlines(), {}, {heard.sink(), {}, {}}, 0));
        take(began.failure.outcome());
        require(
          began.control_reserve
            && take(co_await drive.lifecycle(files.exists(reserved))),
          "a start whose WAL holds its files did not make the control "
          "reserve");
        shared_out<Clock>(*engine);
        auto& append = *engine->append();
        const auto target = take(
          co_await drive.lifecycle(
            engine->table()->create(lifecycle::creation(spec, 1), work)));
        co_await lifecycle::append_one<Clock>(
          append, target, 100, 1, budgets.appends, work, drive, timer);
        const bool filled = co_await fill(
          files, drive, std::optional<std::uint64_t>{0});
        require(filled, "the device was not filled");
        const auto ran = co_await drive.lifecycle(
          engine->checkpoint()->request());
        const bool left = take(
          co_await drive.lifecycle(files.exists(reserved)));
        require(
          ran && ran->published && !left
            && !engine->checkpoint()->failure().failed(),
          "a checkpoint whose bundle was refused for want of space did not "
          "publish in what the control reserve held");
        require(
          co_await fill(files, drive, std::nullopt),
          "the device's filler was not given back");
    } catch (...) {
        failed.observe(std::current_exception());
    }
    failed.observe(co_await drive.lifecycle(engine->stop()));
    take(failed.outcome());
}

// A failure seal whose decision is refused for want of space fences neither the
// decision log nor the control record, and fails nothing of the shard; asked
// again once the device has room, it decides and seals.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer,
  typename Fill>
seastar::future<> failure_seal_wants_room_for_decision(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  const engine_budgets& budgets,
  Driver drive,
  Timer& timer,
  Fill fill) {
    using access = local_engine_test_access;
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    co_await installation_contract::bootstrap(
      files, owner, spec, budgets.metadata, work, drive);
    const std::array devices{spec};
    const auto a = appends::context(1);
    lifecycle::told heard;
    failures_heard failures;
    auto engine = made_engine<Clock>(
      files, owner, devices, spec, budgets, configuration());
    runtime::first_failure failed;
    try {
        const auto began = co_await drive.lifecycle(engine.start(
          timer,
          timer.deadlines(),
          {},
          {heard.sink(), failures.sink(), {}},
          0));
        take(began.failure.outcome());
        shared_out<Clock>(*engine);
        auto& table = *engine->table();
        auto& checkpoint = *engine->checkpoint();
        checkpoint.release_marks();
        static_cast<void>(take(co_await drive.lifecycle(checkpoint.request())));
        const auto target = take(
          co_await drive.lifecycle(
            table.create(lifecycle::creation(spec, 1), work)));
        for (std::uint64_t logical = 100; logical != 102; ++logical)
            co_await lifecycle::append_one<Clock>(
              *engine->append(),
              target,
              logical,
              1,
              budgets.appends,
              work,
              drive,
              timer);
        require(
          table.fail(
            a,
            lifecycle::file_failure_of(runtime::file_failure_detail::no_space))
            == std::optional{segment_failure_kind::space},
          "a segment that met no space did not fail for its space");
        co_await lifecycle::left_append_owner<Clock>(table, a, drive, timer);
        const auto end = *table.failed_boundary(a)->sealable;
        const bool filled = co_await fill(
          files, drive, std::optional<std::uint64_t>{0});
        require(filled, "the device was not filled");
        const auto refused = co_await drive.lifecycle(
          table.seal_failed(a, end, 1));
        const auto& why = refused.failure.error();
        const auto* log = access::decisions(*engine);
        require(
          !refused.decided && !refused.sealed && refused.room_wanted && why
            && refuses_space(*why) && !log->fenced() && failures.reports.empty()
            && !engine->failure().failed()
            && table.life(a) == segment_life::failed,
          "a failure seal whose decision was refused for want of space "
          "fenced the decision log or the control record, failed the shard, "
          "or did not answer that it wants room");
        const bool emptied = co_await fill(files, drive, std::nullopt);
        require(emptied, "the device's filler was not given back");
        const auto again = co_await drive.lifecycle(
          table.seal_failed(a, end, 1));
        lifecycle::succeeded(
          "a failure seal asked again", again.failure.outcome());
        require(
          again.decided && again.sealed && again.expected
            && table.life(a) == segment_life::sealed,
          "a failure seal asked again with room did not decide and seal");
    } catch (...) {
        failed.observe(std::current_exception());
    }
    failed.observe(co_await drive.lifecycle(engine->stop()));
    take(failed.outcome());
}

// A body a WAL abandons whole after its flush is refused for want of space is
// kept among its spares and made a later file of, and what is acknowledged in
// that file survives a crash.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer,
  typename Fill,
  typename Found,
  typename Same,
  typename Crash>
seastar::future<> abandoned_body_reused(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  const engine_budgets& budgets,
  Driver drive,
  Timer& timer,
  Fill fill,
  Found found,
  Same same,
  Crash crash) {
    using access = local_engine_test_access;
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    co_await installation_contract::bootstrap(
      files, owner, spec, budgets.metadata, work, drive);
    const std::array devices{spec};
    const auto paths = take(local_paths::make(spec.root));
    const auto a = appends::context(1);
    auto config = wal_placed();
    config.wal = wal_writer_contract::with_defaults();
    config.wal.capacity_bytes = byte_count{64_KiB};
    config.wal.prepare_ahead = true;
    config.wal.retained_files = 4;
    const auto make = [&] {
        return made_engine<Clock>(files, owner, devices, spec, budgets, config);
    };
    {
        lifecycle::told heard;
        auto engine = make();
        runtime::first_failure failed;
        try {
            take((co_await drive.lifecycle(engine.start(
                    timer, timer.deadlines(), {}, {heard.sink(), {}, {}}, 0)))
                   .failure.outcome());
        } catch (...) {
            failed.observe(std::current_exception());
        }
        failed.observe(co_await drive.lifecycle(engine->stop()));
        take(failed.outcome());
    }
    const auto directory = take(paths.spares(0, local_spare_kind::wal));
    {
        const auto listed = take(
          co_await drive.lifecycle(files.list(directory, {})));
        require(listed.entries().size() > 1, "the WAL kept no spares to lose");
        for (std::size_t i = 1; i != listed.entries().size(); ++i)
            take(
              co_await drive.lifecycle(files.remove_file(
                take(local_child_path(directory, listed.entries()[i].name)))));
        take(co_await drive.lifecycle(files.sync_directory(directory)));
    }
    if (!co_await fill(
          files,
          drive,
          std::optional{config.wal.capacity_bytes.value() - 16_KiB}))
        co_return;
    std::uint64_t logical = 100;
    bool armed = false;
    {
        lifecycle::told heard;
        auto engine = make();
        runtime::first_failure failed;
        bool crashed = false;
        try {
            const auto began = co_await drive.lifecycle(engine.start(
              timer, timer.deadlines(), {}, {heard.sink(), {}, {}}, 0));
            take(began.failure.outcome());
            require(
              began.restarted && began.wal_spares_unmade != 0,
              "a start with no room for the spares it lost made one");
            const bool emptied = co_await fill(files, drive, std::nullopt);
            require(emptied, "the device's filler was not given back");
            shared_out<Clock>(*engine);
            const auto target = take(
              co_await drive.lifecycle(
                engine->table()->create(lifecycle::creation(spec, 1), work)));
            auto& append = *engine->append();
            auto* wal = access::wal(*engine);
            const auto file_of = [&] {
                return take(append.wal_end()).incarnation();
            };
            const auto rotated = [&]() -> seastar::future<> {
                const auto head = file_of();
                while (file_of() == head && logical != 4100)
                    co_await lifecycle::append_one<Clock>(
                      append,
                      target,
                      logical++,
                      1,
                      budgets.appends,
                      work,
                      drive,
                      timer);
                require(file_of() != head, "the WAL did not rotate");
            };
            co_await rotated();
            const bool ahead = co_await wal->successor_made();
            std::optional<runtime::file_path> body;
            const auto buckets = take(paths.buckets(0, local_bucket_kind::wal));
            const auto listed = take(
              co_await drive.lifecycle(files.list(buckets, {})));
            for (const auto& bucket : listed.entries()) {
                const auto at = take(local_child_path(buckets, bucket.name));
                const auto inside = take(
                  co_await drive.lifecycle(files.list(at, {})));
                for (const auto& entry : inside.entries())
                    if (!entry.name.value().ends_with(".wal"))
                        body = take(local_child_path(at, entry.name));
            }
            armed = found(body);
            if (armed) {
                require(
                  !ahead && wal->spares().size() != 0,
                  "a body made ahead whose flush failed for want of space was "
                  "not kept among the spares whole");
                // Spares are taken oldest first, each under a new name.
                const auto head_is_body = [&] {
                    return same(take(paths.wal(0, file_of())));
                };
                for (std::uint32_t i = 0;
                     i != config.wal.retained_files && !head_is_body();
                     ++i)
                    co_await rotated();
                require(
                  head_is_body(),
                  "no rotation made a file of the body abandoned whole");
            } else {
                require(
                  ahead && body, "no successor was made ahead of a fresh file");
                co_await rotated();
            }
            for (int i = 0; i != 4; ++i)
                co_await lifecycle::append_one<Clock>(
                  append,
                  target,
                  logical++,
                  1,
                  budgets.appends,
                  work,
                  drive,
                  timer);
            crashed = true;
            co_await crash(*engine);
        } catch (...) {
            failed.observe(std::current_exception());
        }
        if (!crashed) failed.observe(co_await drive.lifecycle(engine->stop()));
        take(failed.outcome());
    }
    lifecycle::told heard;
    auto engine = make();
    runtime::first_failure failed;
    try {
        const std::array catalog{listed(1)};
        const auto began = co_await drive.lifecycle(engine.start(
          timer, timer.deadlines(), catalog, {heard.sink(), {}, {}}, 0));
        take(began.failure.outcome());
        const auto boundary = engine->table()->recovered_boundary(a);
        require(
          began.state == engine_state::ready && began.recovered == 1 && boundary
            && boundary->logical_end.value() == logical,
          "a batch acknowledged in a WAL file made of an abandoned body did "
          "not survive a crash");
    } catch (...) {
        failed.observe(std::current_exception());
    }
    failed.observe(co_await drive.lifecycle(engine->stop()));
    take(failed.outcome());
}

// When making a successor of a spare fails for a reason that is not its
// device's, the spare goes back among the spares whole and the rotation is
// refused as pressure: no fresh file is made beside the spares it kept.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer,
  typename Found>
seastar::future<> spare_refused_keeps_count(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  const engine_budgets& budgets,
  Driver drive,
  Timer& timer,
  Found found) {
    using access = local_engine_test_access;
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    co_await installation_contract::bootstrap(
      files, owner, spec, budgets.metadata, work, drive);
    const std::array devices{spec};
    const auto paths = take(local_paths::make(spec.root));
    auto config = wal_placed();
    config.wal = wal_writer_contract::with_defaults();
    config.wal.capacity_bytes = byte_count{64_KiB};
    config.wal.prepare_ahead = false;
    config.wal.retained_files = 4;
    lifecycle::told heard;
    auto engine = made_engine<Clock>(
      files, owner, devices, spec, budgets, config);
    runtime::first_failure failed;
    try {
        take((co_await drive.lifecycle(engine.start(
                timer, timer.deadlines(), {}, {heard.sink(), {}, {}}, 0)))
               .failure.outcome());
        shared_out<Clock>(*engine);
        auto creation = lifecycle::creation(spec, 1);
        creation.writer.preallocation_extension_bytes = {};
        const auto target = take(
          co_await drive.lifecycle(engine->table()->create(creation, work)));
        auto& append = *engine->append();
        auto* wal = access::wal(*engine);
        const auto spares = take(paths.spares(0, local_spare_kind::wal));
        const auto held = [&]() -> seastar::future<std::size_t> {
            std::size_t count
              = take(co_await drive.lifecycle(files.list(spares, {})))
                  .entries()
                  .size();
            const auto buckets = take(paths.buckets(0, local_bucket_kind::wal));
            const auto listed = take(
              co_await drive.lifecycle(files.list(buckets, {})));
            for (const auto& bucket : listed.entries())
                count += take(
                           co_await drive.lifecycle(files.list(
                             take(local_child_path(buckets, bucket.name)), {})))
                           .entries()
                           .size();
            co_return count;
        };
        require(
          co_await held() == config.wal.retained_files,
          "a WAL that holds its files did not hold its limit from its start");
        std::vector<runtime::file_path> kept;
        for (const auto& entry :
             take(co_await drive.lifecycle(files.list(spares, {}))).entries())
            kept.push_back(take(local_child_path(spares, entry.name)));
        const bool armed = found(kept);
        // Nothing is reclaimed while the cutoff is held.
        std::optional<checkpoint_hold> hold;
        hold.emplace(
          take(co_await drive.lifecycle(engine->checkpoint()->hold_cutoff())));
        const auto taken = wal->statistics().spares_taken;
        const auto head = take(append.wal_end()).incarnation();
        std::uint64_t logical = 100;
        for (std::uint32_t refused = 0;
             take(append.wal_end()).incarnation() == head && logical != 4100;) {
            const auto outcome = co_await appends::settle(
              append.append(
                target,
                co_await appends::request(
                  appends::child_wire(logical, 1), budgets.appends, work),
                work),
              drive);
            if (outcome.status == local_append_status::durable) {
                ++logical;
                co_await appends::covered<Clock>(append, drive, timer);
                continue;
            }
            require(
              outcome.status == local_append_status::not_written
                && ++refused != 16,
              "a request beside a refused rotation was written uncertain, or "
              "the rotation was refused for good");
        }
        require(
          take(append.wal_end()).incarnation() != head
            && !engine->failure().failed(),
          "the WAL did not rotate");
        require(
          !armed || wal->statistics().spares_taken > taken + 1,
          "a rotation whose spare was refused did not take a spare again");
        require(
          co_await held() == config.wal.retained_files,
          "a rotation whose spare was refused made a fresh file while the "
          "spare went back whole: the shard held more WAL files than its "
          "limit");
        hold.reset();
    } catch (...) {
        failed.observe(std::current_exception());
    }
    failed.observe(co_await drive.lifecycle(engine->stop()));
    take(failed.outcome());
}

// A segment prepared and never activated is taken in as prepared by a restart;
// listed so again once it was written, it is a conflict and nothing is changed.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer>
seastar::future<> prepared_restarted(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  const engine_budgets& budgets,
  Driver drive,
  Timer& timer) {
    using engine_type = local_engine<Backend, Owner, Clock>;
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    co_await installation_contract::bootstrap(
      files, owner, spec, budgets.metadata, work, drive);
    const std::array devices{spec};
    const auto a = appends::context(1);
    auto prepared = listed(1);
    prepared.logical_origin.reset();
    const std::array catalog{prepared};
    const auto life = [&](
                        std::span<const recovery_catalog_entry> catalogued,
                        auto body) -> seastar::future<> {
        lifecycle::told heard;
        auto engine = made_engine<Clock>(
          files, owner, devices, spec, budgets, configuration());
        runtime::first_failure failed;
        try {
            const auto began = co_await drive.lifecycle(engine.start(
              timer, timer.deadlines(), catalogued, {heard.sink(), {}, {}}, 0));
            take(began.failure.outcome());
            co_await body(*engine, began);
        } catch (...) {
            failed.observe(std::current_exception());
        }
        failed.observe(co_await drive.lifecycle(engine->stop()));
        take(failed.outcome());
    };

    co_await life(
      {}, [&](engine_type& engine, const engine_start&) -> seastar::future<> {
          shared_out<Clock>(engine);
          take(
            co_await drive.lifecycle(
              engine.table()->prepare(lifecycle::creation(spec, 1), work)));
          require(
            engine.table()->life(a) == segment_life::prepared,
            "a prepared segment was not held as prepared");
      });
    co_await life(
      catalog,
      [&](engine_type& engine, const engine_start& began) -> seastar::future<> {
          require(
            began.state == engine_state::ready && began.prepared == 1
              && began.conflicts == 0
              && engine.table()->life(a) == segment_life::prepared,
            "a restart did not take in a segment prepared and never "
            "activated");
          shared_out<Clock>(engine);
          const auto target = take(
            co_await drive.lifecycle(engine.table()->activate(
              a, {.logical_origin = appends::segment_origin()}, work)));
          co_await lifecycle::append_one<Clock>(
            *engine.append(),
            target,
            100,
            1,
            budgets.appends,
            work,
            drive,
            timer);
      });
    co_await life(
      catalog,
      [&](engine_type&, const engine_start& began) -> seastar::future<> {
          require(
            began.state == engine_state::recovering && began.prepared == 1
              && began.conflicts == 1
              && began.place == engine_place{.segment = a},
            "a segment listed as never activated that was written was taken "
            "in as prepared, or not named");
          co_return;
      });
}

// A shard whose appends' budget holds fewer writable segments than it is
// configured for takes and reports as many as the budget holds.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer>
seastar::future<> derived_segments(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  const engine_budgets& budgets,
  Driver drive,
  Timer& timer) {
    using fitting = local_engine_fitting<Backend, Owner, Clock>;
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    co_await installation_contract::bootstrap(
      files, owner, spec, budgets.metadata, work, drive);
    const std::array devices{spec};
    auto config = configuration();
    {
        // The streams a shard serves are those asked for, as far as their
        // pins fit an eighth of the readers' budget; every root and
        // generation may have what they and the loads pin. More streams than
        // any shard may serve are refused before anything is opened.
        auto streams = config;
        const auto served = [&](std::optional<std::uint32_t> asked) {
            streams.consume_streams = asked;
            return take(fitting::served_streams(budgets.readers, streams));
        };
        const auto held = budgets.readers.limits();
        const auto pin
          = take(reservation_cost(budgets.readers, local_pin_bytes)).value();
        const auto most = std::min<std::uint64_t>(
          held.bytes.value() / fitting::stream_share
            / (fitting::table_type::stream_pins * pin),
          held.tasks / fitting::stream_share
            / fitting::table_type::stream_pins);
        require(
          most > 1 && served(1) == 1 && served(std::nullopt) == most
            && served(maximum_consume_streams) == most,
          "a shard's streams are not those its readers' budget holds the "
          "pins of");
        const auto fitted = fitted_on<fitting>(budgets, config);
        require(
          fitted.consume_streams == std::optional<std::uint32_t>(most)
            && fitted.table.readers.maximum_pins
                 >= 2 * (most + fitted.cache.load_slots) + 8
            && fitting::reader_pins(
                 maximum_consume_streams, maximum_cache_load_slots)
                 == maximum_reader_pins,
          "a shard's pin bound does not hold its streams' and its loads' "
          "pins");
        streams.consume_streams = maximum_consume_streams + 1;
        const std::array devices{spec};
        auto refused = engine_on<Clock>(
          files, owner, devices, spec, budgets, streams);
        require(
          !refused && refused.error().code() == errc::invalid_argument,
          "more streams than any shard may serve were not refused");
    }
    config.table.maximum_writable = 64;
    // The handle credits left after the WAL's, every seal slot's and each
    // creation's, at an idle segment's for each.
    const auto credits
      = (budgets.appends.limits().handles - config.reserved_append_handles
         - config.table.maximum_seals * segment_seal_handles
         - config.table.maximum_creations * segment_creation_handles)
        / segment_writer_handles(config.writer);
    lifecycle::told heard;
    auto engine = take(
      engine_on<Clock>(files, owner, devices, spec, budgets, config));
    runtime::first_failure failed;
    try {
        const auto began = co_await drive.lifecycle(engine.start(
          timer, timer.deadlines(), {}, {heard.sink(), {}, {}}, 0));
        take(began.failure.outcome());
        require(
          began.state == engine_state::ready && began.segments != 0
            && began.segments <= credits && began.segments < 64,
          "a shard did not take the writable segments its budget holds");
        // A share is trusted for a few seconds, so it is handed before each
        // creation, as the process's sampler keeps it fresh.
        for (std::uint32_t generation = 1; generation <= began.segments;
             ++generation) {
            shared_out<Clock>(*engine);
            static_cast<void>(take(
              co_await drive.lifecycle(engine->table()->create(
                lifecycle::creation(spec, generation), work))));
        }
        seastar::abort_source never;
        codec::cooperative_work apart{codec::limits::defaults(), never};
        shared_out<Clock>(*engine);
        auto over = engine->table()->create(
          lifecycle::creation(spec, began.segments + 1), apart);
        using access = segment_table_test_access;
        require(
          !over.available()
            && access::waiters(*engine->table(), access::bound::writable) == 1,
          "a shard made more writable segments than it reported");
        shared_out<Clock>(*engine);
        take(
          (co_await drive.lifecycle(engine->table()->seal(appends::context(1))))
            .failure.outcome());
        static_cast<void>(take(co_await drive.lifecycle(std::move(over))));
    } catch (...) {
        failed.observe(std::current_exception());
    }
    failed.observe(co_await drive.lifecycle(engine->stop()));
    take(failed.outcome());
}

// A shard at its default width takes its 1,024 writable segments and 1,024 more
// prepared, and restarts with each; a catalog one longer than a restart reads
// is refused before anything is read. They take their whole bounds: so many
// windows are gigabytes of zeros, and no step is what it is about.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer>
seastar::future<> wide_shard(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  const engine_budgets& budgets,
  Driver drive,
  Timer& timer) {
    using engine_type = local_engine<Backend, Owner, Clock>;
    constexpr std::uint32_t width = 1024;
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    co_await installation_contract::bootstrap(
      files, owner, spec, budgets.metadata, work, drive);
    const std::array devices{spec};
    auto config = configuration();
    config.table.maximum_writable = width;
    config.table.maximum_prepared = width;
    config.append.maximum_segments = width;
    const auto life = [&](
                        std::span<const recovery_catalog_entry> catalogued,
                        auto body) -> seastar::future<> {
        lifecycle::told heard;
        auto engine = made_engine<Clock>(
          files, owner, devices, spec, budgets, config);
        runtime::first_failure failed;
        try {
            const auto began = co_await drive.lifecycle(engine.start(
              timer, timer.deadlines(), catalogued, {heard.sink(), {}, {}}, 0));
            co_await body(*engine, began);
        } catch (...) {
            failed.observe(std::current_exception());
        }
        failed.observe(co_await drive.lifecycle(engine->stop()));
        take(failed.outcome());
    };

    co_await life(
      {},
      [&](engine_type& engine, const engine_start& began) -> seastar::future<> {
          take(began.failure.outcome());
          require(
            began.state == engine_state::ready && began.segments == width,
            "a shard did not take the writable segments it is configured "
            "for");
          for (std::uint32_t generation = 1; generation <= width;
               ++generation) {
              shared_out<Clock>(engine, byte_count{std::uint64_t{1} << 50U});
              const auto target = take(
                co_await drive.lifecycle(engine.table()->create(
                  lifecycle::whole_bound_creation(spec, generation), work)));
              co_await lifecycle::append_one<Clock>(
                *engine.append(),
                target,
                100,
                generation,
                budgets.appends,
                work,
                drive,
                timer);
          }
          for (std::uint32_t generation = width + 1; generation <= 2 * width;
               ++generation) {
              shared_out<Clock>(engine, byte_count{std::uint64_t{1} << 50U});
              take(
                co_await drive.lifecycle(engine.table()->prepare(
                  lifecycle::whole_bound_creation(spec, generation), work)));
          }
          // Every writable owner writes its open run's footer as it
          // closes: the table closes them 128 at a time, not one by one. An
          // owner is gone, and counted no more, before its close has
          // returned: seen between two tasks, they are near the bound, and
          // never past it.
          auto& table = *engine.table();
          constexpr auto at_once = engine_type::table_type::parallel_closes;
          static_assert(at_once == 128);
          auto closing = table.close();
          std::size_t most = 0;
          for (std::uint32_t i = 0; i != 10'000 && !closing.available(); ++i) {
              most = std::max(most, segment_table_test_access::closing(table));
              co_await seastar::yield();
          }
          take(co_await drive.lifecycle(std::move(closing)));
          require(
            table.size() == 0 && most > at_once / 2 && most <= at_once,
            "a table's close did not close its owners 128 at a time");
      });

    std::vector<recovery_catalog_entry> catalog;
    catalog.reserve(maximum_recovery_catalog + 1);
    for (std::uint32_t generation = 1; generation <= width; ++generation)
        catalog.push_back(listed(generation));
    for (std::uint32_t generation = width + 1; generation <= 2 * width;
         ++generation) {
        auto prepared = listed(generation);
        prepared.logical_origin.reset();
        catalog.push_back(std::move(prepared));
    }
    co_await life(
      catalog,
      [&](engine_type&, const engine_start& began) -> seastar::future<> {
          take(began.failure.outcome());
          require(
            began.state == engine_state::ready && began.restarted
              && began.recovered == width && began.adoptable == 0
              && began.prepared == width && began.conflicts == 0,
            "a restart did not take in every segment its catalog lists");
          co_return;
      });

    while (catalog.size() <= maximum_recovery_catalog)
        catalog.push_back(listed(catalog.size() + 1));
    co_await life(
      catalog,
      [&](engine_type&, const engine_start& began) -> seastar::future<> {
          const auto refused = began.failure.outcome();
          require(
            began.state != engine_state::ready && !refused
              && refused.error().code() == errc::out_of_range,
            "a catalog longer than one restart reads was not refused");
          co_return;
      });
}

// A shard on its plan's budgets reads its sealed segments back: as many open
// at once as the engine was fitted to keep, one of them through its seal, and
// then a read in every one of the cache's load slots, beside the pins of every
// other consume stream the shard serves. Nothing is refused for want of the
// readers' budget, whose cache keeps what it was given throughout. `streams`
// funds the sessions' own buffers.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer>
seastar::future<> reads_on_the_plan(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  const engine_budgets& budgets,
  workload_budget& streams,
  const local_engine_config& config,
  Driver drive,
  Timer& timer) {
    using fitting = local_engine_fitting<Backend, Owner, Clock>;
    seastar::abort_source abort;
    codec::cooperative_work work{config.policy, abort};
    co_await installation_contract::bootstrap(
      files, owner, spec, budgets.metadata, work, drive);
    const std::array devices{spec};
    const auto fitted = fitted_on<fitting>(budgets, config);
    const std::uint64_t open = fitted.table.maximum_open_sealed;
    const std::uint64_t slots = fitted.cache.load_slots;
    std::printf(
      "reads on the plan: readers %" PRIu64 ", cache %" PRIu64 ", %" PRIu64
      " sealed segments open, %" PRIu64 " load slots\n",
      budgets.readers.limits().bytes.value(),
      fitted.cache.capacity.value(),
      open,
      slots);
    lifecycle::told heard;
    auto engine = take(
      engine_on<Clock>(files, owner, devices, spec, budgets, config));
    runtime::first_failure failed;
    std::vector<segment_reader> sessions;
    sessions.reserve(open);
    std::optional<workload_reservation> others;
    try {
        const auto began = co_await drive.lifecycle(engine.start(
          timer, timer.deadlines(), {}, {heard.sink(), {}, {}}, 0));
        take(began.failure.outcome());
        auto& table = *engine->table();
        others.emplace(take(budgets.readers.try_reserve(
          byte_count{
            (*fitted.consume_streams - open)
            * std::uint64_t{fitting::table_type::stream_pins}
            * take(reservation_cost(budgets.readers, local_pin_bytes))
                .value()})));
        std::vector<seastar::lw_shared_ptr<const sealed_segment_expectation>>
          sealed;
        sealed.reserve(open);
        for (std::uint64_t generation = 1; generation <= open; ++generation) {
            shared_out<Clock>(*engine);
            const auto target = take(
              co_await drive.lifecycle(
                table.create(lifecycle::creation(spec, generation), work)));
            co_await lifecycle::append_one<Clock>(
              *engine->append(),
              target,
              100,
              generation,
              budgets.appends,
              work,
              drive,
              timer);
            const auto context = appends::context(generation);
            if (generation == 1)
                sessions.push_back(take(
                  co_await drive.lifecycle(table.open_session(
                    context, lifecycle::sight(200), streams, work))));
            const auto outcome = co_await drive.lifecycle(table.seal(context));
            take(outcome.failure.outcome());
            require(
              static_cast<bool>(outcome.expected),
              "a seal gave nothing to open its segment against");
            sealed.push_back(outcome.expected);
        }
        require(
          !sessions.front().revoked(),
          "a seal ended its segment's session for want of the readers' "
          "budget");
        for (std::uint64_t generation = 2; generation <= open; ++generation)
            sessions.push_back(take(
              co_await drive.lifecycle(table.open_session(
                appends::context(generation),
                lifecycle::sight(200),
                streams,
                work,
                sealed[generation - 1].get()))));
        // With none loading, what the open segments and every stream pin is
        // within what the plan counts for it beside the owners.
        auto open_only = fitted.table;
        open_only.maximum_seals = 0;
        const auto counted = take(
          fitting::table_type::reads_charge(
            budgets.readers, open_only, 0, *fitted.consume_streams));
        const auto owned = take(
          fitting::fitted_charge(budgets.appends, budgets.readers, fitted));
        const auto idle = budgets.readers.snapshot();
        std::printf(
          "reads on the plan: %" PRIu64 " of %" PRIu64
          " bytes with none loading\n",
          idle.bytes - owned.readers.value(),
          counted.bytes.value());
        require(
          idle.bytes <= owned.readers.value() + counted.bytes.value(),
          "open sealed segments held more than their plan counts");
        // Asked together and driven only then: each slot holds a load while
        // the other reads wait for one.
        seastar::abort_source asking;
        std::vector<seastar::future<segment_read>> reads;
        reads.reserve(open);
        for (auto& session : sessions)
            reads.push_back(session.read(
              {{model::range_logical_end{100}, std::nullopt},
               byte_count{1_MiB},
               true},
              asking));
        const auto loading = budgets.readers.snapshot();
        // Every read ends before any is judged.
        std::vector<segment_read> read;
        read.reserve(open);
        for (auto& asked : reads)
            read.push_back(co_await drive.lifecycle(std::move(asked)));
        for (const auto& given : read) {
            if (given.error)
                take(runtime::result<void>{runtime::failure(*given.error)});
            require(
              lifecycle::begins(given, {100}),
              "a sealed segment did not read back");
        }
        const auto held = budgets.readers.snapshot();
        std::printf(
          "reads on the plan: peak %" PRIu64 " of %" PRIu64 " bytes, %" PRIu64
          " of %" PRIu32 " tasks, %" PRIu64 " of %" PRIu32 " handles, %" PRIu64
          " refused; %" PRIu64 " tasks with the loads asked\n",
          held.peak_bytes,
          budgets.readers.limits().bytes.value(),
          held.peak_tasks,
          budgets.readers.limits().tasks,
          held.peak_handles,
          budgets.readers.limits().handles,
          held.rejected,
          loading.tasks);
        require(
          held.rejected == 0,
          "the readers' budget refused something its plan holds");
    } catch (...) {
        failed.observe(std::current_exception());
    }
    sessions.clear();
    others.reset();
    failed.observe(co_await drive.lifecycle(engine->stop()));
    take(failed.outcome());
    budgets.require_released();
}

// What a restart over `width` segments has yet to finish, read after each
// `step` of it: the catalog's size as it begins, never rising from one step to
// the next, and 0 once it has ended. step(pending) lets the start run on, false
// once it has ended.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer,
  typename Step>
seastar::future<> start_remaining_falls(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  const engine_budgets& budgets,
  Driver drive,
  Timer& timer,
  std::uint32_t width,
  Step step) {
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    co_await installation_contract::bootstrap(
      files, owner, spec, budgets.metadata, work, drive);
    const std::array devices{spec};
    auto config = configuration();
    config.table.maximum_writable = width;
    config.append.maximum_segments = width;
    const auto make = [&] {
        return made_engine<Clock>(files, owner, devices, spec, budgets, config);
    };
    {
        lifecycle::told heard;
        auto engine = make();
        runtime::first_failure failed;
        try {
            const auto began = co_await drive.lifecycle(engine.start(
              timer, timer.deadlines(), {}, {heard.sink(), {}, {}}, 0));
            take(began.failure.outcome());
            require(
              engine->start_remaining() == 0,
              "a shard with nothing to restart has work left");
            for (std::uint32_t generation = 1; generation <= width;
                 ++generation) {
                shared_out<Clock>(*engine, byte_count{std::uint64_t{1} << 50U});
                const auto target = take(
                  co_await drive.lifecycle(engine->table()->create(
                    lifecycle::whole_bound_creation(spec, generation), work)));
                co_await lifecycle::append_one<Clock>(
                  *engine->append(),
                  target,
                  100,
                  generation,
                  budgets.appends,
                  work,
                  drive,
                  timer);
            }
        } catch (...) {
            failed.observe(std::current_exception());
        }
        failed.observe(co_await drive.lifecycle(engine->stop()));
        take(failed.outcome());
    }
    std::vector<recovery_catalog_entry> catalog;
    catalog.reserve(width);
    for (std::uint32_t generation = 1; generation <= width; ++generation)
        catalog.push_back(listed(generation));
    lifecycle::told heard;
    auto engine = make();
    runtime::first_failure failed;
    try {
        auto starting = engine.start(
          timer, timer.deadlines(), catalog, {heard.sink(), {}, {}}, 0);
        const auto whole = engine->start_remaining();
        // Whether the count rose at all, and fell while the start still ran.
        bool rose = false, fell = false;
        for (auto last = whole; co_await step(starting);) {
            const auto left = engine->start_remaining();
            rose = rose || left > last;
            fell = fell || (!starting.available() && left < width);
            last = left;
        }
        const auto began = co_await drive.lifecycle(std::move(starting));
        take(began.failure.outcome());
        require(
          began.state == engine_state::ready && began.recovered == width,
          "a restart did not take in every segment its catalog lists");
        require(
          whole == width && !rose && engine->start_remaining() == 0,
          "what a restart had left did not fall from its catalog's size to 0");
        require(fell, "what a restart had left fell only once it ended");
    } catch (...) {
        failed.observe(std::current_exception());
    }
    failed.observe(co_await drive.lifecycle(engine->stop()));
    take(failed.outcome());
}

// A data device failing under a shard at its default width: every segment's
// seal decides, none refused for the log's room, and the next start carries out
// and retires each decision.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer>
seastar::future<> wide_device_failure(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  const engine_budgets& budgets,
  Driver drive,
  Timer& timer) {
    using engine_type = local_engine<Backend, Owner, Clock>;
    constexpr std::uint32_t width = 1024;
    static_assert(
      width > (maximum_contiguous_allocation_bytes - 64)
                / sizeof(recovery_decision_record));
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    co_await installation_contract::bootstrap(
      files, owner, spec, budgets.metadata, work, drive);
    const std::array devices{spec};
    auto config = configuration();
    config.table.maximum_writable = width;
    config.append.maximum_segments = width;
    // A decision a block of identities, not a control update for each four.
    config.id_block = width;
    const auto life = [&](
                        std::span<const recovery_catalog_entry> catalogued,
                        auto body) -> seastar::future<> {
        lifecycle::told heard;
        auto engine = made_engine<Clock>(
          files, owner, devices, spec, budgets, config);
        runtime::first_failure failed;
        try {
            const auto began = co_await drive.lifecycle(engine.start(
              timer, timer.deadlines(), catalogued, {heard.sink(), {}, {}}, 0));
            co_await body(*engine, began);
        } catch (...) {
            failed.observe(std::current_exception());
        }
        failed.observe(co_await drive.lifecycle(engine->stop()));
        take(failed.outcome());
    };

    co_await life(
      {},
      [&](engine_type& engine, const engine_start& began) -> seastar::future<> {
          take(began.failure.outcome());
          require(
            began.state == engine_state::ready && began.segments == width,
            "a shard did not take the writable segments it is configured "
            "for");
          for (std::uint32_t generation = 1; generation <= width;
               ++generation) {
              shared_out<Clock>(engine, byte_count{std::uint64_t{1} << 50U});
              const auto target = take(
                co_await drive.lifecycle(engine.table()->create(
                  lifecycle::whole_bound_creation(spec, generation), work)));
              co_await lifecycle::append_one<Clock>(
                *engine.append(),
                target,
                100,
                generation,
                budgets.appends,
                work,
                drive,
                timer);
          }
          runtime::first_failure device;
          device.observe(
            runtime::make_file_error(
              errc::io_failure, runtime::file_failure_detail::device_io));
          auto& table = *engine.table();
          for (std::uint32_t generation = 1; generation <= width;
               ++generation) {
              const auto of = appends::context(generation);
              require(
                table.fail(of, device)
                  == std::optional{segment_failure_kind::device},
                "a device failure is not of its device");
          }
          for (std::uint32_t generation = 1; generation <= width;
               ++generation) {
              const auto of = appends::context(generation);
              co_await lifecycle::left_append_owner<Clock>(
                table, of, drive, timer);
              const auto end
                = table.failed_boundary(of)->reported->covered.bytes().end();
              const auto decided = co_await drive.lifecycle(
                table.seal_failed(of, end, generation));
              lifecycle::succeeded(
                "a device's decision", decided.failure.outcome());
              require(
                decided.decided
                  && decided.decided->status
                       == recovery_decision_status::created
                  && !decided.sealed,
                "a failed device's segment was not decided");
          }
      });

    std::vector<recovery_catalog_entry> catalog;
    catalog.reserve(width);
    for (std::uint32_t generation = 1; generation <= width; ++generation)
        catalog.push_back(listed(generation));
    co_await life(
      catalog,
      [&](engine_type&, const engine_start& began) -> seastar::future<> {
          take(began.failure.outcome());
          require(
            began.state == engine_state::ready && began.restarted
              && began.executed == width && began.sealing == 0
              && began.retired == width && began.recovered == 0
              && began.found_sealed.size() == width,
            "a restart did not carry out and retire every decision its "
            "segments waited for");
          co_return;
      });
}

// At the appends budget's floor every idle writable segment takes a request
// holding admission units, none refused for a budget, since no preparation,
// segment group or WAL group takes a decode allowance. Each segment's first
// group extends the zeros ahead of it, and an extension takes nothing of the
// budget.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer>
seastar::future<> floor_shard(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  const engine_budgets& budgets,
  Driver drive,
  Timer& timer) {
    constexpr std::uint32_t wave = 64;
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    co_await installation_contract::bootstrap(
      files, owner, spec, budgets.metadata, work, drive);
    const std::array devices{spec};
    auto config = configuration();
    config.table.maximum_writable = 1024;
    config.append.maximum_segments = 1024;
    config.append.maximum_requests = wave;
    config.append.admission_bytes = byte_count{16_MiB};
    config.writer.admission.working_bytes = byte_count{8_MiB};
    config.append.writers = config.writer.admission;
    auto engine = take(
      engine_on<Clock>(files, owner, devices, spec, budgets, config));
    lifecycle::told heard;
    runtime::first_failure failed;
    std::uint32_t written = 0;
    try {
        const auto began = co_await drive.lifecycle(engine.start(
          timer, timer.deadlines(), {}, {heard.sink(), {}, {}}, 0));
        take(began.failure.outcome());
        require(
          began.state == engine_state::ready && began.segments > wave
            && began.segments < 1024,
          "a shard at the floor did not keep its budget's writable count");
        std::vector<local_append_target> targets;
        targets.reserve(began.segments);
        for (std::uint32_t generation = 1; generation <= began.segments;
             ++generation) {
            shared_out<Clock>(*engine, byte_count{std::uint64_t{1} << 50U});
            auto creation = lifecycle::creation(spec, generation);
            creation.writer.admission.working_bytes = byte_count{8_MiB};
            targets.push_back(take(
              co_await drive.lifecycle(
                engine->table()->create(std::move(creation), work))));
        }
        written = began.segments;
        auto& append = *engine->append();
        for (std::size_t first = 0; first < targets.size(); first += wave) {
            const auto last = std::min(targets.size(), first + wave);
            // As a shard's sampler does: an extension is promised its space.
            shared_out<Clock>(*engine, byte_count{std::uint64_t{1} << 50U});
            // One account per request in flight.
            std::deque<codec::cooperative_work> accounts;
            std::vector<local_append_stages> offered;
            offered.reserve(last - first);
            for (std::size_t i = first; i != last; ++i) {
                auto& account = accounts.emplace_back(
                  codec::limits::defaults(), abort);
                auto request = co_await appends::request(
                  appends::child_wire(100, i + 1), budgets.appends, account);
                const auto charge = take(
                  append.request_charge(targets[i], request));
                request.units = take(
                  co_await drive.lifecycle(append.admit(charge, abort)));
                offered.push_back(
                  append.append(targets[i], std::move(request), account));
            }
            for (auto& stages : offered)
                require(
                  (co_await drive.lifecycle(std::move(stages.accepted)))
                    .accepted(),
                  "a request holding admission units was refused at the "
                  "floor");
            for (auto& stages : offered)
                static_cast<void>(appends::durable(
                  co_await drive.lifecycle(std::move(stages.result))));
        }
    } catch (...) {
        failed.observe(std::current_exception());
    }
    failed.observe(co_await drive.lifecycle(engine->stop()));
    take(failed.outcome());
    // The stop joined every extension: none was left out.
    const auto paths = take(local_paths::make(spec.root));
    for (std::uint32_t generation = 1; generation <= written; ++generation) {
        const auto context = appends::context(generation);
        const auto data = take(
          co_await drive.lifecycle(files.stat(take(paths.segment_file(
            0,
            {context.segment(), context.generation()},
            local_segment_file::data)))));
        require(
          data.size.value() > 2 * segments::fixture_step.value(),
          "a segment at the floor wrote no zeros ahead of its first group");
    }
}

// A small request's portion placed in the WAL and held in its segment's run is
// published by its WAL barrier; a clean stop syncs the run, and the next start
// writes nothing.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer>
seastar::future<> placed_by_default(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  const engine_budgets& budgets,
  Driver drive,
  Timer& timer) {
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    co_await installation_contract::bootstrap(
      files, owner, spec, budgets.metadata, work, drive);
    const std::array devices{spec};
    const auto a = appends::context(1);
    auto config = configuration();
    const local_append_config product;
    config.append.segment_placement_bytes = product.segment_placement_bytes;
    config.append.held_run_bytes = product.held_run_bytes;
    const auto make = [&] {
        return made_engine<Clock>(files, owner, devices, spec, budgets, config);
    };
    std::vector<std::string> wires;
    std::vector<local_append_receipt> receipts;
    {
        lifecycle::told heard;
        auto engine = make();
        runtime::first_failure failed;
        try {
            const auto began = co_await drive.lifecycle(engine.start(
              timer, timer.deadlines(), {}, {heard.sink(), {}, {}}, 0));
            take(began.failure.outcome());
            shared_out<Clock>(*engine);
            auto& table = *engine->table();
            auto& append = *engine->append();
            const auto target = take(
              co_await drive.lifecycle(
                table.create(lifecycle::creation(spec, 1), work)));
            for (std::uint64_t logical = 100; logical != 104; ++logical) {
                wires.push_back(appends::child_wire(logical, 1));
                const auto outcome = co_await appends::settle(
                  append.append(
                    target,
                    co_await appends::request(
                      wires.back(), budgets.appends, work),
                    work),
                  drive);
                const auto& receipt = appends::durable(outcome);
                require(
                  receipt.placement == local_append_placement::wal
                    && receipt.wal && !receipt.segment
                    && !receipt.boundary.footer(),
                  "a small request was not placed in the WAL and held");
                receipts.push_back(receipt);
            }
            const auto counted = append.statistics();
            require(
              counted.held_portions == 4 && counted.held_runs == 1
                && counted.held_bytes != 0 && counted.barriers == 0
                && counted.unsynced_bytes != 0,
              "the requests' run was not held unwritten");
            auto session = take(
              co_await drive.lifecycle(table.open_session(
                a, lifecycle::sight(1U << 20U), budgets.readers, work)));
            const auto read = co_await lifecycle::read_from(
              session,
              {model::range_logical_end{100}, std::nullopt},
              byte_count{1_MiB},
              drive);
            require(
              read.batches.size() == wires.size(),
              "a session was not given the held requests");
            for (std::size_t i = 0; i != wires.size(); ++i)
                require(
                  read.batches[i].logical.begin().value() == 100 + i
                    && flat(read.batches[i].bytes) == wires[i],
                  "a session was given a held request other than its own");
        } catch (...) {
            failed.observe(std::current_exception());
        }
        failed.observe(co_await drive.lifecycle(engine->stop()));
        take(failed.outcome());
    }
    lifecycle::told heard;
    auto engine = make();
    runtime::first_failure failed;
    try {
        const std::array catalog{listed(1)};
        const auto began = co_await drive.lifecycle(engine.start(
          timer, timer.deadlines(), catalog, {heard.sink(), {}, {}}, 0));
        take(began.failure.outcome());
        require(
          began.state == engine_state::ready && began.recovered == 1
            && began.materialized == 0 && began.rewritten == 0
            && began.candidates == 0,
          "a clean stop left its held run for the start to write");
        const auto data = co_await appends::read_segment(files, spec, 1, drive);
        for (std::size_t i = 0; i != receipts.size(); ++i) {
            const auto& block = receipts[i].block;
            const auto placed = appends::block_at(
              wires[i], 1, block, 8192, receipts[i].stamps);
            require(
              data.size()
                  >= block.records.bytes().begin().value() + placed.size()
                && data.substr(
                     block.records.bytes().begin().value(), placed.size())
                     == placed,
              "a reported request's block is not where its receipt said");
        }
    } catch (...) {
        failed.observe(std::current_exception());
    }
    failed.observe(co_await drive.lifecycle(engine->stop()));
    take(failed.outcome());
}

// How a WAL head is damaged before the start that follows a crash.
enum class head_damage : std::uint8_t {
    // Four bytes of the oldest request's PREPARE zeroed.
    zeroed,
    // One bit of it flipped.
    flipped,
    // A unit of bytes that begin no PREPARE, after the newest one.
    junk,
    // A PREPARE's first bytes after the newest one, its header cut short:
    // a write the crash tore.
    torn_header,
    // A PREPARE cut inside its body after the newest one.
    torn_body,
};

// Damage to the WAL head that later stamps prove certified is corruption: the
// start changes nothing and stays recovering. Damage after the newest PREPARE
// is a tail the start writes into its segment from the WAL and flushes before
// it serves.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer,
  typename Crash>
seastar::future<> damaged_head(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  const engine_budgets& budgets,
  Driver drive,
  Timer& timer,
  head_damage damage,
  storage_alignment wal_alignment,
  Crash crash) {
    using engine_type = local_engine<Backend, Owner, Clock>;
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    co_await installation_contract::bootstrap(
      files, owner, spec, budgets.metadata, work, drive);
    const std::array devices{spec};
    auto config = configuration();
    config.wal.alignment = wal_alignment;
    config.append.segment_placement_bytes = byte_count{
      std::numeric_limits<std::uint64_t>::max()};
    config.append.held_run_bytes = byte_count{128_KiB};
    const auto make = [&] {
        return made_engine<Clock>(files, owner, devices, spec, budgets, config);
    };
    std::vector<std::string> wires;
    std::vector<local_append_receipt> receipts;
    std::optional<model::wal_incarnation_id> head_file;
    std::optional<runtime::file_path> head;
    {
        lifecycle::told heard;
        auto engine = make();
        runtime::first_failure failed;
        bool crashed = false;
        try {
            const auto began = co_await drive.lifecycle(engine.start(
              timer, timer.deadlines(), {}, {heard.sink(), {}, {}}, 0));
            take(began.failure.outcome());
            shared_out<Clock>(*engine);
            const auto target = take(
              co_await drive.lifecycle(
                engine->table()->create(lifecycle::creation(spec, 1), work)));
            for (std::uint64_t logical = 100; logical != 104; ++logical) {
                wires.push_back(appends::child_wire(logical, 1));
                const auto outcome = co_await appends::settle(
                  engine->append()->append(
                    target,
                    co_await appends::request(
                      wires.back(), budgets.appends, work),
                    work),
                  drive);
                receipts.push_back(appends::durable(outcome));
                require(
                  receipts.back().wal && !receipts.back().segment,
                  "a request was not reported by its WAL barrier alone");
            }
            head_file = take(engine->append()->wal_end()).incarnation();
            head = appends::wal_path(spec, *head_file);
            crashed = true;
            co_await crash(*engine);
        } catch (...) {
            failed.observe(std::current_exception());
        }
        if (!crashed) failed.observe(co_await drive.lifecycle(engine->stop()));
        take(failed.outcome());
    }
    // The oldest request's PREPARE begins where the head's content does,
    // one unit in; past its envelope's prefix lies its body.
    const std::size_t wal_unit = config.wal.alignment.bytes().value();
    const std::size_t oldest = wal_unit + 100;
    auto stored = co_await store_contract::read_all_bytes(files, *head, drive);
    const auto unit = [wal_unit](std::string bytes) {
        bytes.resize((bytes.size() + wal_unit - 1) / wal_unit * wal_unit, '\0');
        return bytes;
    };
    const auto prepare = stored.substr(wal_unit, wal_unit);
    switch (damage) {
    case head_damage::zeroed:
        stored.replace(oldest, 4, 4, '\0');
        break;
    case head_damage::flipped:
        stored[oldest] = static_cast<char>(stored[oldest] ^ 1);
        break;
    case head_damage::junk:
        stored += std::string(wal_unit, 'J');
        break;
    case head_damage::torn_header:
        stored += unit(prepare.substr(0, 16));
        break;
    case head_damage::torn_body:
        stored += unit(prepare.substr(0, 300));
        break;
    }
    co_await store_contract::write_bytes(files, *head, stored, drive);
    const bool certified = damage == head_damage::zeroed
                           || damage == head_damage::flipped;
    const auto data = appends::segment_path(spec, 1);
    const auto before = co_await store_contract::read_all_bytes(
      files, data, drive);
    const auto life = [&](
                        std::span<const recovery_catalog_entry> catalog,
                        auto body) -> seastar::future<> {
        lifecycle::told heard;
        auto engine = make();
        runtime::first_failure failed;
        try {
            const auto began = co_await drive.lifecycle(engine.start(
              timer, timer.deadlines(), catalog, {heard.sink(), {}, {}}, 0));
            co_await body(*engine, began);
        } catch (...) {
            failed.observe(std::current_exception());
        }
        failed.observe(co_await drive.lifecycle(engine->stop()));
        take(failed.outcome());
    };
    const std::array first{listed(1)};
    co_await life(
      first,
      [&](engine_type& engine, const engine_start& began) -> seastar::future<> {
          if (certified) {
              require(
                began.stopped == recovery_plan_reason::corruption
                  && began.place
                       == engine_place{.wal = head_file, .at = runtime::file_position{wal_unit}},
                "a start stopped by damage in the WAL's head did not name "
                "where the damaged PREPARE begins");
              require(
                began.state == engine_state::recovering
                  && (co_await store_contract::read_all_bytes(
                       files, *head, drive))
                       == stored
                  && (co_await store_contract::read_all_bytes(
                       files, data, drive))
                       == before,
                "a start went past damage the WAL proves certified, or "
                "changed the store");
              co_return;
          }
          take(began.failure.outcome());
          require(
            began.state == engine_state::ready && began.recovered == 1
              && began.materialized == receipts.size() && began.rewritten == 0
              && began.candidates == 0,
            "a start did not write the reported requests the WAL held");
          const auto written = co_await store_contract::read_all_bytes(
            files, data, drive);
          for (std::size_t i = 0; i != receipts.size(); ++i) {
              const auto& block = receipts[i].block;
              const auto placed = appends::block_at(
                wires[i],
                1,
                block,
                segments::descriptor().alignment.bytes().value(),
                receipts[i].stamps);
              const auto at = block.records.bytes().begin().value();
              require(
                written.size() >= at + placed.size()
                  && written.substr(at, placed.size()) == placed,
                "a reported request was not written where its receipt said");
          }
          shared_out<Clock>(engine);
          const auto target = take(
            co_await drive.lifecycle(
              engine.table()->create(lifecycle::creation(spec, 2), work)));
          co_await lifecycle::append_one<Clock>(
            *engine.append(),
            target,
            100,
            2,
            budgets.appends,
            work,
            drive,
            timer);
      });
    if (certified) co_return;
    const std::array both{listed(1), listed(2)};
    co_await life(
      both, [&](engine_type&, const engine_start& began) -> seastar::future<> {
          take(began.failure.outcome());
          require(
            began.state == engine_state::ready && began.recovered == 2
              && began.materialized == 0 && began.rewritten == 0,
            "a start wrote again what the start before it had written");
          co_return;
      });
}

// What a start refuses to go past, planted in a store a process left.
enum class start_damage : std::uint8_t {
    // One bit of the oldest request's PREPARE, and one of the header, of a file
    // the WAL had rotated out of; and one of the header of its head.
    rotated_prepare,
    rotated_header,
    head_header,
    // One bit of the segment's descriptor, of its published record and of its
    // data file's header.
    descriptor,
    published,
    data_header,
    // The second request's block, whole, but of other records than its PREPARE.
    conflict,
    // The oldest request's PREPARE, whole, but claiming a position no block of
    // its segment can lie at.
    misplaced,
    // One bit of the durable checkpoint's root, and one of its first page.
    checkpoint,
    checkpoint_page,
    // None: the catalog leaves out a segment the checkpoint names.
    unlisted,
};

// A start that damage stops names the one file it lies in, and where in it when
// that is known, and changes nothing.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer>
seastar::future<> refused_start_named(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  const engine_budgets& budgets,
  Driver drive,
  Timer& timer,
  start_damage damage) {
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    co_await installation_contract::bootstrap(
      files, owner, spec, budgets.metadata, work, drive);
    const std::array devices{spec};
    const auto a = appends::context(1);
    const auto paths = take(local_paths::make(spec.root));
    auto config = wal_placed();
    config.wal = wal_writer_contract::with_defaults();
    config.wal.capacity_bytes = byte_count{64_KiB};
    const auto unit = config.wal.alignment.bytes();
    const auto make = [&] {
        return made_engine<Clock>(files, owner, devices, spec, budgets, config);
    };
    std::vector<std::string> wires;
    std::vector<local_append_receipt> receipts;
    std::optional<model::wal_incarnation_id> first, head;
    const bool checkpointed = damage == start_damage::checkpoint
                              || damage == start_damage::checkpoint_page
                              || damage == start_damage::unlisted;
    {
        lifecycle::told heard;
        auto engine = make();
        runtime::first_failure failed;
        try {
            take((co_await drive.lifecycle(engine.start(
                    timer, timer.deadlines(), {}, {heard.sink(), {}, {}}, 0)))
                   .failure.outcome());
            shared_out<Clock>(*engine);
            // No checkpoint passes what is appended, unless one is wanted.
            if (!checkpointed) engine->checkpoint()->keep_cutoff();
            const auto target = take(
              co_await drive.lifecycle(
                engine->table()->create(lifecycle::creation(spec, 1), work)));
            auto& append = *engine->append();
            const auto file_of = [&append] {
                return take(append.wal_end()).incarnation();
            };
            first = file_of();
            while (file_of() == *first && wires.size() != 4000) {
                wires.push_back(appends::child_wire(100 + wires.size(), 1));
                const auto outcome = co_await appends::settle(
                  append.append(
                    target,
                    co_await appends::request(
                      wires.back(), budgets.appends, work),
                    work),
                  drive);
                receipts.push_back(appends::durable(outcome));
            }
            head = file_of();
            require(*head != *first, "the WAL did not rotate");
            if (checkpointed)
                take(co_await drive.lifecycle(engine->checkpoint()->request()));
        } catch (...) {
            failed.observe(std::current_exception());
        }
        failed.observe(co_await drive.lifecycle(engine->stop()));
        take(failed.outcome());
    }
    const auto flip =
      [&](const runtime::file_path& file, std::size_t at) -> seastar::future<> {
        auto stored = co_await store_contract::read_all_bytes(
          files, file, drive);
        require(at < stored.size(), "what is damaged was never written");
        stored[at] = static_cast<char>(stored[at] ^ 1);
        co_await store_contract::write_bytes(files, file, stored, drive);
    };
    const local_segment_name name{a.segment(), a.generation()};
    const auto wal_file = [&](model::wal_incarnation_id incarnation) {
        return appends::wal_path(spec, incarnation);
    };
    // Past an envelope's own header, in its body.
    constexpr std::size_t body = codec::envelope_prefix_bytes + 8;
    engine_place expected;
    auto why = recovery_plan_reason::none;
    switch (damage) {
    case start_damage::rotated_prepare:
        // The oldest PREPARE lies one unit in, behind the file's header.
        co_await flip(wal_file(*first), unit.value() + body);
        expected = {.wal = first, .at = runtime::file_position{unit.value()}};
        why = recovery_plan_reason::corruption;
        break;
    case start_damage::rotated_header:
        co_await flip(wal_file(*first), body);
        expected.wal = first;
        break;
    case start_damage::head_header:
        co_await flip(wal_file(*head), body);
        expected.wal = head;
        break;
    case start_damage::descriptor:
    case start_damage::published:
    case start_damage::data_header:
        co_await flip(
          take(paths.segment_file(
            0,
            name,
            damage == start_damage::descriptor  ? local_segment_file::descriptor
            : damage == start_damage::published ? local_segment_file::published
                                                : local_segment_file::data)),
          body);
        expected.segment = a;
        break;
    case start_damage::conflict: {
        auto child = wires[1];
        child.back() = static_cast<char>(child.back() ^ 1);
        repair(child);
        const auto& receipt = receipts[1];
        const auto at = receipt.block.records.bytes().begin();
        const auto data = appends::segment_path(spec, 1);
        auto stored = co_await store_contract::read_all_bytes(
          files, data, drive);
        const auto placed = appends::block_at(
          child, 1, receipt.block, 8192, receipt.stamps);
        require(
          stored.size() >= at.value() + placed.size(),
          "the replaced block was never written");
        stored.replace(at.value(), placed.size(), placed);
        co_await store_contract::write_bytes(files, data, stored, drive);
        expected = {.segment = a, .at = at};
        why = recovery_plan_reason::conflict;
        break;
    }
    case start_damage::misplaced: {
        const auto file = wal_file(*first);
        auto stored = co_await store_contract::read_all_bytes(
          files, file, drive);
        const auto begin = static_cast<std::size_t>(unit.value());
        const auto length = get(stored.substr(begin), 10, 2)
                            + get(stored.substr(begin), 12, 4);
        auto prepare = stored.substr(begin, length);
        // Its target's position, and the certified end it is stamped with.
        for (const std::size_t field : {112U, 144U})
            put(prepare, codec::envelope_prefix_bytes + field, 512, 8);
        repair(prepare);
        stored.replace(begin, length, prepare);
        co_await store_contract::write_bytes(files, file, stored, drive);
        expected = {.segment = a, .at = runtime::file_position{512}};
        why = recovery_plan_reason::misplaced;
        break;
    }
    case start_damage::checkpoint:
    case start_damage::checkpoint_page: {
        // The root is the bundle's first metadata unit.
        const auto at = damage == start_damage::checkpoint
                          ? body
                          : static_cast<std::size_t>(
                              spec.identity.metadata_alignment.bytes().value())
                              + body;
        const auto directory = recovery_contract::parent_of(
          take(paths.sequence_file(0, local_sequence_file::checkpoint, 1)));
        const auto listed = take(
          co_await drive.lifecycle(files.list(directory, {})));
        require(!listed.entries().empty(), "no checkpoint was published");
        for (const auto& entry : listed.entries())
            if (entry.kind == runtime::file_kind::regular)
                co_await flip(
                  take(local_child_path(directory, entry.name)), at);
        break;
    }
    case start_damage::unlisted:
        expected.segment = a;
        break;
    }
    const auto before = co_await store_bytes(files, spec, drive);
    lifecycle::told heard;
    auto engine = make();
    runtime::first_failure failed;
    try {
        const std::array listing{listed(1)};
        std::span<const recovery_catalog_entry> catalog{listing};
        if (damage == start_damage::unlisted) catalog = {};
        const auto began = co_await drive.lifecycle(engine.start(
          timer, timer.deadlines(), catalog, {heard.sink(), {}, {}}, 0));
        if (checkpointed) {
            require(
              began.place.checkpoint.has_value()
                && take(
                  co_await drive.lifecycle(
                    files.exists(take(paths.sequence_file(
                      0,
                      local_sequence_file::checkpoint,
                      began.place.checkpoint->value()))))),
              "a start refused over its checkpoint did not name it");
            expected.checkpoint = began.place.checkpoint;
        }
        require(
          began.place == expected,
          "a start refused over damage did not name the file and the place it "
          "lies at");
        const auto refused = began.failure.outcome();
        require(
          began.stopped == why
            && (why == recovery_plan_reason::none
                  ? !refused
                      && refused.error().code()
                           == (damage == start_damage::unlisted
                                 ? errc::not_found
                                 : errc::corrupt_data)
                      && began.state != engine_state::ready
                  : refused && began.state == engine_state::recovering),
          "a start did not stop, or refuse, over damage nothing repairs");
    } catch (...) {
        failed.observe(std::current_exception());
    }
    failed.observe(co_await drive.lifecycle(engine->stop()));
    take(failed.outcome());
    require(
      (co_await store_bytes(files, spec, drive)) == before,
      "a start refused over damage changed the store");
}

// Which block of a segment is damaged before the start after a crash.
enum class block_damage : std::uint8_t {
    // None: the start writes what only the WAL held.
    none,
    // The first block, placed in the WAL: its PREPARE writes it again.
    wal_placed,
    // The second, placed in its segment alone: nothing else holds it.
    segment_placed,
    // Both: the first is repaired, and the second is what the start stops for.
    both,
};

// S1 placed in the WAL and held, L2 in the segment alone, S3 in the WAL: after
// a crash the start writes S3 and S1 from their PREPAREs, never L2, which only
// the segment holds; with L2 damaged, S3's stamp proves the damage certified
// and the start stays recovering.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer,
  typename Crash>
seastar::future<> damaged_certified_block(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  const engine_budgets& budgets,
  Driver drive,
  Timer& timer,
  block_damage damage,
  Crash crash) {
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    co_await installation_contract::bootstrap(
      files, owner, spec, budgets.metadata, work, drive);
    const std::array devices{spec};
    auto config = configuration();
    config.append.segment_placement_bytes = appends::middle_placement;
    config.append.held_run_bytes = byte_count{128_KiB};
    const auto make = [&] {
        return made_engine<Clock>(files, owner, devices, spec, budgets, config);
    };
    const std::array wires{
      appends::child_wire(100, 1),
      appends::valued_wire(101, appends::large_value, 1),
      appends::child_wire(102, 1)};
    std::vector<local_append_receipt> receipts;
    {
        lifecycle::told heard;
        auto engine = make();
        runtime::first_failure failed;
        bool crashed = false;
        try {
            const auto began = co_await drive.lifecycle(engine.start(
              timer, timer.deadlines(), {}, {heard.sink(), {}, {}}, 0));
            take(began.failure.outcome());
            shared_out<Clock>(*engine);
            const auto target = take(
              co_await drive.lifecycle(
                engine->table()->create(lifecycle::creation(spec, 1), work)));
            for (const auto& wire : wires) {
                const auto outcome = co_await appends::settle(
                  engine->append()->append(
                    target,
                    co_await appends::request(
                      wire, budgets.appends, work, appends::large_width),
                    work),
                  drive);
                receipts.push_back(appends::durable(outcome));
            }
            require(
              receipts[0].placement == local_append_placement::wal
                && receipts[1].placement == local_append_placement::segment
                && receipts[2].placement == local_append_placement::wal
                && receipts[2].stamps.certified_end
                     >= receipts[1].boundary.end().bytes,
              "the requests were not placed by size, or the last group's stamp "
              "does not certify the large one");
            crashed = true;
            co_await crash(*engine);
        } catch (...) {
            failed.observe(std::current_exception());
        }
        if (!crashed) failed.observe(co_await drive.lifecycle(engine->stop()));
        take(failed.outcome());
    }
    const auto data = appends::segment_path(spec, 1);
    auto stored = co_await store_contract::read_all_bytes(files, data, drive);
    const bool repaired = damage == block_damage::wal_placed
                          || damage == block_damage::both;
    const bool stops = damage == block_damage::segment_placed
                       || damage == block_damage::both;
    const auto flip = [&](const segment_block_layout& block) {
        // A byte of the child, inside the block's checksummed body.
        const auto at = block.records.bytes().begin().value()
                        + codec::envelope_prefix_bytes
                        + segment_block_fixed_bytes.value() + 8;
        require(at < stored.size(), "the damaged block was never written");
        stored[at] = static_cast<char>(stored[at] ^ 1);
    };
    if (repaired) flip(receipts[0].block);
    if (stops) flip(receipts[1].block);
    if (damage != block_damage::none)
        co_await store_contract::write_bytes(files, data, stored, drive);
    lifecycle::told heard;
    auto engine = make();
    runtime::first_failure failed;
    try {
        const std::array catalog{listed(1)};
        const auto began = co_await drive.lifecycle(engine.start(
          timer, timer.deadlines(), catalog, {heard.sink(), {}, {}}, 0));
        if (stops) {
            require(
              began.state == engine_state::recovering
                && (co_await store_contract::read_all_bytes(files, data, drive))
                     == stored,
              "a start went past certified damage nothing could repair, or "
              "changed the segment");
            require(
              began.stopped == recovery_plan_reason::corruption
                && began.place
                     == engine_place{
                       .segment = appends::context(1),
                       .at = receipts[1].block.records.bytes().begin()}
                && began.entries.size() == 1
                && began.entries[0].verdict == recovery_plan_action::stop
                && began.entries[0].reason == recovery_plan_reason::corruption,
              "a start stopped by corruption did not name its segment");
        } else {
            take(began.failure.outcome());
            require(
              began.state == engine_state::ready && began.recovered == 1
                && began.materialized != 0
                && began.repaired == (repaired ? 1U : 0U)
                && began.rewritten == (damage == block_damage::none ? 1U : 0U),
              "a start did not write what the WAL held, or repaired what "
              "was intact, or wrote again what the WAL does not hold");
            const auto written = co_await store_contract::read_all_bytes(
              files, data, drive);
            for (std::size_t i = 0; i != receipts.size(); ++i) {
                const auto& block = receipts[i].block;
                const auto placed = appends::block_at(
                  wires[i], 1, block, 8192, receipts[i].stamps);
                const auto at = block.records.bytes().begin().value();
                require(
                  written.size() >= at + placed.size()
                    && written.substr(at, placed.size()) == placed,
                  "a reported request is not where its receipt said");
            }
        }
    } catch (...) {
        failed.observe(std::current_exception());
    }
    failed.observe(co_await drive.lifecycle(engine->stop()));
    take(failed.outcome());
}

// A start whose walk ends at R, at unwritten space or at a write after R that
// did not verify, is ready either way and changes nothing at or after R; only
// the row's stop tells the two apart.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer,
  typename Crash>
seastar::future<> last_block_damage_told(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  const engine_budgets& budgets,
  Driver drive,
  Timer& timer,
  bool damaged,
  Crash crash) {
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    co_await installation_contract::bootstrap(
      files, owner, spec, budgets.metadata, work, drive);
    const std::array devices{spec};
    auto config = configuration();
    config.append.segment_placement_bytes = appends::middle_placement;
    config.append.held_run_bytes = byte_count{128_KiB};
    const auto make = [&] {
        return made_engine<Clock>(files, owner, devices, spec, budgets, config);
    };
    const std::array wires{
      appends::child_wire(100, 1),
      appends::valued_wire(101, appends::large_value, 1)};
    std::vector<local_append_receipt> receipts;
    {
        lifecycle::told heard;
        auto engine = make();
        runtime::first_failure failed;
        bool crashed = false;
        try {
            const auto began = co_await drive.lifecycle(engine.start(
              timer, timer.deadlines(), {}, {heard.sink(), {}, {}}, 0));
            take(began.failure.outcome());
            shared_out<Clock>(*engine);
            const auto target = take(
              co_await drive.lifecycle(
                engine->table()->create(lifecycle::creation(spec, 1), work)));
            for (const auto& wire : wires) {
                const auto outcome = co_await appends::settle(
                  engine->append()->append(
                    target,
                    co_await appends::request(
                      wire, budgets.appends, work, appends::large_width),
                    work),
                  drive);
                receipts.push_back(appends::durable(outcome));
            }
            require(
              receipts[0].placement == local_append_placement::wal
                && receipts[1].placement == local_append_placement::segment,
              "the requests were not placed by size");
            crashed = true;
            co_await crash(*engine);
        } catch (...) {
            failed.observe(std::current_exception());
        }
        if (!crashed) failed.observe(co_await drive.lifecycle(engine->stop()));
        take(failed.outcome());
    }
    const auto data = appends::segment_path(spec, 1);
    auto stored = co_await store_contract::read_all_bytes(files, data, drive);
    const auto large = receipts[1].block.records.bytes().begin().value();
    const auto after = receipts[1].boundary.end().bytes.value();
    require(
      stored.size() > after
        && stored.find_first_not_of('\0', after) == std::string::npos,
      "the large request was not written, or the file holds no zeros, or "
      "more than zeros, after it");
    if (damaged) {
        const auto at = large + codec::envelope_prefix_bytes
                        + segment_block_fixed_bytes.value() + 8;
        stored[at] = static_cast<char>(stored[at] ^ 1);
        co_await store_contract::write_bytes(files, data, stored, drive);
    }
    lifecycle::told heard;
    auto engine = make();
    runtime::first_failure failed;
    try {
        const std::array catalog{listed(1)};
        const auto began = co_await drive.lifecycle(engine.start(
          timer, timer.deadlines(), catalog, {heard.sink(), {}, {}}, 0));
        take(began.failure.outcome());
        require(
          began.state == engine_state::ready && began.recovered == 1
            && began.uncertified_tails == 1 && began.entries.size() == 1
            && began.entries[0].verdict
                 == recovery_plan_action::publish_recovering,
          "a start did not take its segment in, or did not count one "
          "uncertified tail whatever follows R");
        const auto& row = began.entries[0];
        // R is the footer the large request's write put after S1's run.
        if (damaged)
            require(
              row.stop == segment_scan_stop::corrupt
                && row.recovered_file_end.value()
                     > receipts[0].block.records.bytes().end().value()
                && row.recovered_file_end.value() <= large,
              "a start's row did not say that a write after R failed to "
              "verify, or R does not lie between S1 and the large request");
        else
            require(
              row.stop == segment_scan_stop::unwritten
                && row.recovered_file_end == receipts[1].boundary.end().bytes,
              "a start's row did not say that only unwritten space follows "
              "R, or R is not after the reported request");
        const auto written = co_await store_contract::read_all_bytes(
          files, data, drive);
        const auto from = row.recovered_file_end.value();
        require(
          written.size() >= stored.size()
            && written.substr(from, stored.size() - from)
                 == stored.substr(from),
          "a start changed its segment at or after R");
    } catch (...) {
        failed.observe(std::current_exception());
    }
    failed.observe(co_await drive.lifecycle(engine->stop()));
    take(failed.outcome());
}

// Whether the durable checkpoint the control record names carries an entry for
// `segment`.
template<typename Backend, typename Owner, typename Driver>
seastar::future<bool> durably_named(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  workload_budget& budget,
  const segment_context& segment,
  Driver drive) {
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    auto control = take(
      co_await drive.lifecycle(
        local_control_owner<Backend, Owner>::open(
          files,
          owner,
          spec,
          0,
          true,
          budget,
          store_contract::limits(),
          work)));
    bool found = false;
    runtime::first_failure failed;
    try {
        const auto fields = take(control->snapshot()).fields;
        const auto loaded = take(
          co_await drive.lifecycle(load_checkpoint(
            files,
            owner,
            spec,
            0,
            fields,
            budget,
            store_contract::limits(),
            work)));
        if (loaded)
            for (const auto& entry : loaded->entries)
                found = found || entry.segment == segment;
    } catch (...) {
        failed.observe(std::current_exception());
    }
    failed.observe(co_await drive.lifecycle(control->close()));
    take(failed.outcome());
    co_return found;
}

// One crash history of a removal, cut after `cut` scheduler events: before each
// later start the device holds the segment under its own name, its deleting
// name or neither, never both, and each start goes on with the removal or
// reports the segment gone. With `named`, the removal keeps the directory while
// a durable checkpoint names the segment. Returns whether the removal finished
// before the cut.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer,
  typename Step,
  typename Changes>
seastar::future<bool> removal_crash(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  const engine_budgets& budgets,
  Driver drive,
  Timer& timer,
  std::uint32_t cut,
  Step step,
  Changes changes,
  std::uint32_t* named = nullptr) {
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    co_await installation_contract::bootstrap(
      files, owner, spec, budgets.metadata, work, drive);
    const std::array devices{spec};
    const auto a = appends::context(1);
    const auto paths = take(local_paths::make(spec.root));
    const local_segment_name name{a.segment(), a.generation()};
    const auto live = take(paths.segment(0, name));
    const auto marked = take(paths.deleting(0, name));
    const auto there = [&](const runtime::file_path& path) {
        return drive.lifecycle(files.exists(path));
    };
    const auto make = [&] {
        return made_engine<Clock>(
          files,
          owner,
          devices,
          spec,
          budgets,
          named ? wal_placed() : configuration());
    };
    const auto begin = [&](
                         auto& engine,
                         lifecycle::told& heard,
                         std::span<const recovery_catalog_entry> catalog) {
        return drive.lifecycle(engine.start(
          timer, timer.deadlines(), catalog, {heard.sink(), {}, {}}, 0));
    };
    const auto data = take(
      paths.segment_file(0, name, local_segment_file::data));

    std::optional<segment_immutable_expectation> extent;
    std::string sealed_bytes;
    bool finished = false, returned = false;
    std::optional<std::uint64_t> left;
    {
        lifecycle::told heard;
        auto engine = make();
        runtime::first_failure failed;
        try {
            const auto began = co_await begin(engine, heard, {});
            take(began.failure.outcome());
            shared_out<Clock>(*engine);
            const auto target = take(
              co_await drive.lifecycle(
                engine->table()->create(lifecycle::creation(spec, 1), work)));
            for (const std::uint64_t logical : {100U, 101U})
                co_await lifecycle::append_one<Clock>(
                  *engine->append(),
                  target,
                  logical,
                  1,
                  budgets.appends,
                  work,
                  drive,
                  timer);
            if (named) {
                const auto checkpointed = take(
                  co_await drive.lifecycle(engine->checkpoint()->request()));
                require(
                  checkpointed.published && engine->table()->restart_names(a),
                  "a checkpoint after the segment held its requests did not "
                  "name it");
            }
            const auto sealed = co_await drive.lifecycle(
              engine->table()->seal(a));
            take(sealed.failure.outcome());
            const auto kept = engine->table()->expectation(a);
            require(
              sealed.extent && kept,
              "a sealed segment does not say what it was published as");
            extent = *sealed.extent;
            if (named) {
                require(
                  engine->table()->restart_names(a),
                  "a sealed segment's durable checkpoint entry was let go "
                  "before a later checkpoint was published");
                sealed_bytes = co_await store_contract::read_all_bytes(
                  files, data, drive);
            }
            // Nothing of it is open when its removal is cut.
            take(co_await drive.lifecycle(engine->table()->close_segment(a)));
            auto pending = engine->table()->remove({a, *extent}, &*kept);
            std::uint32_t steps = 0;
            while (steps != cut && co_await step(pending))
                ++steps;
            finished = pending.available();
            require(
              finished || steps == cut, "a removal stopped without a result");
            if (named && !finished) {
                const auto keeping = segment_table_test_access::removal_named(
                  *engine->table(), a);
                if (keeping && *keeping) ++*named;
            }
            take(co_await drive.lifecycle(files.crash()));
            left = changes();
            try {
                // Only one that had returned before the crash told anyone
                // anything.
                const auto ended = co_await drive.lifecycle(std::move(pending));
                returned = finished && ended.gone;
            } catch (...) {
                // A removal the crash broke may end in an exception.
                static_cast<void>(std::current_exception());
            }
            require(
              !finished || returned,
              "a removal that ran to its end did not report the segment gone");
        } catch (...) {
            failed.observe(std::current_exception());
        }
        // What closes after a crash may fail.
        static_cast<void>(co_await drive.lifecycle(engine->stop()));
        take(failed.outcome());
    }
    require(extent.has_value(), "the history did not reach its removal");
    require(
      left && changes() == *left,
      "what the shard ran after a crash, the removal it joined and its "
      "stop, changed the device the crash left");

    const std::array catalog{listed(1, deletion_authorization{a, *extent})};
    bool reported = false;
    for (unsigned restart = 0; restart != 2; ++restart) {
        // The second time round this crash loses whatever restart 0's life left
        // unsynced, so what is checked below is what its removal made durable.
        take(co_await drive.lifecycle(files.crash()));
        files.power_on();
        const bool own = take(co_await there(live));
        const bool mark = take(co_await there(marked));
        require(!(own && mark), "a crash left the segment under both names");
        if (own) {
            bool whole = true;
            for (const auto file :
                 {local_segment_file::descriptor,
                  local_segment_file::data,
                  local_segment_file::published})
                whole = whole
                        && take(
                          co_await there(
                            take(paths.segment_file(0, name, file))));
            require(
              whole,
              "a crash left a segment under its own name with a file gone");
        }
        require(
          !returned || (!own && !mark),
          "a removal that returned before the crash was lost");
        require(
          !reported || (!own && !mark),
          "a crash brought back a segment a start had removed");
        if (named) {
            bool sent = false;
            if (!own && !mark)
                sent = co_await durably_named(
                  files, owner, spec, budgets.metadata, a, drive);
            require(
              !sent,
              "a start would meet a durable checkpoint that names a segment "
              "whose directory is gone");
            if (own) {
                const auto now = co_await store_contract::read_all_bytes(
                  files, data, drive);
                require(
                  now == sealed_bytes,
                  "a segment under its own name did not read back as its "
                  "seal left it");
            }
        }

        lifecycle::told heard;
        auto engine = make();
        runtime::first_failure failed;
        try {
            const auto began = co_await begin(engine, heard, catalog);
            take(began.failure.outcome());
            require(
              began.state == engine_state::ready && began.restarted
                && began.refused == 0 && began.recovered == 0
                && began.sealing == 0 && began.resumed + began.gone == 1
                && (began.gone == 1) == (!own && !mark) && began.owed == 0,
              "a start did not go on with the removal it found, or did not "
              "report the one that had finished");
            require(
              began.gone == 0 || began.unresolved == 0,
              "a segment was reported gone while the WAL still asks for it");
            require(
              !take(co_await there(live)) && !take(co_await there(marked)),
              "a start left a name of a segment it had removed");
            reported = true;
        } catch (...) {
            failed.observe(std::current_exception());
        }
        failed.observe(co_await drive.lifecycle(engine->stop()));
        take(failed.outcome());
    }
    co_return finished;
}

// A decision record put on the control device as its log would publish it,
// at `sequence`.
template<typename Backend, typename Driver>
seastar::future<runtime::file_path> planted_decision(
  Backend& files,
  const local_device_spec& spec,
  std::uint64_t sequence,
  const local_recovery_decision& value,
  Driver drive) {
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    const auto header = take(
      local_metadata_header::make(
        local_metadata_kind::recovery_decision,
        take(spec.shard_owner(0)),
        take(local_publication_generation::make(sequence))));
    auto encoded = co_await drive.lifecycle(encode_local_metadata(
      {header,
       spec.identity.metadata_alignment,
       segments::descriptor().alignment},
      local_metadata_payload{value},
      work,
      store_contract::limits().operation_bytes,
      store_contract::limits().charge));
    require(encoded.has_value(), "a decision record was not encoded");
    const auto path = take(
      take(local_paths::make(spec.root))
        .sequence_file(0, local_sequence_file::decision, sequence));
    co_await store_contract::write_bytes(
      files, path, flat(encoded->bytes), drive);
    co_return path;
}

// One life of the shard `make` makes; `body` answers whether it crashed the
// device. A stop after no crash fails nothing.
template<
  typename Make,
  typename Backend,
  typename Driver,
  typename Timer,
  typename Body>
seastar::future<> life_to_crash(
  const Make& make,
  Backend& files,
  Driver drive,
  Timer& timer,
  std::span<const recovery_catalog_entry> catalogued,
  Body body) {
    lifecycle::told heard;
    auto engine = make();
    runtime::first_failure failed;
    bool crashed = false;
    try {
        const auto began = co_await drive.lifecycle(engine.start(
          timer, timer.deadlines(), catalogued, {heard.sink(), {}, {}}, 0));
        crashed = co_await body(*engine, began);
    } catch (...) {
        failed.observe(std::current_exception());
    }
    const auto stopped = co_await drive.lifecycle(engine->stop());
    if (crashed)
        files.power_on();
    else
        failed.observe(stopped);
    take(failed.outcome());
}

// What no later start reads is retired, with no directory sync: a crash brings
// decisions back, and the next start retires them again.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer>
seastar::future<> decisions_retired_at_start(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  const engine_budgets& budgets,
  Driver drive,
  Timer& timer) {
    using engine_type = local_engine<Backend, Owner, Clock>;
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    co_await installation_contract::bootstrap(
      files, owner, spec, budgets.metadata, work, drive);
    const std::array devices{spec};
    const auto there = [&](const runtime::file_path& path) {
        return drive.lifecycle(files.exists(path));
    };
    const auto make = [&] {
        return made_engine<Clock>(
          files, owner, devices, spec, budgets, configuration());
    };
    const auto paths = take(local_paths::make(spec.root));
    const auto record = [&](const recovery_decision_pin& pin) {
        return take(paths.sequence_file(
          0, local_sequence_file::decision, pin.sequence.value()));
    };
    // After a crash, a stop that fails is no failure.
    const auto life =
      [&](std::span<const recovery_catalog_entry> catalogued, auto body) {
          return life_to_crash(
            make, files, drive, timer, catalogued, std::move(body));
      };

    std::vector<runtime::file_path> decided;
    co_await life(
      {},
      [&](engine_type& engine, const engine_start& began)
        -> seastar::future<bool> {
          take(began.failure.outcome());
          shared_out<Clock>(engine);
          runtime::first_failure memory;
          memory.observe(std::make_exception_ptr(std::bad_alloc{}));
          for (std::uint64_t generation = 1; generation <= 2; ++generation) {
              const auto sealed = co_await lifecycle::failure_sealed<Clock>(
                *engine.table(),
                *engine.append(),
                spec,
                budgets.appends,
                work,
                drive,
                timer,
                generation,
                memory);
              require(
                sealed.decided && sealed.sealed
                  && sealed.decided->status
                       == recovery_decision_status::created,
                "a segment failed on its own was not sealed");
              decided.push_back(record(sealed.decided->record.pin));
              require(
                !take(co_await there(decided.back())),
                "a carried-out decision was not retired");
          }
          take(co_await drive.lifecycle(files.crash()));
          co_return true;
      });
    require(
      !take(co_await there(decided[0])) && take(co_await there(decided[1])),
      "a crash brought back other than the unlink no sync followed");
    // Sequence 3 is in the block the control handed the decisions out of.
    auto stray = lifecycle::creation(spec, 9);
    const auto planted = co_await planted_decision(
      files,
      spec,
      3,
      local_recovery_decision{
        take(
          local_wal_cursor::make(
            local_wal_high{}.checked_advance(1)->incarnation().value(),
            runtime::file_position{4096})),
        codec::immutable_object_digest{codec::content_digest{}},
        stray.descriptor.segment,
        runtime::file_position{8192},
        local_recovery_action::seal_at,
        9},
      drive);
    const std::array catalog{listed(1), listed(2)};
    const auto restarted = [&](bool crash) -> seastar::future<> {
        co_await life(
          catalog,
          [&, crash](
            engine_type&, const engine_start& began) -> seastar::future<bool> {
              take(began.failure.outcome());
              require(
                began.state == engine_state::ready && began.restarted
                  && began.sealing == 0 && began.retired == 2
                  && began.unretired == 0 && !take(co_await there(decided[1]))
                  && !take(co_await there(planted)),
                "a start did not retire what no later start reads");
              if (!crash) co_return false;
              take(co_await drive.lifecycle(files.crash()));
              co_return true;
          });
        if (crash)
            require(
              take(co_await there(decided[1])) && take(co_await there(planted)),
              "a crash did not bring back a start's unsynced unlinks");
    };
    co_await restarted(true);
    co_await restarted(false);
    co_await life(
      catalog,
      [&](engine_type&, const engine_start& began) -> seastar::future<bool> {
          take(began.failure.outcome());
          require(
            began.state == engine_state::ready && began.retired == 0
              && began.unretired == 0 && !take(co_await there(decided[0]))
              && !take(co_await there(decided[1]))
              && !take(co_await there(planted)),
            "a start found a decision already retired");
          co_return false;
      });
}

// A decision a start could not unlink stays held, counted against the bound on
// decisions, and a later start retires the file.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer,
  typename Found>
seastar::future<> decision_unlink_failed_at_start(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  const engine_budgets& budgets,
  Driver drive,
  Timer& timer,
  Found found) {
    using engine_type = local_engine<Backend, Owner, Clock>;
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    co_await installation_contract::bootstrap(
      files, owner, spec, budgets.metadata, work, drive);
    const std::array devices{spec};
    const auto there = [&](const runtime::file_path& path) {
        return drive.lifecycle(files.exists(path));
    };
    const auto make = [&] {
        return made_engine<Clock>(
          files, owner, devices, spec, budgets, configuration());
    };
    const auto paths = take(local_paths::make(spec.root));
    const auto life =
      [&](std::span<const recovery_catalog_entry> catalogued, auto body) {
          return life_to_crash(
            make, files, drive, timer, catalogued, std::move(body));
      };

    std::optional<recovery_decision_pin> back;
    co_await life(
      {},
      [&](engine_type& engine, const engine_start& began)
        -> seastar::future<bool> {
          take(began.failure.outcome());
          shared_out<Clock>(engine);
          runtime::first_failure memory;
          memory.observe(std::make_exception_ptr(std::bad_alloc{}));
          for (std::uint64_t generation = 1; generation <= 2; ++generation) {
              const auto sealed = co_await lifecycle::failure_sealed<Clock>(
                *engine.table(),
                *engine.append(),
                spec,
                budgets.appends,
                work,
                drive,
                timer,
                generation,
                memory);
              require(
                sealed.decided && sealed.sealed
                  && sealed.decided->status
                       == recovery_decision_status::created,
                "a segment failed on its own was not sealed");
              back = sealed.decided->record.pin;
          }
          take(co_await drive.lifecycle(files.crash()));
          co_return true;
      });
    const auto record = take(paths.sequence_file(
      0, local_sequence_file::decision, back->sequence.value()));
    require(
      take(co_await there(record)),
      "a crash did not bring back the decision no sync followed");
    if (!found(record)) co_return;
    const std::array catalog{listed(1), listed(2)};
    co_await life(
      catalog,
      [&](engine_type& engine, const engine_start& began)
        -> seastar::future<bool> {
          take(began.failure.outcome());
          require(
            began.state == engine_state::ready && began.restarted
              && began.sealing == 0 && began.retired == 0
              && began.unretired == 1 && take(co_await there(record)),
            "a start's failed unlink of a retired decision was not counted, "
            "or the file went");
          const auto* log = local_engine_test_access::decisions(engine);
          require(
            began.kept == 1 && log && log->decisions().size() == 1
              && log->decisions()[0].pin == *back,
            "a decision a start could not unlink was dropped from the log "
            "the start made, which then holds fewer records than the next "
            "start's discovery counts");
          co_return false;
      });
    co_await life(
      catalog,
      [&](engine_type&, const engine_start& began) -> seastar::future<bool> {
          take(began.failure.outcome());
          require(
            began.state == engine_state::ready && began.retired == 1
              && began.unretired == 0 && began.kept == 0
              && !take(co_await there(record)),
            "the next start did not retire a decision a start could not "
            "unlink");
          co_return false;
      });
}

// The names a directory lists, or none when it does not exist.
template<typename Backend, typename Driver>
seastar::future<std::vector<std::string>> listed_names(
  Backend& files, const runtime::file_path& directory, Driver drive) {
    std::vector<std::string> names;
    if (!take(co_await drive.lifecycle(files.exists(directory))))
        co_return names;
    const auto listed = take(
      co_await drive.lifecycle(files.list(directory, {})));
    for (const auto& entry : listed.entries())
        names.emplace_back(entry.name.value());
    std::ranges::sort(names);
    co_return names;
}

// How the spare a restart makes fails, in wal_spare_failed().
enum class spare_failure : std::uint8_t {
    // Its flush fails for its device.
    device,
    // Its first write is refused for want of permission.
    permission,
    // Its first write is refused for want of descriptors: neither its
    // device's failure nor a shortfall of space.
    descriptors,
    // Its flush fails for want of space, and then its unlink fails.
    space_left,
};
// A device failure in making a restart's spare fails the start, and so does any
// failure that is no shortfall of space, quota or admission; space that ran out
// leaves the start ready, the spare counted unmade.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer,
  typename Found>
seastar::future<> wal_spare_failed(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  const engine_budgets& budgets,
  Driver drive,
  Timer& timer,
  spare_failure how,
  Found found) {
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    co_await installation_contract::bootstrap(
      files, owner, spec, budgets.metadata, work, drive);
    const std::array devices{spec};
    const auto paths = take(local_paths::make(spec.root));
    auto config = configuration();
    config.wal = wal_writer_contract::with_defaults();
    config.wal.capacity_bytes = byte_count{64_KiB};
    config.wal.prepare_ahead = false;
    config.wal.retained_files = 4;
    // A start that failed may leave its failure to the stop as well.
    const auto life = [&](bool checked) -> seastar::future<engine_start> {
        lifecycle::told heard;
        auto engine = made_engine<Clock>(
          files, owner, devices, spec, budgets, config);
        runtime::first_failure failed;
        engine_start began;
        try {
            began = co_await drive.lifecycle(engine.start(
              timer, timer.deadlines(), {}, {heard.sink(), {}, {}}, 0));
        } catch (...) {
            failed.observe(std::current_exception());
        }
        const auto stopped = co_await drive.lifecycle(engine->stop());
        if (checked) failed.observe(stopped);
        take(failed.outcome());
        co_return began;
    };
    const auto held = [&]() -> seastar::future<std::uint32_t> {
        co_return (
          co_await wal_writer_contract::wal_files_held(files, spec, drive))
          .files;
    };
    take((co_await life(true)).failure.outcome());
    require(
      co_await held() == 4, "the first start did not hold the WAL's files");
    const auto directory = take(paths.spares(0, local_spare_kind::wal));
    auto before = co_await listed_names(files, directory, drive);
    require(!before.empty(), "the WAL kept no spare to lose");
    take(
      co_await drive.lifecycle(files.remove_file(take(local_child_path(
        directory, take(runtime::file_name::make(before.front())))))));
    take(co_await drive.lifecycle(files.sync_directory(directory)));
    before.erase(before.begin());
    const auto began = co_await life(false);
    const auto after = co_await listed_names(files, directory, drive);
    std::optional<runtime::file_path> made;
    for (const auto& name : after)
        if (!std::ranges::binary_search(before, name))
            made = take(local_child_path(
              directory, take(runtime::file_name::make(name))));
    if (!found(made)) co_return;
    if (how != spare_failure::space_left) {
        const auto& error = began.failure.error();
        const auto expected
          = how == spare_failure::device
              ? runtime::file_failure_detail::device_io
            : how == spare_failure::permission
              ? runtime::file_failure_detail::permission
              : runtime::file_failure_detail::descriptor_limit;
        require(
          began.state == engine_state::stopped && error
            && runtime::file_detail(*error) == expected,
          "a start whose spare failed for its device did not fail with that "
          "failure");
        require(
          !made && co_await held() == 3,
          "a start whose spare failed for its device left part of it");
    } else {
        take(began.failure.outcome());
        require(
          began.state == engine_state::ready && began.wal_spares_unmade == 1
            && began.wal_spares_left == 1,
          "a start whose spare ran out of space and could not be unlinked "
          "did not count it unmade and left");
        require(
          made && take(co_await drive.lifecycle(files.exists(*made))),
          "a spare whose unlink failed is not where it was made");
    }
    const auto again = co_await life(true);
    take(again.failure.outcome());
    require(
      again.state == engine_state::ready && again.wal_spares_unmade == 0
        && again.wal_spares_left == 0 && co_await held() == 4,
      "the start after a spare's failure, with nothing failing, did not hold "
      "every file");
}

// A fresh successor body whose zeros' flush fails for its device fails the WAL,
// and the shard makes no new segment.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer,
  typename Found>
seastar::future<> wal_body_failed(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  const engine_budgets& budgets,
  Driver drive,
  Timer& timer,
  Found found) {
    using access = local_engine_test_access;
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    co_await installation_contract::bootstrap(
      files, owner, spec, budgets.metadata, work, drive);
    const std::array devices{spec};
    const auto paths = take(local_paths::make(spec.root));
    auto config = wal_placed();
    config.wal = wal_writer_contract::with_defaults();
    config.wal.capacity_bytes = byte_count{64_KiB};
    // Zero-written only in part, so that no file is held whole and no spare
    // is made: the body is a fresh file.
    config.wal.preallocation_bytes = byte_count{32_KiB};
    lifecycle::told heard;
    failures_heard failures;
    auto engine = made_engine<Clock>(
      files, owner, devices, spec, budgets, config);
    runtime::first_failure failed;
    bool armed = false;
    try {
        const auto began = co_await drive.lifecycle(engine.start(
          timer,
          timer.deadlines(),
          {},
          {heard.sink(), failures.sink(), {}},
          0));
        take(began.failure.outcome());
        const bool ready = co_await drive.lifecycle(
          access::wal(*engine)->successor_made());
        std::optional<runtime::file_path> body;
        if (ready)
            for (const auto& bucket : co_await listed_names(
                   files,
                   take(paths.buckets(0, local_bucket_kind::wal)),
                   drive)) {
                const auto directory = take(local_child_path(
                  take(paths.buckets(0, local_bucket_kind::wal)),
                  take(runtime::file_name::make(bucket))));
                for (const auto& name :
                     co_await listed_names(files, directory, drive))
                    if (name.find(".tmp-") != std::string::npos)
                        body = take(local_child_path(
                          directory, take(runtime::file_name::make(name))));
            }
        armed = found(body);
        if (armed) {
            const auto& error = access::wal(*engine)->failure().error();
            require(
              !ready && error
                && runtime::file_detail(*error)
                     == runtime::file_failure_detail::device_io,
              "a WAL whose next file failed for its device went on, or did "
              "not keep that failure");
            shared_out<Clock>(*engine);
            const auto made = co_await drive.lifecycle(
              engine->table()->create(lifecycle::creation(spec, 1), work));
            // Refused by whichever step meets the failure first, with the
            // device's failure kept in its latch
            // (local_control_owner::share_device_latch()).
            require(
              !made
                && (made.error().code() == errc::closed || fails_device(made.error())),
              "a shard whose WAL failed made a new segment");
        }
    } catch (...) {
        failed.observe(std::current_exception());
    }
    auto stopped = co_await drive.lifecycle(engine->stop());
    if (!armed) failed.observe(std::move(stopped));
    take(failed.outcome());
}

// A segment a crash left unsealed is sealed while the shard runs at the
// boundary R its restart published, reading nothing from the WAL and holding no
// cutoff; every batch reads back after it.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer>
seastar::future<> recovered_sealed_while_running(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  const engine_budgets& budgets,
  Driver drive,
  Timer& timer) {
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    co_await installation_contract::bootstrap(
      files, owner, spec, budgets.metadata, work, drive);
    const std::array devices{spec};
    const auto make = [&] {
        return made_engine<Clock>(
          files, owner, devices, spec, budgets, wal_placed());
    };
    const auto a = appends::context(1);
    constexpr std::uint64_t floor = 40;
    const auto stamp = [](std::uint64_t logical) {
        return runtime::wall_time{
          static_cast<runtime::wall_time::rep>(1'000 + 10 * logical)};
    };
    std::vector<runtime::wall_time> first_read;
    {
        lifecycle::told heard;
        auto engine = make();
        runtime::first_failure failed;
        try {
            const auto began = co_await drive.lifecycle(engine.start(
              timer, timer.deadlines(), {}, {heard.sink(), {}, {}}, 0));
            take(began.failure.outcome());
            shared_out<Clock>(*engine);
            auto fed = lifecycle::creation(spec, 1);
            fed.readers = 1;
            const auto target = take(
              co_await drive.lifecycle(engine->table()->create(fed, work)));
            for (std::uint64_t logical = 100; logical != 103; ++logical) {
                auto request = co_await appends::request(
                  appends::child_wire(logical, 1), budgets.appends, work);
                request.append_time = stamp(logical);
                static_cast<void>(appends::durable(
                  co_await appends::settle(
                    engine->append()->append(target, std::move(request), work),
                    drive)));
                co_await appends::covered<Clock>(
                  *engine->append(), drive, timer);
            }
            auto session = take(
              co_await drive.lifecycle(engine->table()->open_session(
                a, lifecycle::sight(200), budgets.readers, work)));
            const auto whole = co_await lifecycle::read_all(
              session, 100, drive);
            require(
              lifecycle::begins(whole, {100, 101, 102}),
              "a segment that is appended to did not read back its batches");
            for (const auto& batch : whole.batches)
                first_read.push_back(batch.append_time);
            require(
              first_read[0] == stamp(100) && first_read[2] == stamp(102),
              "a segment that is appended to did not read back each batch's "
              "append time");
        } catch (...) {
            failed.observe(std::current_exception());
        }
        failed.observe(co_await drive.lifecycle(engine->stop()));
        take(failed.outcome());
    }
    lifecycle::told heard;
    auto engine = make();
    runtime::first_failure failed;
    try {
        const std::array catalog{listed(1)};
        const auto began = co_await drive.lifecycle(engine.start(
          timer, timer.deadlines(), catalog, {heard.sink(), {}, {}}, floor));
        take(began.failure.outcome());
        auto& table = *engine->table();
        auto& checkpoint = *engine->checkpoint();
        const auto boundary = table.recovered_boundary(a);
        require(
          began.state == engine_state::ready && began.recovered == 1
            && began.adoptable == 0 && began.entries.size() == 1
            && began.cut_floor == floor && began.head_start && boundary
            && boundary->times && boundary->logical_end.value() == 103,
          "a restart did not take in its unsealed segment at R");
        const auto& row = began.entries[0];
        require(
          row.state == recovery_entry_state::target && row.recovered
            && !row.adoptable && !row.sealed && !row.unavailable
            && row.recovered_file_end == boundary->file_end
            && row.recovered_end == boundary->logical_end
            && row.times == boundary->times,
          "a recovered segment's row does not carry R");
        // What its recovered seal will walk counts among the shard's unsealed
        // bytes from its adoption.
        const auto recovered_bytes = segment_table_test_access::unsealed_total(
          table);
        require(
          recovered_bytes != 0 && recovered_bytes <= boundary->file_end.value()
            && segment_table_test_access::unsealed_untold(table) == 0,
          "a recovered segment's bytes were not counted at its adoption, or "
          "were counted as untold");
        shared_out<Clock>(*engine);
        const auto next = take(
          co_await drive.lifecycle(
            table.create(lifecycle::creation(spec, 2), work)));
        co_await lifecycle::append_one<Clock>(
          *engine->append(), next, 100, 2, budgets.appends, work, drive, timer);
        require(
          segment_table_test_access::unsealed_total(table)
            == recovered_bytes
                 + segment_table_test_access::unsealed_untold(table),
          "a segment that takes appends counted a recovered segment's bytes "
          "as its own");
        const auto walks = segment_table_test_access::extent_walks(table);
        auto sealing = table.seal_recovered(a, boundary->file_end, 7);
        // The checkpoint is asked for only once the seal reached its first wait
        // on the device, so its cut races nothing of the seal's.
        bool unheld = !checkpoint.kept();
        for (unsigned spins = 0; spins != 10'000 && !sealing.available();
             ++spins) {
            unheld = unheld && checkpoint.holds() == 0;
            co_await seastar::yield();
        }
        unheld = unheld && checkpoint.holds() == 0 && !checkpoint.kept();
        const auto run = take(co_await drive.lifecycle(checkpoint.request()));
        const auto moved = run.end.compare(
          checkpoint.owner(), *began.head_start, checkpoint.owner());
        auto sealed = co_await drive.lifecycle(std::move(sealing));
        lifecycle::succeeded("a recovered seal", sealed.failure.outcome());
        require(
          unheld && moved && *moved == std::strong_ordering::greater,
          "a recovered seal held the cutoff, or a checkpoint while it "
          "sealed did not move the cutoff past the restart's head");
        require(
          sealed.decided
            && sealed.decided->status == recovery_decision_status::created
            && sealed.decided->record.value.prepare_digest
                 == empty_suffix_plan(a, boundary->file_end)
            && sealed.sealed && sealed.sealed->seal.extent
            && sealed.sealed->seal.index && sealed.sealed->mark
            && sealed.expected && table.life(a) == segment_life::sealed
            && segment_table_test_access::extent_walks(table) == walks + 1,
          "a recovered seal did not name the empty plan, an index, its "
          "mark, or walked its extent other than once");
        require(
          segment_table_test_access::unsealed_total(table)
            == segment_table_test_access::unsealed_untold(table),
          "a recovered segment's bytes stayed counted after its seal");
        require(
          sealed.sealed->seal.times == row.times
            && sealed.expected->extent.coverage.bytes().end()
                 <= boundary->file_end,
          "a seal at R does not carry R's times");
        const auto paths = take(local_paths::make(spec.root));
        require(
          !take(
            co_await drive.lifecycle(files.exists(take(paths.sequence_file(
              0,
              local_sequence_file::decision,
              sealed.decided->record.pin.sequence.value()))))),
          "a recovered seal's decision was not retired");
        const auto decoded = lifecycle::recoded(*sealed.expected);
        take(co_await drive.lifecycle(table.close_segment(a)));
        const auto cold = segment_table_test_access::extent_walks(table);
        {
            auto session = take(
              co_await drive.lifecycle(table.open_session(
                a, lifecycle::sight(200), budgets.readers, work, &decoded)));
            const auto whole = co_await lifecycle::read_all(
              session, 100, drive);
            require(
              lifecycle::begins(whole, {100, 101, 102})
                && whole.stop == segment_read_stop::end_of_segment,
              "a reported batch did not read back after its recovered seal");
            for (std::size_t i = 0; i != whole.batches.size(); ++i)
                require(
                  whole.batches[i].append_time == first_read[i]
                    && first_read[i] == stamp(100 + i),
                  "a batch read back after its recovered seal did not carry "
                  "the append time it was read with in the first life");
        }
        require(
          segment_table_test_access::extent_walks(table) == cold,
          "a cold open of a recovered seal walked its extent");
    } catch (...) {
        failed.observe(std::current_exception());
    }
    failed.observe(co_await drive.lifecycle(engine->stop()));
    take(failed.outcome());
}

// A seal whose decisions' directory sync fails for its device after the rename
// fences the log, told once as a failure of the control record's device; a
// later seal is refused.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer,
  typename Found>
seastar::future<> decision_log_fence_told(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  const engine_budgets& budgets,
  Driver drive,
  Timer& timer,
  Found found) {
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    co_await installation_contract::bootstrap(
      files, owner, spec, budgets.metadata, work, drive);
    const std::array devices{spec};
    const auto make = [&] {
        return made_engine<Clock>(
          files, owner, devices, spec, budgets, wal_placed());
    };
    const auto a = appends::context(1);
    {
        lifecycle::told heard;
        auto engine = make();
        runtime::first_failure failed;
        try {
            const auto began = co_await drive.lifecycle(engine.start(
              timer, timer.deadlines(), {}, {heard.sink(), {}, {}}, 0));
            take(began.failure.outcome());
            shared_out<Clock>(*engine);
            const auto target = take(
              co_await drive.lifecycle(
                engine->table()->create(lifecycle::creation(spec, 1), work)));
            for (std::uint64_t logical = 100; logical != 103; ++logical)
                co_await lifecycle::append_one<Clock>(
                  *engine->append(),
                  target,
                  logical,
                  1,
                  budgets.appends,
                  work,
                  drive,
                  timer);
        } catch (...) {
            failed.observe(std::current_exception());
        }
        failed.observe(co_await drive.lifecycle(engine->stop()));
        take(failed.outcome());
    }
    const auto paths = take(local_paths::make(spec.root));
    const auto record = take(
      paths.sequence_file(0, local_sequence_file::decision, 1));
    const auto directory = recovery_contract::parent_of(record);
    lifecycle::told heard;
    failures_heard failures;
    auto engine = make();
    runtime::first_failure failed;
    bool armed = false;
    try {
        const std::array catalog{listed(1)};
        const auto began = co_await drive.lifecycle(engine.start(
          timer,
          timer.deadlines(),
          catalog,
          {heard.sink(), failures.sink(), {}},
          0));
        take(began.failure.outcome());
        auto& table = *engine->table();
        const auto boundary = table.recovered_boundary(a);
        require(
          began.recovered == 1 && boundary,
          "a restart did not take in its unsealed segment at R");
        armed = found(directory);
        if (armed) {
            const auto sealed = co_await drive.lifecycle(
              table.seal_recovered(a, boundary->file_end, 7));
            const auto& error = engine->failure().error();
            require(
              sealed.failure.failed()
                && failures.count(local_storage_path::control) == 1 && error
                && runtime::file_detail(*error)
                     == runtime::file_failure_detail::device_io,
              "a decision log fenced by a decision that may exist was not "
              "told as the control device's failure, or the engine did not "
              "keep it");
            const auto& told = *std::ranges::find_if(
              failures.reports, [](const local_storage_failure& failure) {
                  return failure.path == local_storage_path::control;
              });
            require(
              appends::told_detail(told)
                  == runtime::file_failure_detail::device_io
                && !told.segment && !told.device,
              "a fenced decision log was told with another cause or place");
            const auto again = co_await drive.lifecycle(
              table.seal_recovered(a, boundary->file_end, 7));
            const auto& refused = again.failure.error();
            require(
              refused && refused->code() == errc::closed
                && failures.count(local_storage_path::control) == 1,
              "a fenced decision log took a later seal, or was told again");
        }
    } catch (...) {
        failed.observe(std::current_exception());
    }
    auto stopped = co_await drive.lifecycle(engine->stop());
    if (!armed) failed.observe(std::move(stopped));
    take(failed.outcome());
}

// On one device for everything, a segment's barrier flush that fails there
// fails the engine, as the WAL's would, beside the segment's own failure.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer,
  typename Found>
seastar::future<> combined_device_segment_failure(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  const engine_budgets& budgets,
  Driver drive,
  Timer& timer,
  Found found,
  runtime::file_failure_detail detail) {
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    co_await installation_contract::bootstrap(
      files, owner, spec, budgets.metadata, work, drive);
    const std::array devices{spec};
    lifecycle::told heard;
    failures_heard failures;
    auto engine = made_engine<Clock>(
      files, owner, devices, spec, budgets, configuration());
    runtime::first_failure failed;
    bool armed = false;
    try {
        const auto began = co_await drive.lifecycle(engine.start(
          timer,
          timer.deadlines(),
          {},
          {heard.sink(), failures.sink(), {}},
          0));
        take(began.failure.outcome());
        shared_out<Clock>(*engine);
        // Written with ordinary writes, whose barrier is a flush.
        const auto target = take(
          co_await drive.lifecycle(engine->table()->create(
            lifecycle::whole_bound_creation(spec, 1), work)));
        co_await lifecycle::append_one<Clock>(
          *engine->append(),
          target,
          100,
          1,
          budgets.appends,
          work,
          drive,
          timer);
        armed = found(appends::segment_path(spec, 1));
        if (armed) {
            auto stages = engine->append()->append(
              target,
              co_await appends::request(
                appends::child_wire(101, 1), budgets.appends, work),
              work);
            static_cast<void>(
              co_await drive.lifecycle(std::move(stages.accepted)));
            const auto outcome = co_await drive.lifecycle(
              std::move(stages.result));
            const auto& error = engine->failure().error();
            const auto told = std::ranges::find_if(
              failures.reports, [](const local_storage_failure& failure) {
                  return failure.path == local_storage_path::segment;
              });
            require(
              outcome.status != local_append_status::durable
                && failures.count(local_storage_path::segment) == 1
                && told != failures.reports.end()
                && told->device == spec.owner.device(),
              "a segment whose barrier failed for its device was "
              "acknowledged, or not told with its device");
            require(
              error && runtime::file_detail(*error) == detail,
              "a device failure of a segment on the device that holds the "
              "WAL and the control record did not fail the engine");
        }
    } catch (...) {
        failed.observe(std::current_exception());
    }
    auto stopped = co_await drive.lifecycle(engine->stop());
    if (!armed) failed.observe(std::move(stopped));
    take(failed.outcome());
}

// After the WAL's barrier flush fails on a device that forgets what a failed
// flush covered, a later segment barrier there must not stand in for the WAL's:
// after a crash every acknowledged batch reads back.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer,
  typename Found,
  typename Crash>
seastar::future<> combined_device_wal_failure(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  const engine_budgets& budgets,
  Driver drive,
  Timer& timer,
  Found found,
  Crash crash) {
    using access = local_engine_test_access;
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    co_await installation_contract::bootstrap(
      files, owner, spec, budgets.metadata, work, drive);
    const std::array devices{spec};
    auto config = wal_placed();
    config.append.held_run_bytes = byte_count{};
    const auto make = [&] {
        return made_engine<Clock>(files, owner, devices, spec, budgets, config);
    };
    const auto a = appends::context(1);
    // The newest logical offset acknowledged, plus one.
    std::uint64_t acknowledged = 0;
    {
        lifecycle::told heard;
        failures_heard failures;
        auto engine = make();
        runtime::first_failure failed;
        bool crashed = false, finding = false;
        try {
            const auto began = co_await drive.lifecycle(engine.start(
              timer,
              timer.deadlines(),
              {},
              {heard.sink(), failures.sink(), {}},
              0));
            take(began.failure.outcome());
            shared_out<Clock>(*engine);
            const auto target = take(
              co_await drive.lifecycle(
                engine->table()->create(lifecycle::creation(spec, 1), work)));
            co_await lifecycle::append_one<Clock>(
              *engine->append(),
              target,
              100,
              1,
              budgets.appends,
              work,
              drive,
              timer);
            acknowledged = 101;
            const auto head = access::wal(*engine)->prepared_head();
            require(head.has_value(), "the WAL has no head");
            finding = !found(appends::wal_path(spec, head->incarnation));
            if (!finding) {
                auto stages = engine->append()->append(
                  target,
                  co_await appends::request(
                    appends::child_wire(101, 1), budgets.appends, work),
                  work);
                static_cast<void>(
                  co_await drive.lifecycle(std::move(stages.accepted)));
                const auto outcome = co_await drive.lifecycle(
                  std::move(stages.result));
                co_await appends::covered<Clock>(
                  *engine->append(), drive, timer);
                if (outcome.status == local_append_status::durable)
                    acknowledged = 102;
                const auto told = std::ranges::find_if(
                  failures.reports, [](const local_storage_failure& failure) {
                      return failure.path == local_storage_path::wal;
                  });
                // The WAL's is its control device's, which names it: the
                // report itself names no segment and no device.
                require(
                  failures.count(local_storage_path::wal) == 1 && !told->segment
                    && !told->device && told->failure.failed(),
                  "the WAL's failure was not told once, as the WAL's");
                crashed = true;
                co_await crash(*engine);
            }
        } catch (...) {
            failed.observe(std::current_exception());
        }
        if (!crashed) failed.observe(co_await drive.lifecycle(engine->stop()));
        take(failed.outcome());
        if (finding) co_return;
    }
    lifecycle::told heard;
    auto engine = make();
    runtime::first_failure failed;
    try {
        const std::array catalog{listed(1)};
        const auto began = co_await drive.lifecycle(engine.start(
          timer, timer.deadlines(), catalog, {heard.sink(), {}, {}}, 0));
        take(began.failure.outcome());
        const auto boundary = engine->table()->recovered_boundary(a);
        require(
          began.recovered == 1 && boundary
            && boundary->logical_end.value() >= acknowledged,
          "a batch acknowledged on the device whose WAL flush failed did not "
          "survive its crash");
    } catch (...) {
        failed.observe(std::current_exception());
    }
    failed.observe(co_await drive.lifecycle(engine->stop()));
    take(failed.outcome());
}

// A creation whose zero-written window's flush fails for the device fails, and
// its writer's latch keeps that failure, so that no receipt follows on the
// device. The segment table tells the engine once, as its segment's failure on
// that device.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer,
  typename Found>
seastar::future<> creation_failure_latches_device(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  const engine_budgets& budgets,
  Driver drive,
  Timer& timer,
  Found found) {
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    co_await installation_contract::bootstrap(
      files, owner, spec, budgets.metadata, work, drive);
    const std::array devices{spec};
    lifecycle::told heard;
    failures_heard failures;
    auto engine = made_engine<Clock>(
      files, owner, devices, spec, budgets, configuration());
    runtime::first_failure failed;
    bool armed = false;
    try {
        const auto began = co_await drive.lifecycle(engine.start(
          timer,
          timer.deadlines(),
          {},
          {heard.sink(), failures.sink(), {}},
          0));
        take(began.failure.outcome());
        shared_out<Clock>(*engine);
        const auto created = co_await drive.lifecycle(
          engine->table()->create(lifecycle::creation(spec, 1), work));
        armed = found(appends::segment_path(spec, 1));
        if (armed) {
            require(
              !created
                && runtime::file_detail(created.error())
                     == runtime::file_failure_detail::device_io,
              "a creation whose window flush failed for its device "
              "succeeded");
            const auto& told = failures.reports;
            require(
              failures.count(local_storage_path::segment) == 1
                && told.front().path == local_storage_path::segment
                && told.front().segment == appends::context(1)
                && told.front().device == spec.owner.device()
                && told.front().failure.error()
                && runtime::file_detail(*told.front().failure.error())
                     == runtime::file_failure_detail::device_io
                && engine->failure().failed(),
              "a creation's failure for its device was not told once as its "
              "segment's, on that device, or the engine did not keep it");
            const auto latch = take(
              engine->append()->device_latch_of(spec.owner.device()));
            require(
              latch->failure()
                && runtime::file_detail(*latch->failure())
                     == runtime::file_failure_detail::device_io,
              "a creation's failure for its device was not kept for the "
              "owners there");
        } else {
            static_cast<void>(take(created));
        }
    } catch (...) {
        failed.observe(std::current_exception());
    }
    auto stopped = co_await drive.lifecycle(engine->stop());
    if (!armed) failed.observe(std::move(stopped));
    take(failed.outcome());
}

// A start that follows a withheld failure seal carries out the seal its durable
// decision asked for, and the segment's batches read back.
template<
  runtime::monotonic_clock Clock,
  typename Driver,
  typename Timer,
  typename Make>
seastar::future<> withheld_decision_carried(
  workload_budget& budget,
  Driver drive,
  Timer& timer,
  std::uint64_t generation,
  Make make) {
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    lifecycle::told heard;
    auto engine = make();
    runtime::first_failure failed;
    try {
        const std::array catalog{listed(generation)};
        const auto began = co_await drive.lifecycle(engine.start(
          timer, timer.deadlines(), catalog, {heard.sink(), {}, {}}, 0));
        take(began.failure.outcome());
        require(
          began.state == engine_state::ready && began.executed == 1
            && began.entries.size() == 1 && began.entries[0].executed
            && began.entries[0].sealed,
          "a start did not carry out the seal a withheld failure seal's "
          "decision asked for");
        require(
          began.found_sealed.size() == 1,
          "a segment a start sealed was not reported sealed");
        const auto found = decode_sealed_expectation(
          began.found_sealed[0].expected.bytes());
        require(
          static_cast<bool>(found), "a sealed segment has no expectation");
        auto session = take(
          co_await drive.lifecycle(engine->table()->open_session(
            appends::context(generation),
            lifecycle::sight(200),
            budget,
            work,
            &*found)));
        const auto whole = co_await lifecycle::read_all(session, 100, drive);
        require(
          lifecycle::begins(whole, {100, 101}),
          "a batch the withheld seal covered did not read back");
    } catch (...) {
        failed.observe(std::current_exception());
    }
    failed.observe(co_await drive.lifecycle(engine->stop()));
    take(failed.outcome());
}

// A start that follows a withheld live seal takes the segment in unsealed at R,
// and its recovered seal derives it from the file.
template<
  runtime::monotonic_clock Clock,
  typename Driver,
  typename Timer,
  typename Make>
seastar::future<> withheld_live_seal_derived(
  workload_budget& budget,
  Driver drive,
  Timer& timer,
  std::uint64_t generation,
  Make make) {
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    const auto a = appends::context(generation);
    lifecycle::told heard;
    auto engine = make();
    runtime::first_failure failed;
    try {
        const std::array catalog{listed(generation)};
        const auto began = co_await drive.lifecycle(engine.start(
          timer, timer.deadlines(), catalog, {heard.sink(), {}, {}}, 0));
        take(began.failure.outcome());
        auto& table = *engine->table();
        const auto boundary = table.recovered_boundary(a);
        require(
          began.state == engine_state::ready && began.executed == 0
            && began.recovered == 1 && began.entries.size() == 1
            && began.entries[0].recovered && !began.entries[0].sealed
            && boundary,
          "a start did not take in, unsealed, a segment whose live seal was "
          "withheld");
        const auto pools = uniform_shares(
          *engine->placement(), byte_count{1_GiB});
        engine->placement()->sampled(pools, Clock::now());
        auto sealed = co_await drive.lifecycle(
          table.seal_recovered(a, boundary->file_end, 7));
        lifecycle::succeeded("a recovered seal", sealed.failure.outcome());
        require(
          sealed.decided && sealed.sealed && sealed.sealed->seal.extent
            && sealed.expected && table.life(a) == segment_life::sealed,
          "the recovered seal of a segment whose live seal was withheld did "
          "not seal it");
        const auto expected = *sealed.expected;
        take(co_await drive.lifecycle(table.close_segment(a)));
        auto session = take(
          co_await drive.lifecycle(table.open_session(
            a, lifecycle::sight(200), budget, work, &expected)));
        const auto whole = co_await lifecycle::read_all(session, 100, drive);
        require(
          lifecycle::begins(whole, {100, 101}),
          "a batch below a withheld live seal did not read back after its "
          "recovered seal");
    } catch (...) {
        failed.observe(std::current_exception());
    }
    failed.observe(co_await drive.lifecycle(engine->stop()));
    take(failed.outcome());
}

// A seal on a device whose latch holds a failure gives no sealed outcome and no
// publication, and fails the engine on the control record's device; after a
// crash the next start takes the segment in unsealed and its recovered seal
// derives it.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer>
seastar::future<> live_seal_withheld_on_control_device(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  const engine_budgets& budgets,
  Driver drive,
  Timer& timer) {
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    co_await installation_contract::bootstrap(
      files, owner, spec, budgets.metadata, work, drive);
    const std::array devices{spec};
    const auto make = [&] {
        return made_engine<Clock>(
          files, owner, devices, spec, budgets, wal_placed());
    };
    const auto a = appends::context(1);
    {
        lifecycle::told heard;
        failures_heard failures;
        auto engine = make();
        runtime::first_failure failed;
        try {
            const auto began = co_await drive.lifecycle(engine.start(
              timer,
              timer.deadlines(),
              {},
              {heard.sink(), failures.sink(), {}},
              0));
            take(began.failure.outcome());
            shared_out<Clock>(*engine);
            auto& table = *engine->table();
            const auto target = take(
              co_await drive.lifecycle(
                table.create(lifecycle::creation(spec, 1), work)));
            for (const std::uint64_t logical : {100U, 101U})
                co_await lifecycle::append_one<Clock>(
                  *engine->append(),
                  target,
                  logical,
                  1,
                  budgets.appends,
                  work,
                  drive,
                  timer);
            take(engine->append()->device_latch_of(spec.owner.device()))
              ->observe(
                runtime::make_file_error(
                  errc::io_failure, runtime::file_failure_detail::device_io));
            const auto sealed = co_await drive.lifecycle(table.seal(a));
            {
                const auto& why = sealed.failure.error();
                const auto& ended = engine->failure().error();
                require(
                  why
                    && runtime::file_detail(*why)
                         == runtime::file_failure_detail::device_io
                    && !sealed.extent && table.life(a) == segment_life::failed,
                  "a seal on a device whose latch holds a failure gave a "
                  "sealed outcome");
                require(
                  failures.count(local_storage_path::segment) == 1
                    && failures.reports.back().segment == a
                    && failures.reports.back().device == spec.owner.device()
                    && ended
                    && runtime::file_detail(*ended)
                         == runtime::file_failure_detail::device_io,
                  "a withheld seal on the device that holds the control "
                  "record was not told as its segment's failure, or did not "
                  "fail the engine");
                // Failed by its own seal, not by fail(): it has no failure
                // seal while the shard runs.
                const auto decided = co_await drive.lifecycle(
                  table.seal_failed(a, runtime::file_position{}, 1));
                require(
                  !table.failed_boundary(a) && !decided.decided
                    && !decided.sealed && decided.failure.failed(),
                  "a withheld seal's segment was decided while the shard "
                  "ran");
                take(co_await drive.lifecycle(files.crash()));
            }
        } catch (...) {
            failed.observe(std::current_exception());
        }
        static_cast<void>(co_await drive.lifecycle(engine->stop()));
        files.power_on();
        take(failed.outcome());
    }
    co_await withheld_live_seal_derived<Clock>(
      budgets.appends, drive, timer, 1, make);
}

inline runtime::file_path checkpoint_bundles(const local_device_spec& spec) {
    const auto first = take(
      take(local_paths::make(spec.root))
        .sequence_file(0, local_sequence_file::checkpoint, 1));
    return recovery_contract::parent_of(first);
}

// A segment failed for want of space, with a failure in its device's latch,
// gives no proof from the device, and its cutoff stays held so its PREPAREs
// hold the WAL; after a crash the next start derives the segment from the file
// and the WAL.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer>
seastar::future<> failure_seal_withheld_on_latched_device(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  const engine_budgets& budgets,
  Driver drive,
  Timer& timer,
  const local_device_spec* data = nullptr) {
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    const auto& on = data ? *data : spec;
    std::vector<local_device_spec> devices{spec};
    if (data) {
        devices.push_back(*data);
        auto initialized = co_await drive.lifecycle(initialize_local_stores(
          files,
          owner,
          std::span<const local_device_spec>{devices},
          {local_store_intent::create_or_resume},
          budgets.metadata,
          store_contract::limits(),
          work,
          storage::testing::local_walks_here{}));
        take(initialized.failure.outcome());
    } else {
        co_await installation_contract::bootstrap(
          files, owner, spec, budgets.metadata, work, drive);
    }
    const auto make = [&] {
        return made_engine<Clock>(
          files,
          owner,
          std::span<const local_device_spec>{devices},
          spec,
          budgets,
          wal_placed());
    };
    const auto a = appends::context(1);
    const auto paths = take(local_paths::make(on.root));
    const auto objects = take(local_child_path(
      take(paths.segment(0, {a.segment(), a.generation()})),
      take(runtime::file_name::make("objects"))));
    {
        lifecycle::told heard;
        auto engine = make();
        runtime::first_failure failed;
        try {
            const auto began = co_await drive.lifecycle(engine.start(
              timer, timer.deadlines(), {}, {heard.sink(), {}, {}}, 0));
            take(began.failure.outcome());
            shared_out<Clock>(*engine);
            auto& table = *engine->table();
            const auto target = take(
              co_await drive.lifecycle(
                table.create(lifecycle::creation(on, 1), work)));
            for (const std::uint64_t logical : {100U, 101U})
                co_await lifecycle::append_one<Clock>(
                  *engine->append(),
                  target,
                  logical,
                  1,
                  budgets.appends,
                  work,
                  drive,
                  timer);
            require(
              table.fail(
                a,
                lifecycle::file_failure_of(
                  runtime::file_failure_detail::no_space))
                == std::optional{segment_failure_kind::space},
              "a failure for want of space is not of its space");
            co_await lifecycle::left_append_owner<Clock>(
              table, a, drive, timer);
            const auto end = *table.failed_boundary(a)->sealable;
            take(engine->append()->device_latch_of(on.owner.device()))
              ->observe(
                runtime::make_file_error(
                  errc::io_failure, runtime::file_failure_detail::device_io));
            const auto decided = co_await drive.lifecycle(
              table.seal_failed(a, end, 1));
            const auto& why = decided.failure.error();
            const auto bundles = co_await listed_names(files, objects, drive);
            require(
              decided.decided.has_value() == (data != nullptr)
                && !decided.sealed && !decided.room_wanted && why
                && runtime::file_detail(*why)
                     == runtime::file_failure_detail::device_io
                && bundles.empty() && engine->checkpoint()->holds() == 1
                && table.life(a) == segment_life::failed,
              "a failure seal on a device whose latch holds a failure gave a "
              "proof from it, or let its PREPAREs go");
            take(co_await drive.lifecycle(files.crash()));
        } catch (...) {
            failed.observe(std::current_exception());
        }
        static_cast<void>(co_await drive.lifecycle(engine->stop()));
        files.power_on();
        take(failed.outcome());
    }
    if (data)
        co_await withheld_decision_carried<Clock>(
          budgets.appends, drive, timer, 1, make);
    else
        co_await withheld_live_seal_derived<Clock>(
          budgets.appends, drive, timer, 1, make);
}

// An index a failure seal could not name is built again from the data and named
// while the shard runs, long after the start gave its lease back: the rebuild
// is the maintenance budget's. `ready(objects)` is called before the seal with
// the directory its bundles are in, and answers whether the seal's publication
// of the index and the one after it meet no space there.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer,
  typename Ready>
seastar::future<> owed_index_built_while_running(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  const engine_budgets& budgets,
  Driver drive,
  Timer& timer,
  Ready ready) {
    using access = segment_table_test_access;
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    co_await installation_contract::bootstrap(
      files, owner, spec, budgets.metadata, work, drive);
    const std::array devices{spec};
    const auto a = appends::context(1);
    const auto paths = take(local_paths::make(spec.root));
    const auto objects = take(local_child_path(
      take(paths.segment(0, {a.segment(), a.generation()})),
      take(runtime::file_name::make("objects"))));
    lifecycle::told heard;
    auto engine = made_engine<Clock>(
      files, owner, devices, spec, budgets, configuration());
    runtime::first_failure failed;
    try {
        const auto began = co_await drive.lifecycle(engine.start(
          timer, timer.deadlines(), {}, {heard.sink(), {}, {}}, 0));
        take(began.failure.outcome());
        shared_out<Clock>(*engine);
        auto& table = *engine->table();
        const auto target = take(
          co_await drive.lifecycle(
            table.create(lifecycle::creation(spec, 1), work)));
        for (const std::uint64_t logical : {100U, 101U})
            co_await lifecycle::append_one<Clock>(
              *engine->append(),
              target,
              logical,
              1,
              budgets.appends,
              work,
              drive,
              timer);
        runtime::first_failure own;
        own.observe(detail::path_error(errc::resource_exhausted));
        static_cast<void>(table.fail(a, own));
        const auto end = co_await lifecycle::released_end<Clock>(
          table, a, drive, timer);
        const bool owed = ready(objects);
        const auto sealed = co_await drive.lifecycle(
          table.seal_failed(a, end, 1));
        take(sealed.failure.outcome());
        require(
          sealed.sealed && sealed.expected
            && sealed.expected->publication.roots.size() == (owed ? 1U : 2U),
          "a failure seal named an index it could not publish, or left out one "
          "it could");
        if (owed) {
            const auto quiet = [&] { return !access::publishing(table); };
            require(
              co_await lifecycle::eventually<Clock>(drive, timer, quiet)
                && access::index_publications(table) == 0,
              "an index publication that meets no space did not end unnamed");
            // Closed, the owner lets the index go; opened again, it owes one
            // that only its data gives.
            take(co_await drive.lifecycle(table.close_segment(a)));
            auto session = take(
              co_await drive.lifecycle(table.open_session(
                a,
                lifecycle::sight(200),
                budgets.readers,
                work,
                &*sealed.expected)));
            const auto read = co_await lifecycle::read_all(session, 100, drive);
            require(
              lifecycle::begins(read, {100, 101}),
              "a segment whose index is owed did not read back");
            require(
              co_await lifecycle::eventually<Clock>(
                drive,
                timer,
                [&] {
                    return quiet() && access::index_publications(table) == 1;
                })
                && access::extent_walks(table) == 2,
              "an owed index was not built again and named once the start's "
              "lease was given back");
        }
    } catch (...) {
        failed.observe(std::current_exception());
    }
    failed.observe(co_await drive.lifecycle(engine->stop()));
    take(failed.outcome());
}

// A checkpoint on a device whose latch holds a failure publishes no bundle and
// fails with the device's cause: a device that failed an I/O is trusted for no
// later proof.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer>
seastar::future<> checkpoint_withheld_on_latched_device(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  const engine_budgets& budgets,
  Driver drive,
  Timer& timer) {
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    co_await installation_contract::bootstrap(
      files, owner, spec, budgets.metadata, work, drive);
    const std::array devices{spec};
    auto engine = made_engine<Clock>(
      files, owner, devices, spec, budgets, wal_placed());
    const auto bundles = checkpoint_bundles(spec);
    lifecycle::told heard;
    runtime::first_failure failed;
    try {
        const auto began = co_await drive.lifecycle(engine.start(
          timer, timer.deadlines(), {}, {heard.sink(), {}, {}}, 0));
        take(began.failure.outcome());
        shared_out<Clock>(*engine);
        auto& table = *engine->table();
        auto& checkpoint = *engine->checkpoint();
        const auto target = take(
          co_await drive.lifecycle(
            table.create(lifecycle::creation(spec, 1), work)));
        for (const std::uint64_t logical : {100U, 101U})
            co_await lifecycle::append_one<Clock>(
              *engine->append(),
              target,
              logical,
              1,
              budgets.appends,
              work,
              drive,
              timer);
        const auto before = checkpoint.end();
        const auto held = co_await listed_names(files, bundles, drive);
        take(engine->append()->device_latch_of(spec.owner.device()))
          ->observe(
            runtime::make_file_error(
              errc::io_failure, runtime::file_failure_detail::device_io));
        checkpoint.release_marks();
        const auto run = co_await drive.lifecycle(checkpoint.request());
        const auto after = co_await listed_names(files, bundles, drive);
        require(
          !run
            && runtime::file_detail(run.error())
                 == runtime::file_failure_detail::device_io
            && checkpoint.end() == before && after == held,
          "a checkpoint on a device whose latch holds a failure published "
          "a bundle or moved the head");
    } catch (...) {
        failed.observe(std::current_exception());
    }
    // The WAL's close on the device reports the failure kept there.
    static_cast<void>(co_await drive.lifecycle(engine->stop()));
    take(failed.outcome());
}

// A sync of the checkpoint bundles' directory that fails for the device is kept
// in its latch: the next run publishes nothing, and a request placed in the WAL
// after it gets no receipt.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer,
  typename Found>
seastar::future<> checkpoint_failure_latches_device(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  const engine_budgets& budgets,
  Driver drive,
  Timer& timer,
  Found found) {
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    co_await installation_contract::bootstrap(
      files, owner, spec, budgets.metadata, work, drive);
    const std::array devices{spec};
    auto engine = made_engine<Clock>(
      files, owner, devices, spec, budgets, wal_placed());
    lifecycle::told heard;
    runtime::first_failure failed;
    bool failing = false;
    try {
        const auto began = co_await drive.lifecycle(engine.start(
          timer, timer.deadlines(), {}, {heard.sink(), {}, {}}, 0));
        take(began.failure.outcome());
        shared_out<Clock>(*engine);
        auto& checkpoint = *engine->checkpoint();
        const auto target = take(
          co_await drive.lifecycle(
            engine->table()->create(lifecycle::creation(spec, 1), work)));
        co_await lifecycle::append_one<Clock>(
          *engine->append(),
          target,
          100,
          1,
          budgets.appends,
          work,
          drive,
          timer);
        failing = found(checkpoint_bundles(spec));
        const auto before = checkpoint.end();
        checkpoint.release_marks();
        const auto run = co_await drive.lifecycle(checkpoint.request());
        if (!failing) {
            take(run);
            co_await lifecycle::append_one<Clock>(
              *engine->append(),
              target,
              101,
              1,
              budgets.appends,
              work,
              drive,
              timer);
        } else {
            require(
              !run
                && runtime::file_detail(run.error())
                     == runtime::file_failure_detail::device_io
                && checkpoint.end() == before,
              "a checkpoint after one whose bundle's sync failed for its "
              "device was published");
            const auto later = co_await appends::settle(
              engine->append()->append(
                target,
                co_await appends::request(
                  appends::child_wire(101, 1), budgets.appends, work),
                work),
              drive);
            const auto& why = later.failure.error();
            require(
              later.status != local_append_status::durable && !later.receipt
                && why
                && runtime::file_detail(*why)
                     == runtime::file_failure_detail::device_io,
              "a request placed in the WAL after a checkpoint failed for its "
              "device got a receipt there");
        }
    } catch (...) {
        failed.observe(std::current_exception());
    }
    const auto stopped = co_await drive.lifecycle(engine->stop());
    if (!failing) failed.observe(stopped);
    take(failed.outcome());
}

// A checkpoint run whose control record update fails for its device once the
// record may have changed fences the head: the checkpoint owner ends, and
// tells the engine once, as a failure of the control record, which names no
// segment and no device and carries the device's error; the engine keeps it.
// `found` is told the shard's directory, whose next sync is the record's,
// before the run.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer,
  typename Found>
seastar::future<> checkpoint_control_failure_told(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  const engine_budgets& budgets,
  Driver drive,
  Timer& timer,
  Found found) {
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    co_await installation_contract::bootstrap(
      files, owner, spec, budgets.metadata, work, drive);
    const std::array devices{spec};
    auto engine = made_engine<Clock>(
      files, owner, devices, spec, budgets, wal_placed());
    lifecycle::told heard;
    failures_heard failures;
    runtime::first_failure failed;
    bool failing = false;
    try {
        const auto began = co_await drive.lifecycle(engine.start(
          timer,
          timer.deadlines(),
          {},
          {heard.sink(), failures.sink(), {}},
          0));
        take(began.failure.outcome());
        shared_out<Clock>(*engine);
        auto& checkpoint = *engine->checkpoint();
        const auto target = take(
          co_await drive.lifecycle(
            engine->table()->create(lifecycle::creation(spec, 1), work)));
        const auto append = [&](std::uint64_t logical) {
            return lifecycle::append_one<Clock>(
              *engine->append(),
              target,
              logical,
              1,
              budgets.appends,
              work,
              drive,
              timer);
        };
        // A first run makes the bundles' directory, so that the next sync of
        // the shard's directory is the record's.
        co_await append(100);
        checkpoint.release_marks();
        take(co_await drive.lifecycle(checkpoint.request()));
        co_await append(101);
        failing = found(
          recovery_contract::parent_of(
            take(take(local_paths::make(spec.root)).control(0))));
        checkpoint.release_marks();
        const auto run = co_await drive.lifecycle(checkpoint.request());
        if (!failing) {
            take(run);
            require(
              failures.reports.empty(), "a checkpoint run that held told one");
        } else {
            const auto told = std::ranges::find_if(
              failures.reports, [](const local_storage_failure& failure) {
                  return failure.path == local_storage_path::control;
              });
            require(
              !run && failures.count(local_storage_path::control) == 1
                && !told->segment && !told->device
                && appends::told_detail(*told)
                     == runtime::file_failure_detail::device_io,
              "a checkpoint whose control record update failed for its "
              "device was not told once as the control record's failure, "
              "with the device's error");
            require(
              engine->failure().failed(),
              "the engine did not keep its checkpoint's end");
        }
    } catch (...) {
        failed.observe(std::current_exception());
    }
    const auto stopped = co_await drive.lifecycle(engine->stop());
    if (!failing) failed.observe(stopped);
    take(failed.outcome());
}

// What fails a sealed segment's removal in live_seal_withheld_on_data_device:
// the rename of its directory, or the sync of the shard's directory as the
// spare directory its data file is kept in is made there.
enum class removal_failure : std::uint8_t { rename, spare_directory };

// A removal step failing on a data device is told to no one, but the device's
// latch keeps it: the next seal there fails with the device's cause, and the
// engine goes on, since the device holds no control record.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer,
  typename Found>
seastar::future<> live_seal_withheld_on_data_device(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  const local_device_spec& data,
  const engine_budgets& budgets,
  Driver drive,
  Timer& timer,
  Found found,
  removal_failure which) {
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    const std::array devices{spec, data};
    {
        auto initialized = co_await drive.lifecycle(initialize_local_stores(
          files,
          owner,
          devices,
          {local_store_intent::create_or_resume},
          budgets.metadata,
          store_contract::limits(),
          work,
          storage::testing::local_walks_here{}));
        take(initialized.failure.outcome());
    }
    lifecycle::told heard;
    failures_heard failures;
    auto engine = made_engine<Clock>(
      files, owner, devices, spec, budgets, wal_placed());
    const auto c = appends::context(1);
    const auto a = appends::context(2);
    runtime::first_failure failed;
    bool failing = false;
    try {
        const auto began = co_await drive.lifecycle(engine.start(
          timer,
          timer.deadlines(),
          {},
          {heard.sink(), failures.sink(), {}},
          0));
        take(began.failure.outcome());
        const auto pools = uniform_shares(
          *engine->placement(), byte_count{1_GiB});
        engine->placement()->sampled(pools, Clock::now());
        auto& table = *engine->table();
        const auto removed = take(
          co_await drive.lifecycle(
            table.create(lifecycle::creation(data, 1), work)));
        co_await lifecycle::append_one<Clock>(
          *engine->append(),
          removed,
          100,
          1,
          budgets.appends,
          work,
          drive,
          timer);
        const auto first = co_await drive.lifecycle(table.seal(c));
        take(first.failure.outcome());
        const auto kept = table.expectation(c);
        require(
          first.extent && kept,
          "a sealed segment does not say what it was published as");
        take(co_await drive.lifecycle(table.close_segment(c)));
        const auto target = take(
          co_await drive.lifecycle(
            table.create(lifecycle::creation(data, 2), work)));
        co_await lifecycle::append_one<Clock>(
          *engine->append(),
          target,
          100,
          2,
          budgets.appends,
          work,
          drive,
          timer);
        const auto paths = take(local_paths::make(data.root));
        failing = found(take(paths.segment(0, {c.segment(), c.generation()})));
        const auto gone = co_await drive.lifecycle(
          table.remove({c, *first.extent}, &*kept));
        if (!failing) {
            take(gone.failure.outcome());
            take((co_await drive.lifecycle(table.seal(a))).failure.outcome());
        } else {
            const auto& refused = gone.failure.error();
            require(
              (which == removal_failure::rename
                 ? refused
                     && runtime::file_detail(*refused)
                          == runtime::file_failure_detail::device_io
                 : !gone.gone)
                && table.life(a) == segment_life::writable
                && failures.count(local_storage_path::segment) == 0,
              "a removal whose step failed for its device was gone, or not "
              "owed, or failed the segment beside it");
            const auto sealed = co_await drive.lifecycle(table.seal(a));
            const auto& why = sealed.failure.error();
            require(
              why
                && runtime::file_detail(*why)
                     == runtime::file_failure_detail::device_io
                && !sealed.extent && table.life(a) == segment_life::failed,
              "a seal on a data device whose latch holds a failure gave a "
              "sealed outcome");
            require(
              failures.count(local_storage_path::segment) == 1
                && failures.reports.back().segment == a
                && failures.reports.back().device == data.owner.device()
                && !engine->failure().failed()
                && engine->placement()->state(data.owner.device(), Clock::now())
                     == device_state::failed,
              "a withheld seal on a data device was not told with its "
              "device, the device was not set aside, or the engine failed");
            const auto decided = co_await drive.lifecycle(
              table.seal_failed(a, runtime::file_position{}, 1));
            require(
              !table.failed_boundary(a) && !decided.decided && !decided.sealed
                && decided.failure.failed(),
              "a withheld seal's segment on a data device was decided while "
              "the shard ran");
            auto& checkpoint = *engine->checkpoint();
            checkpoint.release_marks();
            static_cast<void>(
              take(co_await drive.lifecycle(checkpoint.request())));
            require(
              checkpoint.pins().names(a),
              "a checkpoint let go of a segment whose seal was withheld");
        }
    } catch (...) {
        failed.observe(std::current_exception());
    }
    auto stopped = co_await drive.lifecycle(engine->stop());
    if (!failing) failed.observe(std::move(stopped));
    take(failed.outcome());
}

// What one shard's devices sink heard, reserved so that nothing in it throws.
struct devices_heard final {
    devices_heard() { reports.reserve(32); }
    [[nodiscard]] device_sink sink() {
        return [this](const device_report& report) noexcept {
            if (reports.size() != reports.capacity()) reports.push_back(report);
        };
    }
    [[nodiscard]] bool heard(
      device_store_id device, device_state state, bool cleared) const noexcept {
        return std::ranges::any_of(reports, [&](const device_report& report) {
            return report.device == device && report.state == state
                   && report.cleared == cleared;
        });
    }
    std::vector<device_report> reports;
};

// A data device another shard set aside (device_failed), on a ready shard:
// the latch of the device this shard writes on keeps the failure, so a later
// seal there gives no proof; its writable segment fails; the device table
// holds it failed with its cause, so choose() never answers it; and nothing
// reaches the failures sink. Every data device's latch, made with the table,
// keeps it, whether or not the shard writes there. Refused before the shard is
// ready, for the control device and for a failure that fails no device. The
// devices sink hears each device set aside with its cause, and a full and a low
// device raised and cleared, and never a stall.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer>
seastar::future<> device_failed_from_another_shard(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  const local_device_spec& data,
  const local_device_spec& spare,
  const engine_budgets& budgets,
  Driver drive,
  Timer& timer) {
    using engine_type = local_engine<Backend, Owner, Clock>;
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    const std::array devices{spec, data, spare};
    {
        auto initialized = co_await drive.lifecycle(initialize_local_stores(
          files,
          owner,
          devices,
          {local_store_intent::create_or_resume},
          budgets.metadata,
          store_contract::limits(),
          work,
          storage::testing::local_walks_here{}));
        take(initialized.failure.outcome());
    }
    lifecycle::told heard;
    failures_heard failures;
    devices_heard told;
    auto engine = made_engine<Clock>(
      files, owner, devices, spec, budgets, wal_placed());
    const auto why = device_failure_error(device_failure::io_error);
    const auto c = appends::context(1);
    runtime::first_failure failed;
    try {
        require(
          !engine->device_failed(data.owner.device(), why)
            && engine->device_failed(data.owner.device(), why).error().code()
                 == errc::closed,
          "a shard not started took a device another shard failed");
        typename engine_type::sinks sinks{heard.sink(), failures.sink(), {}};
        sinks.devices = told.sink();
        const auto began = co_await drive.lifecycle(
          engine.start(timer, timer.deadlines(), {}, std::move(sinks), 0));
        take(began.failure.outcome());
        auto& placement = *engine->placement();
        // Each device may be a pool of its own: every pool is sampled.
        const auto pools = uniform_shares(placement, byte_count{1_GiB});
        const auto empty = uniform_shares(placement, byte_count{});
        placement.sampled(pools, Clock::now());
        // Full and low, raised and cleared, are told.
        placement.failed(
          spare.owner.device(),
          runtime::make_file_error(
            errc::resource_exhausted, runtime::file_failure_detail::no_space));
        placement.await_shares();
        placement.sampled(pools, Clock::now());
        placement.sampled(empty, Clock::now());
        placement.sampled(pools, Clock::now());
        require(
          told.heard(spare.owner.device(), device_state::full, false)
            && told.heard(spare.owner.device(), device_state::full, true)
            && told.heard(data.owner.device(), device_state::low, false)
            && told.heard(data.owner.device(), device_state::low, true),
          "the devices sink did not hear full and low raised and cleared");
        // A stall is the stall judge's, not the sink's.
        placement.aged(data.owner.device(), 3'600'000'000'000ULL);
        placement.aged(data.owner.device(), 0);
        require(
          std::ranges::none_of(
            told.reports,
            [](const device_report& report) {
                return report.state == device_state::stalled;
            }),
          "the devices sink heard a stall");
        auto& table = *engine->table();
        const auto target = take(
          co_await drive.lifecycle(
            table.create(lifecycle::creation(data, 1), work)));
        co_await lifecycle::append_one<Clock>(
          *engine->append(),
          target,
          100,
          1,
          budgets.appends,
          work,
          drive,
          timer);
        require(
          engine->device_failed(spec.owner.device(), why).error().code()
              == errc::invalid_argument
            && engine
                   ->device_failed(
                     data.owner.device(),
                     runtime::make_file_error(
                       errc::resource_exhausted,
                       runtime::file_failure_detail::no_space))
                   .error()
                   .code()
                 == errc::invalid_argument,
          "device_failed took the control device or a failure that fails no "
          "device");
        const auto foreign = engine->device_failed(
          id<device_store_id>(0x77), why);
        require(
          !foreign && foreign.error().code() == errc::wrong_context,
          "device_failed answered for a device that is not the store's");
        // device_failed allocates nothing: with every allocation failing, an
        // allocation in it would end the process, since it is noexcept.
#ifdef SEASTAR_ENABLE_ALLOC_FAILURE_INJECTION
        seastar::memory::local_failure_injector().fail_after(0);
#endif
        const auto on_data = engine->device_failed(data.owner.device(), why);
        const auto on_spare = engine->device_failed(spare.owner.device(), why);
#ifdef SEASTAR_ENABLE_ALLOC_FAILURE_INJECTION
        seastar::memory::local_failure_injector().cancel();
#endif
        take(on_data);
        take(on_spare);
        // The table makes every data device's latch, so each holds it.
        for (const auto* failed_device : {&data, &spare}) {
            const auto latch = engine->append()->held_device_latch(
              failed_device->owner.device());
            require(
              latch && latch->failure() && *latch->failure() == why,
              "a device another shard failed was not kept in this shard's "
              "latch for it");
        }
        require(
          table.life(c) == segment_life::failed
            && placement.cause(data.owner.device()) == device_failure::io_error
            && placement.cause(spare.owner.device()) == device_failure::io_error
            && placement.state(data.owner.device(), Clock::now())
                 == device_state::failed
            && failures.reports.empty() && !engine->failure().failed(),
          "a device another shard failed did not fail its writable segment and "
          "its table entry here, or was told back through the failures sink");
        require(
          told.heard(data.owner.device(), device_state::failed, false)
            && told.heard(spare.owner.device(), device_state::failed, false)
            && std::ranges::all_of(
              told.reports,
              [&](const device_report& report) {
                  return report.state != device_state::failed
                         || report.cause == device_failure::io_error;
              }),
          "the devices sink did not hear each device set aside with its cause");
        const auto sealed = co_await drive.lifecycle(table.seal(c));
        require(
          !sealed.extent && sealed.failure.failed(),
          "a seal on a device another shard failed gave a sealed outcome");
        const auto chosen = placement.choose(byte_count{1}, Clock::now());
        require(
          !placement.choose(byte_count{1}, Clock::now(), data.owner.device())
            && (!chosen
                || (*chosen != data.owner.device()
                    && *chosen != spare.owner.device())),
          "the device table chose a device another shard failed");
    } catch (...) {
        failed.observe(std::current_exception());
    }
    failed.observe(co_await drive.lifecycle(engine->stop()));
    take(failed.outcome());
}

// A data device another shard set aside `steps` steps into this one's stop,
// whose own barrier there still ends well, as where the failure was told once
// and to the other shard. A request placed in its segment alone that had no
// answer yet is not answered durable. Told as the stop begins, its checkpoint
// does not pass a request the WAL alone holds, so a start finds it though the
// device kept none of it. Returns whether the stop was still running when it
// was told.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer,
  typename Step>
seastar::future<bool> device_failed_while_stopping(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  const local_device_spec& data,
  const engine_budgets& budgets,
  Driver drive,
  Timer& timer,
  std::uint32_t steps,
  Step step) {
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort},
      second{codec::limits::defaults(), abort};
    const std::array devices{spec, data};
    {
        auto initialized = co_await drive.lifecycle(initialize_local_stores(
          files,
          owner,
          devices,
          {local_store_intent::create_or_resume},
          budgets.metadata,
          store_contract::limits(),
          work,
          storage::testing::local_walks_here{}));
        take(initialized.failure.outcome());
    }
    auto config = configuration();
    config.append.segment_placement_bytes = appends::middle_placement;
    config.append.held_run_bytes = byte_count{128_KiB};
    const auto a = appends::context(1);
    const auto why = device_failure_error(device_failure::io_error);
    std::uint64_t begin = 0;
    bool running = false;
    const auto life = [&](
                        std::span<const recovery_catalog_entry> catalog,
                        auto body) -> seastar::future<> {
        lifecycle::told heard;
        auto engine = made_engine<Clock>(
          files, owner, devices, spec, budgets, config);
        runtime::first_failure failed;
        try {
            const auto began = co_await drive.lifecycle(engine.start(
              timer, timer.deadlines(), catalog, {heard.sink(), {}, {}}, 0));
            take(began.failure.outcome());
            co_await body(*engine, began);
        } catch (...) {
            failed.observe(std::current_exception());
        }
        failed.observe(co_await drive.lifecycle(engine->stop()));
        take(failed.outcome());
    };
    co_await life({}, [&](auto& engine, const auto&) -> seastar::future<> {
        shared_out<Clock>(engine);
        const auto target = take(
          co_await drive.lifecycle(
            engine.table()->create(lifecycle::creation(data, 1), work)));
        auto& append = *engine.append();
        const auto held = appends::durable(
          co_await appends::settle(
            append.append(
              target,
              co_await appends::request(
                appends::child_wire(100, 1), budgets.appends, work),
              work),
            drive));
        begin = held.block.records.bytes().begin().value();
        auto placed = append.append(
          target,
          co_await appends::request(
            appends::valued_wire(101, appends::large_value, 1),
            budgets.appends,
            second,
            appends::large_width),
          second);
        co_await appends::require_accepted(placed, drive);
        auto stopping = engine.stop();
        for (std::uint32_t i = 0; i != steps && co_await step(stopping); ++i) {
        }
        // What was decided by now has been answered.
        co_await drive.lifecycle(seastar::make_ready_future<>());
        running = !stopping.available();
        const bool answered = placed.result.available();
        const auto taken = engine.device_failed(data.owner.device(), why);
        const auto outcome = co_await drive.lifecycle(std::move(placed.result));
        const auto stopped = co_await drive.lifecycle(std::move(stopping));
        require(
          held.placement == local_append_placement::wal
            && (answered || outcome.status != local_append_status::durable),
          "a request whose device failed while its shard stopped was answered "
          "durable");
        // Refused only once nothing is left that writes there.
        require(
          taken || (answered && taken.error().code() == errc::closed),
          "a stopping shard that still drained did not take a device another "
          "shard failed");
        take(stopped);
    });
    if (steps != 0) co_return running;
    // The device kept nothing of what was written there but the header.
    const auto path = appends::segment_path(data, 1);
    auto stored = co_await store_contract::read_all_bytes(files, path, drive);
    require(begin != 0 && begin < stored.size(), "nothing was written there");
    std::fill(
      stored.begin() + static_cast<std::ptrdiff_t>(begin), stored.end(), '\0');
    co_await store_contract::write_bytes(files, path, stored, drive);
    auto entry = listed(1);
    const std::array catalog{entry};
    co_await life(
      catalog, [&](auto& engine, const auto& began) -> seastar::future<> {
          // One that found a request gone stops, with no table.
          const auto* table = engine.table();
          const auto boundary = table ? table->recovered_boundary(a)
                                      : std::nullopt;
          require(
            began.recovered == 1 && boundary
              && boundary->logical_end.value() == 101,
            "a stop's checkpoint passed a request only the WAL held");
          co_return;
      });
    co_return running;
}

// A write on a data device refused with a device failure fails both segments
// there and sets the device aside; the engine goes on, since the device holds
// no control record.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer,
  typename Found>
seastar::future<> data_device_failure_sets_aside(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  const local_device_spec& data,
  const engine_budgets& budgets,
  Driver drive,
  Timer& timer,
  Found found,
  runtime::file_failure_detail detail) {
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    const std::array devices{spec, data};
    {
        auto initialized = co_await drive.lifecycle(initialize_local_stores(
          files,
          owner,
          devices,
          {local_store_intent::create_or_resume},
          budgets.metadata,
          store_contract::limits(),
          work,
          storage::testing::local_walks_here{}));
        take(initialized.failure.outcome());
    }
    lifecycle::told heard;
    failures_heard failures;
    auto engine = made_engine<Clock>(
      files, owner, devices, spec, budgets, configuration());
    const auto a = appends::context(1);
    const auto b = appends::context(2);
    runtime::first_failure failed;
    bool armed = false;
    try {
        const auto began = co_await drive.lifecycle(engine.start(
          timer,
          timer.deadlines(),
          {},
          {heard.sink(), failures.sink(), {}},
          0));
        take(began.failure.outcome());
        shared_out<Clock>(*engine);
        auto& table = *engine->table();
        const auto on_a = take(
          co_await drive.lifecycle(
            table.create(lifecycle::creation(data, 1), work)));
        const auto on_b = take(
          co_await drive.lifecycle(
            table.create(lifecycle::creation(data, 2), work)));
        co_await lifecycle::append_one<Clock>(
          *engine->append(), on_a, 100, 1, budgets.appends, work, drive, timer);
        co_await lifecycle::append_one<Clock>(
          *engine->append(), on_b, 100, 2, budgets.appends, work, drive, timer);
        const auto paths = take(local_paths::make(data.root));
        armed = found(take(paths.segment_file(
          0, {a.segment(), a.generation()}, local_segment_file::data)));
        const auto next =
          [&](
            local_append_target target,
            std::uint32_t generation) -> seastar::future<local_append_outcome> {
            auto stages = engine->append()->append(
              target,
              co_await appends::request(
                appends::child_wire(101, generation), budgets.appends, work),
              work);
            static_cast<void>(
              co_await drive.lifecycle(std::move(stages.accepted)));
            co_return co_await drive.lifecycle(std::move(stages.result));
        };
        const auto first = co_await next(on_a, 1);
        if (armed) {
            const auto device = data.owner.device();
            const auto told = std::ranges::find_if(
              failures.reports, [](const local_storage_failure& failure) {
                  return failure.path == local_storage_path::segment;
              });
            require(
              first.status != local_append_status::durable
                && failures.count(local_storage_path::segment) == 1
                && told != failures.reports.end() && told->segment == a
                && told->device == device && told->failure.error()
                && runtime::file_detail(*told->failure.error()) == detail,
              "a segment whose write its device refused was acknowledged, "
              "or not told once with its device");
            require(
              engine->placement()->state(device, Clock::now())
                  == device_state::failed
                && engine->placement()->cause(device) != device_failure::none
                && !engine->failure().failed(),
              "a device whose segment's write it refused was not set aside, "
              "or the engine failed");
            const auto second = co_await next(on_b, 2);
            require(
              table.life(b) == segment_life::failed
                && second.status != local_append_status::durable,
              "a segment beside one whose device failed was trusted for a "
              "later request");
        } else {
            require(
              first.status == local_append_status::durable,
              "a request with nothing failing was not acknowledged");
        }
    } catch (...) {
        failed.observe(std::current_exception());
    }
    auto stopped = co_await drive.lifecycle(engine->stop());
    if (!armed) failed.observe(std::move(stopped));
    take(failed.outcome());
}

// A removal on a device whose latch holds another owner's failure gives no
// proof from the device: it is refused, its directory left under its own name
// for the next start.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer>
seastar::future<> removal_withheld_on_latched_device(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  const engine_budgets& budgets,
  Driver drive,
  Timer& timer) {
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    co_await installation_contract::bootstrap(
      files, owner, spec, budgets.metadata, work, drive);
    const std::array devices{spec};
    lifecycle::told heard;
    auto engine = made_engine<Clock>(
      files, owner, devices, spec, budgets, configuration());
    const auto c = appends::context(1);
    runtime::first_failure failed;
    try {
        const auto began = co_await drive.lifecycle(engine.start(
          timer, timer.deadlines(), {}, {heard.sink(), {}, {}}, 0));
        take(began.failure.outcome());
        shared_out<Clock>(*engine);
        auto& table = *engine->table();
        const auto target = take(
          co_await drive.lifecycle(
            table.create(lifecycle::creation(spec, 1), work)));
        co_await lifecycle::append_one<Clock>(
          *engine->append(),
          target,
          100,
          1,
          budgets.appends,
          work,
          drive,
          timer);
        const auto sealed = co_await drive.lifecycle(table.seal(c));
        take(sealed.failure.outcome());
        const auto kept = table.expectation(c);
        require(
          sealed.extent && kept,
          "a sealed segment does not say what it was published as");
        take(co_await drive.lifecycle(table.close_segment(c)));
        take(engine->append()->device_latch_of(spec.owner.device()))
          ->observe(
            runtime::make_file_error(
              errc::io_failure, runtime::file_failure_detail::device_io));
        const auto directory = take(
          take(local_paths::make(spec.root))
            .segment(0, {c.segment(), c.generation()}));
        for (int attempt = 0; attempt != 2; ++attempt) {
            const auto removed = co_await drive.lifecycle(
              table.remove({c, *sealed.extent}, &*kept));
            const auto& why = removed.failure.error();
            require(
              !removed.gone && why
                && runtime::file_detail(*why)
                     == runtime::file_failure_detail::device_io
                && take(co_await drive.lifecycle(files.exists(directory))),
              "a removal on a device whose latch holds a failure answered "
              "gone, or moved the segment's directory");
        }
    } catch (...) {
        failed.observe(std::current_exception());
    }
    static_cast<void>(co_await drive.lifecycle(engine->stop()));
    take(failed.outcome());
}

// A retirement whose unlink throws an exception of no expected family is kept,
// told once and answered at the log's close as an internal failure; retirements
// go on. `files` throws what `throwing` was last given.
template<typename Backend, typename Owner, typename Driver, typename Throwing>
seastar::future<> retired_defect_kept(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  workload_budget& budget,
  Driver drive,
  Throwing throwing) {
    using control_type = local_control_owner<Backend, Owner>;
    using allocator_type = local_id_allocator<Backend, Owner>;
    using log_type = recovery_decision_log<Backend, Owner>;
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    co_await installation_contract::bootstrap(
      files, owner, spec, budget, work, drive);
    const auto paths = take(local_paths::make(spec.root));
    const auto sequence = take(local_decision_sequence::make(5));
    const auto record = take(
      paths.sequence_file(0, local_sequence_file::decision, sequence.value()));
    co_await store_contract::write_bytes(
      files, record, std::string(4096, 'd'), drive);
    auto control = take(
      co_await drive.lifecycle(
        control_type::open(
          files,
          owner,
          spec,
          0,
          false,
          budget,
          store_contract::limits(),
          work)));
    std::unique_ptr<allocator_type> ids;
    std::unique_ptr<log_type> log;
    std::vector<runtime::first_failure> heard;
    heard.reserve(4);
    runtime::first_failure failed;
    std::optional<runtime::result<void>> closed;
    try {
        ids = take(allocator_type::make(*control, budget, 4));
        log = take(
          log_type::make(
            files,
            owner,
            spec,
            0,
            *ids,
            budget,
            {store_contract::limits(), 16}));
        log->report_failures(
          [&heard](const runtime::first_failure& why) noexcept {
              if (heard.size() != heard.capacity()) heard.push_back(why);
          });
        throwing(
          std::make_exception_ptr(
            std::logic_error{"a removal broke its own invariant"}));
        require(
          !co_await drive.lifecycle(log->retire(sequence)),
          "a retirement whose unlink threw answered that the file is gone");
        require(
          heard.size() == 1 && heard[0].exception() && !heard[0].error(),
          "a defect under a retirement was not told once, as itself");
        const auto refused = co_await drive.lifecycle(log->adopt(
          recovery_decision_pin{
            sequence,
            codec::immutable_object_digest{codec::content_digest{}},
            byte_count{4096}},
          segments::descriptor(),
          work));
        require(
          log->fenced() && !refused && refused.error().code() == errc::closed,
          "a decision log that kept a defect took another decision");
        require(
          !co_await drive.lifecycle(log->retire(sequence)) && heard.size() == 1,
          "a second defect under a retirement was told again");
        throwing(nullptr);
        require(
          co_await drive.lifecycle(log->retire(sequence))
            && !take(co_await drive.lifecycle(files.exists(record))),
          "a decision log that kept a defect did not retire a file it could "
          "unlink");
        closed.emplace(co_await drive.lifecycle(log->close()));
    } catch (...) {
        failed.observe(std::current_exception());
    }
    if (log && !closed) {
        try {
            static_cast<void>(co_await drive.lifecycle(log->close()));
        } catch (...) {
            failed.observe(std::current_exception());
        }
    }
    log.reset();
    if (ids) failed.observe(co_await drive.lifecycle(ids->close()));
    ids.reset();
    failed.observe(co_await drive.lifecycle(control->close()));
    take(failed.outcome());
    require(
      closed && !*closed && closed->error().code() == errc::invariant_violation,
      "a decision log's close did not answer the defect it kept");
}

// A failure seal that places what only the WAL holds holds the cutoff from
// before its proving pass until its publication, so a checkpoint asked
// meanwhile leaves the cutoff where it was.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer>
seastar::future<> failure_seal_holds_cutoff(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  const engine_budgets& budgets,
  Driver drive,
  Timer& timer) {
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    co_await installation_contract::bootstrap(
      files, owner, spec, budgets.metadata, work, drive);
    const std::array devices{spec};
    lifecycle::told heard;
    auto engine = made_engine<Clock>(
      files, owner, devices, spec, budgets, wal_placed());
    const auto a = appends::context(1);
    std::optional<local_wal_cursor> before;
    bool moved = false;
    runtime::first_failure failed;
    try {
        const auto began = co_await drive.lifecycle(engine.start(
          timer,
          timer.deadlines(),
          {},
          {heard.sink(),
           {},
           {},
           [&](const checkpoint_mark& mark) noexcept {
               auto* held = engine->table();
               if (!before || !held || held->life(a) == segment_life::sealed)
                   return;
               if (mark.cutoff != *before) moved = true;
           }},
          0));
        take(began.failure.outcome());
        shared_out<Clock>(*engine);
        auto& table = *engine->table();
        auto& checkpoint = *engine->checkpoint();
        // A first checkpoint, below every PREPARE the segment will have.
        checkpoint.release_marks();
        static_cast<void>(take(co_await drive.lifecycle(checkpoint.request())));
        const auto target = take(
          co_await drive.lifecycle(
            table.create(lifecycle::creation(spec, 1), work)));
        for (std::uint64_t logical = 100; logical != 102; ++logical)
            co_await lifecycle::append_one<Clock>(
              *engine->append(),
              target,
              logical,
              1,
              budgets.appends,
              work,
              drive,
              timer);
        require(
          table.fail(a, lifecycle::failure_of(errc::resource_exhausted))
            .has_value(),
          "a segment did not fail");
        co_await lifecycle::left_append_owner<Clock>(table, a, drive, timer);
        const auto end = *table.failed_boundary(a)->sealable;
        require(
          co_await lifecycle::eventually<Clock>(
            drive, timer, [&] { return !checkpoint.running(); }),
          "a checkpoint run did not end");
        // The checkpoint is asked for only once the hold is seen, so its cut is
        // taken under it whatever order the tasks run in.
        before = checkpoint.end();
        auto sealing = table.seal_failed(a, end, 1);
        for (unsigned spins = 0;
             spins != 10'000 && checkpoint.holds() == 0 && !sealing.available();
             ++spins)
            co_await seastar::yield();
        require(
          checkpoint.holds() == 1,
          "a failure seal that reads the WAL took no hold before its proving "
          "pass");
        checkpoint.release_marks();
        static_cast<void>(take(co_await drive.lifecycle(checkpoint.request())));
        auto sealed = co_await drive.lifecycle(std::move(sealing));
        lifecycle::succeeded("a failure seal", sealed.failure.outcome());
        require(
          before && !moved,
          "a checkpoint asked while a failure seal ran moved the cutoff");
        require(
          sealed.decided && sealed.sealed && sealed.sealed->seal.extent
            && sealed.expected && table.life(a) == segment_life::sealed
            && checkpoint.holds() == 0 && !checkpoint.kept(),
          "a failure seal did not complete, or kept its hold after its "
          "publication");
    } catch (...) {
        failed.observe(std::current_exception());
    }
    failed.observe(co_await drive.lifecycle(engine->stop()));
    take(failed.outcome());
}

// A device-failure seal decision that reads the WAL keeps the cutoff for the
// rest of its process; after a crash the next start carries it out before its
// merge.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer>
seastar::future<> pending_decision_executed_at_start(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  const engine_budgets& budgets,
  Driver drive,
  Timer& timer) {
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    co_await installation_contract::bootstrap(
      files, owner, spec, budgets.metadata, work, drive);
    const std::array devices{spec};
    const auto make = [&] {
        return made_engine<Clock>(
          files, owner, devices, spec, budgets, wal_placed());
    };
    const auto a = appends::context(1);
    std::optional<recovery_decision_record> decision;
    runtime::file_position end;
    {
        lifecycle::told heard;
        auto engine = make();
        runtime::first_failure failed;
        std::uint64_t told = 0;
        try {
            const auto began = co_await drive.lifecycle(engine.start(
              timer,
              timer.deadlines(),
              {},
              {heard.sink(),
               {},
               {},
               [&told](const checkpoint_mark&) noexcept { ++told; }},
              0));
            take(began.failure.outcome());
            shared_out<Clock>(*engine);
            auto& table = *engine->table();
            auto& checkpoint = *engine->checkpoint();
            checkpoint.release_marks();
            static_cast<void>(
              take(co_await drive.lifecycle(checkpoint.request())));
            const auto target = take(
              co_await drive.lifecycle(
                table.create(lifecycle::creation(spec, 1), work)));
            for (std::uint64_t logical = 100; logical != 102; ++logical)
                co_await lifecycle::append_one<Clock>(
                  *engine->append(),
                  target,
                  logical,
                  1,
                  budgets.appends,
                  work,
                  drive,
                  timer);
            require(
              table.fail(
                a,
                lifecycle::file_failure_of(
                  runtime::file_failure_detail::device_io))
                == std::optional{segment_failure_kind::device},
              "a device failure is not of its device");
            co_await lifecycle::left_append_owner<Clock>(
              table, a, drive, timer);
            end = *table.failed_boundary(a)->sealable;
            const auto decided = co_await drive.lifecycle(
              table.seal_failed(a, end, 1));
            const auto before = checkpoint.end();
            lifecycle::succeeded(
              "a device's decision", decided.failure.outcome());
            require(
              decided.decided && !decided.sealed && checkpoint.kept()
                && decided.decided->record.value.prepare_digest
                     != empty_suffix_plan(a, end),
              "a device failure's decision that reads the WAL did not keep "
              "the cutoff");
            decision = decided.decided->record;
            const auto told_before = told;
            for (int run = 0; run != 10; ++run) {
                checkpoint.release_marks();
                static_cast<void>(
                  take(co_await drive.lifecycle(checkpoint.request())));
            }
            require(
              before && checkpoint.end() == before,
              "a checkpoint moved the cutoff a kept decision was classified "
              "from");
            require(
              co_await lifecycle::eventually<Clock>(
                drive, timer, [&] { return told > told_before; }),
              "a checkpoint that moved no cutoff was not published while the "
              "cutoff was kept");
            take(co_await drive.lifecycle(files.crash()));
        } catch (...) {
            failed.observe(std::current_exception());
        }
        static_cast<void>(co_await drive.lifecycle(engine->stop()));
        files.power_on();
        take(failed.outcome());
    }
    lifecycle::told heard;
    auto engine = make();
    runtime::first_failure failed;
    try {
        const std::array catalog{listed(1)};
        const auto began = co_await drive.lifecycle(engine.start(
          timer, timer.deadlines(), catalog, {heard.sink(), {}, {}}, 0));
        take(began.failure.outcome());
        require(
          began.state == engine_state::ready && began.executed == 1
            && began.sealing == 0 && began.recovered == 0
            && began.entries.size() == 1 && began.entries[0].executed
            && began.entries[0].sealed && began.entries[0].covered
            && began.retired >= 1,
          "a start did not carry out the pending decision before its merge");
        require(
          began.found_sealed.size() == 1 && began.found_sealed[0].entry == 0,
          "a segment the start sealed was not reported with what its device "
          "holds");
        const auto found = decode_sealed_expectation(
          began.found_sealed[0].expected.bytes());
        require(
          found && found->extent.file_end.value() > end.value()
            && found->extent.coverage.bytes().end() == end,
          "the segment was not sealed at the decided end");
        const auto paths = take(local_paths::make(spec.root));
        require(
          !take(
            co_await drive.lifecycle(files.exists(take(paths.sequence_file(
              0,
              local_sequence_file::decision,
              decision->pin.sequence.value()))))),
          "a carried-out decision was not retired");
        auto& table = *engine->table();
        auto session = take(
          co_await drive.lifecycle(table.open_session(
            a, lifecycle::sight(200), budgets.readers, work, &*found)));
        const auto whole = co_await lifecycle::read_all(session, 100, drive);
        require(
          lifecycle::begins(whole, {100, 101}),
          "a batch below the decided end did not read back");
    } catch (...) {
        failed.observe(std::current_exception());
    }
    failed.observe(co_await drive.lifecycle(engine->stop()));
    take(failed.outcome());
}

// A pending seal over a block that only the segment held, and that a crash left
// damaged: the start cannot prove the layout below the decided end, leaves the
// segment as it is, and names it and the block.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer>
seastar::future<> unproved_seal_named(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  const engine_budgets& budgets,
  Driver drive,
  Timer& timer) {
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    co_await installation_contract::bootstrap(
      files, owner, spec, budgets.metadata, work, drive);
    const std::array devices{spec};
    auto config = configuration();
    config.append.segment_placement_bytes = appends::middle_placement;
    const auto make = [&] {
        return made_engine<Clock>(files, owner, devices, spec, budgets, config);
    };
    const auto a = appends::context(1);
    std::uint64_t begin = 0;
    {
        lifecycle::told heard;
        auto engine = make();
        runtime::first_failure failed;
        try {
            const auto began = co_await drive.lifecycle(engine.start(
              timer, timer.deadlines(), {}, {heard.sink(), {}, {}}, 0));
            take(began.failure.outcome());
            shared_out<Clock>(*engine);
            auto& table = *engine->table();
            const auto target = take(
              co_await drive.lifecycle(
                table.create(lifecycle::creation(spec, 1), work)));
            co_await lifecycle::append_one<Clock>(
              *engine->append(),
              target,
              100,
              1,
              budgets.appends,
              work,
              drive,
              timer);
            const auto placed = appends::durable(
              co_await appends::settle(
                engine->append()->append(
                  target,
                  co_await appends::request(
                    appends::valued_wire(101, appends::large_value, 1),
                    budgets.appends,
                    work,
                    appends::large_width),
                  work),
                drive));
            begin = placed.block.records.bytes().begin().value();
            require(
              placed.placement == local_append_placement::segment,
              "the second request was not placed in its segment alone");
            co_await appends::covered<Clock>(*engine->append(), drive, timer);
            static_cast<void>(table.fail(
              a,
              lifecycle::file_failure_of(
                runtime::file_failure_detail::device_io)));
            co_await lifecycle::left_append_owner<Clock>(
              table, a, drive, timer);
            const auto decided = co_await drive.lifecycle(
              table.seal_failed(a, *table.failed_boundary(a)->sealable, 1));
            lifecycle::succeeded(
              "a device's decision", decided.failure.outcome());
            require(
              decided.decided && !decided.sealed,
              "a device failure's seal did not stop at its decision");
            take(co_await drive.lifecycle(files.crash()));
        } catch (...) {
            failed.observe(std::current_exception());
        }
        static_cast<void>(co_await drive.lifecycle(engine->stop()));
        files.power_on();
        take(failed.outcome());
    }
    const auto data = appends::segment_path(spec, 1);
    auto stored = co_await store_contract::read_all_bytes(files, data, drive);
    const auto at = begin + codec::envelope_prefix_bytes
                    + segment_block_fixed_bytes.value() + 8;
    require(at < stored.size(), "the damaged block was never written");
    stored[at] = static_cast<char>(stored[at] ^ 1);
    co_await store_contract::write_bytes(files, data, stored, drive);
    lifecycle::told heard;
    auto engine = make();
    runtime::first_failure failed;
    try {
        const std::array catalog{listed(1)};
        const auto began = co_await drive.lifecycle(engine.start(
          timer, timer.deadlines(), catalog, {heard.sink(), {}, {}}, 0));
        take(began.failure.outcome());
        require(
          began.state == engine_state::recovering && began.sealing == 1
            && began.unproved_gap == recovered_seal_gap::unproved
            && began.entries.size() == 1
            && began.entries[0].gap == began.unproved_gap,
          "a pending seal over a damaged block was carried out");
        require(
          began.place
            == engine_place{.segment = a, .at = runtime::file_position{begin}},
          "a pending seal that could not be proved did not name its segment "
          "and "
          "where the proof ended");
    } catch (...) {
        failed.observe(std::current_exception());
    }
    failed.observe(co_await drive.lifecycle(engine->stop()));
    take(failed.outcome());
    require(
      (co_await store_contract::read_all_bytes(files, data, drive)) == stored,
      "a start that could not prove a pending seal changed the segment");
}

// A start that carries out a pending seal of a segment on a data device, from
// what the WAL holds of it, and whose `found(path)` read of the WAL file fails
// for the device: the failure is the WAL's device's, so it fails the start, and
// the segment's device is not set aside for it. Returns whether the start named
// that file, or nothing once no read failed.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer,
  typename Found>
seastar::future<std::optional<bool>> pending_seal_over_unreadable_wal(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  const local_device_spec& data,
  const engine_budgets& budgets,
  Driver drive,
  Timer& timer,
  Found found) {
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    const std::array devices{spec, data};
    {
        auto initialized = co_await drive.lifecycle(initialize_local_stores(
          files,
          owner,
          devices,
          {local_store_intent::create_or_resume},
          budgets.metadata,
          store_contract::limits(),
          work,
          storage::testing::local_walks_here{}));
        take(initialized.failure.outcome());
    }
    const auto make = [&] {
        return made_engine<Clock>(
          files, owner, devices, spec, budgets, wal_placed());
    };
    const auto a = appends::context(1);
    std::optional<model::wal_incarnation_id> head;
    {
        lifecycle::told heard;
        auto engine = make();
        runtime::first_failure failed;
        try {
            const auto began = co_await drive.lifecycle(engine.start(
              timer, timer.deadlines(), {}, {heard.sink(), {}, {}}, 0));
            take(began.failure.outcome());
            shared_out<Clock>(*engine);
            auto& table = *engine->table();
            engine->checkpoint()->keep_cutoff();
            const auto target = take(
              co_await drive.lifecycle(
                table.create(lifecycle::creation(data, 1), work)));
            for (std::uint64_t logical = 100; logical != 102; ++logical)
                co_await lifecycle::append_one<Clock>(
                  *engine->append(),
                  target,
                  logical,
                  1,
                  budgets.appends,
                  work,
                  drive,
                  timer);
            head = take(engine->append()->wal_end()).incarnation();
            static_cast<void>(table.fail(
              a,
              lifecycle::file_failure_of(
                runtime::file_failure_detail::device_io)));
            co_await lifecycle::left_append_owner<Clock>(
              table, a, drive, timer);
            const auto decided = co_await drive.lifecycle(
              table.seal_failed(a, *table.failed_boundary(a)->sealable, 1));
            lifecycle::succeeded(
              "a device's decision", decided.failure.outcome());
            require(
              decided.decided && !decided.sealed,
              "a device failure's seal did not stop at its decision");
            take(co_await drive.lifecycle(files.crash()));
        } catch (...) {
            failed.observe(std::current_exception());
        }
        static_cast<void>(co_await drive.lifecycle(engine->stop()));
        files.power_on();
        take(failed.outcome());
    }
    const bool armed = found(appends::wal_path(spec, *head));
    bool refused = false, named = false;
    lifecycle::told heard;
    auto engine = make();
    runtime::first_failure failed;
    try {
        // Its catalog entry names its device, so the device may be set aside.
        auto entry = listed(1);
        entry.device = data.owner.device();
        const std::array catalog{entry};
        const auto began = co_await drive.lifecycle(engine.start(
          timer, timer.deadlines(), catalog, {heard.sink(), {}, {}}, 0));
        refused = began.state != engine_state::ready;
        if (refused) {
            const auto& error = began.failure.error();
            require(
              armed && error
                && runtime::file_detail(*error)
                     == runtime::file_failure_detail::device_io
                && began.aside_count == 0 && !began.place.segment,
              "a read of the WAL that failed was taken for a segment's, or set "
              "a data device aside");
            named = began.place.wal == head;
        } else {
            take(began.failure.outcome());
            require(
              began.executed == 1 && began.aside_count == 0,
              "a start did not carry out the pending seal");
        }
    } catch (...) {
        failed.observe(std::current_exception());
    }
    auto stopped = co_await drive.lifecycle(engine->stop());
    if (!refused) failed.observe(std::move(stopped));
    take(failed.outcome());
    co_return refused ? std::optional{named} : std::nullopt;
}

// A device that holds the control record is never set aside: a flush failing
// there fails the start, and what the failed flush covered is no part of what a
// later start made durable unless written again.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer,
  typename Found,
  typename Crash = std::nullptr_t>
seastar::future<> control_device_failure_fails_start(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  const engine_budgets& budgets,
  Driver drive,
  Timer& timer,
  bool deciding,
  Found found,
  Crash crash = nullptr) {
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    co_await installation_contract::bootstrap(
      files, owner, spec, budgets.metadata, work, drive);
    const std::array devices{spec};
    const auto make = [&] {
        return made_engine<Clock>(
          files, owner, devices, spec, budgets, wal_placed());
    };
    const auto a = appends::context(1);
    const std::array catalog{listed(1)};
    std::optional<recovery_decision_record> decision;
    std::optional<local_wal_cursor> requested;
    {
        lifecycle::told heard;
        auto engine = make();
        runtime::first_failure failed;
        bool crashed = false;
        try {
            const auto began = co_await drive.lifecycle(engine.start(
              timer, timer.deadlines(), {}, {heard.sink(), {}, {}}, 0));
            take(began.failure.outcome());
            shared_out<Clock>(*engine);
            auto& table = *engine->table();
            auto& checkpoint = *engine->checkpoint();
            checkpoint.release_marks();
            static_cast<void>(
              take(co_await drive.lifecycle(checkpoint.request())));
            requested = checkpoint.end();
            const auto target = take(
              co_await drive.lifecycle(
                table.create(lifecycle::creation(spec, 1), work)));
            for (std::uint64_t logical = 100; logical != 102; ++logical)
                co_await lifecycle::append_one<Clock>(
                  *engine->append(),
                  target,
                  logical,
                  1,
                  budgets.appends,
                  work,
                  drive,
                  timer);
            if (deciding) {
                require(
                  table.fail(
                    a,
                    lifecycle::file_failure_of(
                      runtime::file_failure_detail::device_io))
                    == std::optional{segment_failure_kind::device},
                  "a device failure is not of its device");
                co_await lifecycle::left_append_owner<Clock>(
                  table, a, drive, timer);
                const auto end = *table.failed_boundary(a)->sealable;
                const auto decided = co_await drive.lifecycle(
                  table.seal_failed(a, end, 1));
                lifecycle::succeeded(
                  "a device's decision", decided.failure.outcome());
                require(
                  decided.decided && !decided.sealed,
                  "a device failure's seal did not stop at its decision");
                decision = decided.decided->record;
            }
            if constexpr (!std::is_same_v<Crash, std::nullptr_t>) {
                crashed = true;
                co_await crash(*engine);
            } else {
                take(co_await drive.lifecycle(files.crash()));
            }
        } catch (...) {
            failed.observe(std::current_exception());
        }
        if (!crashed) {
            static_cast<void>(co_await drive.lifecycle(engine->stop()));
            files.power_on();
        }
        take(failed.outcome());
    }
    const auto paths = take(local_paths::make(spec.root));
    const auto data = take(paths.segment_file(
      0, {a.segment(), a.generation()}, local_segment_file::data));
    if (!found(data)) co_return;
    {
        auto control = take(
          co_await drive.lifecycle(
            local_control_owner<Backend, Owner>::open(
              files,
              owner,
              spec,
              0,
              true,
              budgets.metadata,
              store_contract::limits(),
              work)));
        const auto cutoff = control->checkpoint_end();
        take(co_await drive.lifecycle(control->close()));
        require(
          requested && cutoff == requested,
          "the durable cutoff before the start is not where the checkpoint "
          "asked for before the crash left it");
    }
    {
        lifecycle::told heard;
        auto engine = make();
        runtime::first_failure failed;
        try {
            const auto began = co_await drive.lifecycle(engine.start(
              timer, timer.deadlines(), catalog, {heard.sink(), {}, {}}, 0));
            const auto& error = began.failure.error();
            require(
              began.state == engine_state::stopped && error
                && runtime::file_detail(*error)
                     == runtime::file_failure_detail::device_io,
              "a start whose own flush failed on the device that holds the "
              "control record did not fail with that flush's failure");
            if (deciding)
                require(
                  take(
                    co_await drive.lifecycle(
                      files.exists(take(paths.sequence_file(
                        0,
                        local_sequence_file::decision,
                        decision->pin.sequence.value()))))),
                  "a start that could not carry out a decision let it go");
        } catch (...) {
            failed.observe(std::current_exception());
        }
        // What a stop answers after a start that failed is not the start's.
        static_cast<void>(co_await drive.lifecycle(engine->stop()));
        take(failed.outcome());
    }
    {
        lifecycle::told heard;
        auto engine = make();
        runtime::first_failure failed;
        bool crashed = false;
        try {
            const auto began = co_await drive.lifecycle(engine.start(
              timer, timer.deadlines(), catalog, {heard.sink(), {}, {}}, 0));
            take(began.failure.outcome());
            require(
              began.state == engine_state::ready && began.entries.size() == 1
                && (deciding
                      ? began.executed == 1 && began.entries[0].sealed
                      : began.recovered == 1 && began.entries[0].recovered),
              "a start with nothing failing did not carry out the decision, "
              "or take the segment in");
            if constexpr (!std::is_same_v<Crash, std::nullptr_t>) {
                crashed = true;
                co_await crash(*engine);
            }
        } catch (...) {
            failed.observe(std::current_exception());
        }
        if (!crashed) failed.observe(co_await drive.lifecycle(engine->stop()));
        take(failed.outcome());
    }
    if constexpr (!std::is_same_v<Crash, std::nullptr_t>) {
        lifecycle::told heard;
        auto engine = make();
        runtime::first_failure failed;
        try {
            const auto began = co_await drive.lifecycle(engine.start(
              timer, timer.deadlines(), catalog, {heard.sink(), {}, {}}, 0));
            take(began.failure.outcome());
            require(
              began.state == engine_state::ready,
              "a start after the crash was not ready");
            if (deciding) {
                require(
                  began.found_sealed.size() == 1,
                  "a start after the crash did not find the segment sealed");
                const auto found_sealed = decode_sealed_expectation(
                  began.found_sealed[0].expected.bytes());
                require(
                  found_sealed.has_value(),
                  "a sealed segment's expectation did not decode");
                auto session = take(
                  co_await drive.lifecycle(engine->table()->open_session(
                    a,
                    lifecycle::sight(200),
                    budgets.readers,
                    work,
                    &*found_sealed)));
                const auto whole = co_await lifecycle::read_all(
                  session, 100, drive);
                require(
                  lifecycle::begins(whole, {100, 101})
                    && whole.stop == segment_read_stop::end_of_segment,
                  "a batch a start sealed after its earlier flush failed did "
                  "not read back after a crash");
            } else {
                const auto boundary = engine->table()->recovered_boundary(a);
                require(
                  began.recovered == 1 && boundary
                    && boundary->logical_end.value() == 102,
                  "a batch a start took in after its earlier flush failed "
                  "did not survive a crash");
            }
        } catch (...) {
            failed.observe(std::current_exception());
        }
        failed.observe(co_await drive.lifecycle(engine->stop()));
        take(failed.outcome());
    }
}

// A start whose fresh flush of what only the WAL held fails is followed by one
// that writes every batch from the WAL again: what the failed flush covered was
// durable only because it was written again.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer,
  typename Found,
  typename Crash>
seastar::future<> recovered_flush_failed(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  const engine_budgets& budgets,
  Driver drive,
  Timer& timer,
  Found found,
  Crash crash) {
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    co_await installation_contract::bootstrap(
      files, owner, spec, budgets.metadata, work, drive);
    const std::array devices{spec};
    const auto make = [&] {
        return made_engine<Clock>(
          files, owner, devices, spec, budgets, wal_placed());
    };
    const auto a = appends::context(1);
    const std::array catalog{listed(1)};
    std::optional<model::wal_incarnation_id> first_wal;
    {
        lifecycle::told heard;
        auto engine = make();
        runtime::first_failure failed;
        bool crashed = false;
        try {
            const auto began = co_await drive.lifecycle(engine.start(
              timer, timer.deadlines(), {}, {heard.sink(), {}, {}}, 0));
            take(began.failure.outcome());
            shared_out<Clock>(*engine);
            const auto target = take(
              co_await drive.lifecycle(
                engine->table()->create(lifecycle::creation(spec, 1), work)));
            for (std::uint64_t logical = 100; logical != 102; ++logical)
                co_await lifecycle::append_one<Clock>(
                  *engine->append(),
                  target,
                  logical,
                  1,
                  budgets.appends,
                  work,
                  drive,
                  timer);
            // Reported by its WAL barrier, and held unwritten in its run.
            const auto last = co_await appends::settle(
              engine->append()->append(
                target,
                co_await appends::request(
                  appends::child_wire(102, 1), budgets.appends, work),
                work),
              drive);
            const auto& receipt = appends::durable(last);
            require(
              receipt.wal && !receipt.segment,
              "the last batch was not reported by the WAL alone");
            first_wal = take(engine->append()->wal_end()).incarnation();
            crashed = true;
            co_await crash(*engine);
        } catch (...) {
            failed.observe(std::current_exception());
        }
        if (!crashed) failed.observe(co_await drive.lifecycle(engine->stop()));
        take(failed.outcome());
    }
    const auto paths = take(local_paths::make(spec.root));
    const auto data = take(paths.segment_file(
      0, {a.segment(), a.generation()}, local_segment_file::data));
    if (!found(data)) co_return;
    {
        lifecycle::told heard;
        auto engine = make();
        runtime::first_failure failed;
        try {
            const auto began = co_await drive.lifecycle(engine.start(
              timer, timer.deadlines(), catalog, {heard.sink(), {}, {}}, 0));
            const auto& error = began.failure.error();
            require(
              began.state == engine_state::stopped && began.materialized != 0
                && error
                && runtime::file_detail(*error)
                     == runtime::file_failure_detail::device_io,
              "a start whose fresh flush of what it wrote from the WAL failed "
              "did "
              "not fail with that flush's failure");
        } catch (...) {
            failed.observe(std::current_exception());
        }
        static_cast<void>(co_await drive.lifecycle(engine->stop()));
        take(failed.outcome());
    }
    {
        lifecycle::told heard;
        auto engine = make();
        runtime::first_failure failed;
        bool crashed = false;
        try {
            const auto began = co_await drive.lifecycle(engine.start(
              timer, timer.deadlines(), catalog, {heard.sink(), {}, {}}, 0));
            take(began.failure.outcome());
            require(
              began.state == engine_state::ready && began.recovered == 1,
              "a start with nothing failing did not take the segment in");
            require(
              began.materialized + began.rewritten == 3 && began.rewritten >= 2,
              "a start with nothing failing did not write every batch the "
              "WAL held, whether it found it intact or not");
            const auto end = engine->checkpoint()->end();
            require(
              end && first_wal && end->incarnation() != *first_wal,
              "the start's first checkpoint did not pass the batch's "
              "PREPARE");
            crashed = true;
            co_await crash(*engine);
        } catch (...) {
            failed.observe(std::current_exception());
        }
        if (!crashed) failed.observe(co_await drive.lifecycle(engine->stop()));
        take(failed.outcome());
    }
    lifecycle::told heard;
    auto engine = make();
    runtime::first_failure failed;
    try {
        const auto began = co_await drive.lifecycle(engine.start(
          timer, timer.deadlines(), catalog, {heard.sink(), {}, {}}, 0));
        take(began.failure.outcome());
        const auto boundary = engine->table()->recovered_boundary(a);
        require(
          began.recovered == 1 && boundary
            && boundary->logical_end.value() == 103,
          "a batch the WAL alone reported did not survive a crash after a "
          "start whose fresh flush of it had failed");
    } catch (...) {
        failed.observe(std::current_exception());
    }
    failed.observe(co_await drive.lifecycle(engine->stop()));
    take(failed.outcome());
}

// A segment whose own barrier fails gives no later receipt, and a checkpoint
// keeps the reported batch's PREPARE in the WAL; after a crash the start takes
// the segment in with both batches.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer,
  typename Found,
  typename Crash>
seastar::future<> segment_barrier_failed(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  const engine_budgets& budgets,
  Driver drive,
  Timer& timer,
  Found found,
  bool crashes,
  Crash crash) {
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    co_await installation_contract::bootstrap(
      files, owner, spec, budgets.metadata, work, drive);
    const std::array devices{spec};
    const auto make = [&] {
        return made_engine<Clock>(
          files, owner, devices, spec, budgets, wal_placed());
    };
    const auto a = appends::context(1);
    const std::array catalog{listed(1)};
    const auto paths = take(local_paths::make(spec.root));
    const auto data = take(paths.segment_file(
      0, {a.segment(), a.generation()}, local_segment_file::data));
    bool armed = false;
    {
        lifecycle::told heard;
        auto engine = make();
        runtime::first_failure failed;
        bool crashed = false;
        try {
            const auto began = co_await drive.lifecycle(engine.start(
              timer, timer.deadlines(), {}, {heard.sink(), {}, {}}, 0));
            take(began.failure.outcome());
            shared_out<Clock>(*engine);
            auto& table = *engine->table();
            auto& append = *engine->append();
            // Written with ordinary writes, whose barrier is a flush.
            const auto target = take(
              co_await drive.lifecycle(
                table.create(lifecycle::whole_bound_creation(spec, 1), work)));
            co_await lifecycle::append_one<Clock>(
              append, target, 100, 1, budgets.appends, work, drive, timer);
            const auto held = co_await appends::settle(
              append.append(
                target,
                co_await appends::request(
                  appends::child_wire(101, 1), budgets.appends, work),
                work),
              drive);
            const auto& receipt = appends::durable(held);
            require(
              receipt.wal && !receipt.segment,
              "the second batch was not reported by the WAL alone");
            armed = found(data);
            local_append_test_access::sync_all(append);
            if (armed) {
                require(
                  co_await lifecycle::eventually<Clock>(
                    drive,
                    timer,
                    [&] {
                        const auto left = table.failed_boundary(a);
                        return table.life(a) == segment_life::failed && left
                               && left->released;
                    }),
                  "a segment whose barrier failed did not fail and leave "
                  "the append owner");
                static_cast<void>(co_await lifecycle::refused_one(
                  append, target, 102, 1, budgets.appends, work, drive));
                auto& checkpoint = *engine->checkpoint();
                checkpoint.release_marks();
                static_cast<void>(
                  take(co_await drive.lifecycle(checkpoint.request())));
                if (crashes) {
                    crashed = true;
                    co_await crash(*engine);
                }
            } else {
                co_await appends::covered<Clock>(append, drive, timer);
            }
        } catch (...) {
            failed.observe(std::current_exception());
        }
        if (!crashed) {
            auto stopped = co_await drive.lifecycle(engine->stop());
            // The segment's failure is what a stop after it reports.
            if (!armed) failed.observe(std::move(stopped));
        }
        take(failed.outcome());
    }
    if (!armed) co_return;
    if (!crashes) {
        lifecycle::told heard;
        auto engine = make();
        runtime::first_failure failed;
        bool crashed = false;
        try {
            const auto began = co_await drive.lifecycle(engine.start(
              timer, timer.deadlines(), catalog, {heard.sink(), {}, {}}, 0));
            take(began.failure.outcome());
            require(
              began.state == engine_state::ready && began.recovered == 1
                && began.materialized + began.rewritten == 1,
              "a start after a failed barrier did not write the batch the "
              "WAL held, whether it found it intact or not");
            crashed = true;
            co_await crash(*engine);
        } catch (...) {
            failed.observe(std::current_exception());
        }
        if (!crashed) failed.observe(co_await drive.lifecycle(engine->stop()));
        take(failed.outcome());
    }
    lifecycle::told heard;
    auto engine = make();
    runtime::first_failure failed;
    try {
        const auto began = co_await drive.lifecycle(engine.start(
          timer, timer.deadlines(), catalog, {heard.sink(), {}, {}}, 0));
        take(began.failure.outcome());
        auto& table = *engine->table();
        const auto boundary = table.recovered_boundary(a);
        require(
          began.state == engine_state::ready && began.recovered == 1 && boundary
            && boundary->logical_end.value() == 102,
          "a batch the WAL alone reported did not survive a crash after its "
          "segment's barrier failed");
        const auto sealed = co_await drive.lifecycle(
          table.seal_recovered(a, boundary->file_end, 1));
        lifecycle::succeeded(
          "a recovered seal after a failed barrier", sealed.failure.outcome());
        require(
          sealed.sealed && sealed.expected,
          "a segment taken in after a failed barrier did not seal at R");
        auto session = take(
          co_await drive.lifecycle(table.open_session(
            a,
            lifecycle::sight(200),
            budgets.readers,
            work,
            &*sealed.expected)));
        const auto whole = co_await lifecycle::read_all(session, 100, drive);
        require(
          lifecycle::begins(whole, {100, 101}),
          "a batch reported before a failed barrier did not read back");
    } catch (...) {
        failed.observe(std::current_exception());
    }
    failed.observe(co_await drive.lifecycle(engine->stop()));
    take(failed.outcome());
}

// A segment-placed group whose own barrier fails is never acknowledged; after a
// crash a start that is ready serves only what was written.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer,
  typename Found,
  typename Crash>
seastar::future<> segment_placed_barrier_failed(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  const engine_budgets& budgets,
  Driver drive,
  Timer& timer,
  Found found,
  bool keeps,
  Crash crash) {
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    co_await installation_contract::bootstrap(
      files, owner, spec, budgets.metadata, work, drive);
    const std::array devices{spec};
    const auto make = [&] {
        return made_engine<Clock>(
          files, owner, devices, spec, budgets, configuration());
    };
    const auto a = appends::context(1);
    const std::array catalog{listed(1)};
    const auto paths = take(local_paths::make(spec.root));
    const auto data = take(paths.segment_file(
      0, {a.segment(), a.generation()}, local_segment_file::data));
    const std::array wires{
      appends::child_wire(100, 1), appends::child_wire(101, 1)};
    bool armed = false;
    {
        lifecycle::told heard;
        auto engine = make();
        runtime::first_failure failed;
        try {
            const auto began = co_await drive.lifecycle(engine.start(
              timer, timer.deadlines(), {}, {heard.sink(), {}, {}}, 0));
            take(began.failure.outcome());
            shared_out<Clock>(*engine);
            auto& table = *engine->table();
            auto& append = *engine->append();
            // Written with ordinary writes, whose barrier is a flush.
            const auto target = take(
              co_await drive.lifecycle(
                table.create(lifecycle::whole_bound_creation(spec, 1), work)));
            co_await lifecycle::append_one<Clock>(
              append, target, 100, 1, budgets.appends, work, drive, timer);
            armed = found(data);
            auto stages = append.append(
              target,
              co_await appends::request(wires[1], budgets.appends, work),
              work);
            static_cast<void>(
              co_await drive.lifecycle(std::move(stages.accepted)));
            const auto outcome = co_await drive.lifecycle(
              std::move(stages.result));
            if (armed) {
                require(
                  outcome.status != local_append_status::durable,
                  "a group whose barrier failed was acknowledged");
                require(
                  co_await lifecycle::eventually<Clock>(
                    drive,
                    timer,
                    [&] {
                        const auto left = table.failed_boundary(a);
                        return table.life(a) == segment_life::failed && left
                               && left->released;
                    }),
                  "a segment whose barrier failed did not fail and leave "
                  "the append owner");
            } else {
                require(
                  outcome.status == local_append_status::durable,
                  "a group with nothing failing was not acknowledged");
            }
        } catch (...) {
            failed.observe(std::current_exception());
        }
        auto stopped = co_await drive.lifecycle(engine->stop());
        if (!armed) failed.observe(std::move(stopped));
        take(failed.outcome());
    }
    if (!armed) co_return;
    {
        lifecycle::told heard;
        auto engine = make();
        runtime::first_failure failed;
        bool crashed = false;
        try {
            const auto began = co_await drive.lifecycle(engine.start(
              timer, timer.deadlines(), catalog, {heard.sink(), {}, {}}, 0));
            take(began.failure.outcome());
            require(
              began.state == engine_state::ready && began.recovered == 1
                && began.rewritten == 0 && began.materialized == 0,
              "a start wrote again a group no PREPARE names");
            crashed = true;
            co_await crash(*engine);
        } catch (...) {
            failed.observe(std::current_exception());
        }
        if (!crashed) failed.observe(co_await drive.lifecycle(engine->stop()));
        take(failed.outcome());
    }
    lifecycle::told heard;
    auto engine = make();
    runtime::first_failure failed;
    try {
        const auto began = co_await drive.lifecycle(engine.start(
          timer, timer.deadlines(), catalog, {heard.sink(), {}, {}}, 0));
        if (began.state != engine_state::ready) {
            const auto& error = began.failure.error();
            require(
              !keeps
                && ((error && error->code() == errc::corrupt_data) || began.stopped == recovery_plan_reason::corruption),
              "a start after a failed barrier of a group with one copy "
              "neither was ready nor refused the store as corrupt, or "
              "refused one a device that keeps the flush contract left");
        } else {
            auto& table = *engine->table();
            const auto boundary = table.recovered_boundary(a);
            require(
              began.recovered == 1 && boundary
                && boundary->logical_end.value() >= 101,
              "the batch its segment made durable did not survive a crash");
            const auto sealed = co_await drive.lifecycle(
              table.seal_recovered(a, boundary->file_end, 1));
            lifecycle::succeeded(
              "a recovered seal after a failed barrier",
              sealed.failure.outcome());
            require(
              sealed.sealed && sealed.expected,
              "a segment taken in after a failed barrier did not seal at R");
            auto session = take(
              co_await drive.lifecycle(table.open_session(
                a,
                lifecycle::sight(200),
                budgets.readers,
                work,
                &*sealed.expected)));
            const auto whole = co_await lifecycle::read_all(
              session, 100, drive);
            require(
              !whole.batches.empty() && whole.batches.size() <= wires.size(),
              "a start after a failed barrier served nothing, or more than "
              "was written");
            for (std::size_t i = 0; i != whole.batches.size(); ++i)
                require(
                  whole.batches[i].logical.begin().value() == 100 + i
                    && flat(whole.batches[i].bytes) == wires[i],
                  "a start after a failed barrier served other bytes than "
                  "were written");
        }
    } catch (...) {
        failed.observe(std::current_exception());
    }
    failed.observe(co_await drive.lifecycle(engine->stop()));
    take(failed.outcome());
}

// Where the second batch's block of failure_seal_after_failed_barrier()
// ends: inside its unit; filling its unit, a third batch held in the same
// run following it; or filling its unit as the last block of its run.
enum class failed_barrier_block : std::uint8_t {
    inside_its_unit,
    filling_its_unit,
    filling_its_unit_last,
};

// A failure seal after a segment's own barrier failed for want of space writes
// again every byte the failed barrier wrote before its one flush, so both
// batches read back after a crash. `watch(path)` records the writes made to
// `path`; `held` says where the second batch's block ends.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer,
  typename Found,
  typename Crash,
  typename Watch>
seastar::future<> failure_seal_after_failed_barrier(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  const engine_budgets& budgets,
  Driver drive,
  Timer& timer,
  Found found,
  Crash crash,
  Watch watch,
  failed_barrier_block held) {
    const bool unit_end = held != failed_barrier_block::inside_its_unit;
    const bool third_batch = held == failed_barrier_block::filling_its_unit;
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    co_await installation_contract::bootstrap(
      files, owner, spec, budgets.metadata, work, drive);
    const std::array devices{spec};
    const auto make = [&] {
        return made_engine<Clock>(
          files, owner, devices, spec, budgets, wal_placed());
    };
    const auto a = appends::context(1);
    const auto paths = take(local_paths::make(spec.root));
    const auto data = take(paths.segment_file(
      0, {a.segment(), a.generation()}, local_segment_file::data));
    const auto unit = segments::descriptor().alignment.bytes().value();
    auto second = appends::child_wire(101, 1);
    if (unit_end) {
        const auto wanted = unit - codec::envelope_prefix_bytes
                            - segment_block_fixed_bytes.value();
        auto value = wanted + 1 - appends::valued_wire(101, 1, 1).size();
        second = appends::valued_wire(101, value, 1);
        while (second.size() > wanted && value > 1)
            second = appends::valued_wire(101, --value, 1);
        require(second.size() == wanted, "no child fills its block to a unit");
    }
    // Whether every byte of `of` lies in one of `writes`.
    const auto covers = [](const auto& writes, const auto& of) {
        for (const auto& [at, length] : of)
            for (auto next = at; next < at + length;) {
                const auto holding = std::ranges::find_if(
                  writes, [next](const auto& write) {
                      return write.first <= next
                             && next < write.first + write.second;
                  });
                if (holding == writes.end()) return false;
                next = holding->first + holding->second;
            }
        return true;
    };
    runtime::file_position end;
    bool armed = false, crashed = false, rewritten = true;
    {
        lifecycle::told heard;
        auto engine = make();
        runtime::first_failure failed;
        try {
            const auto began = co_await drive.lifecycle(engine.start(
              timer, timer.deadlines(), {}, {heard.sink(), {}, {}}, 0));
            take(began.failure.outcome());
            shared_out<Clock>(*engine);
            auto& table = *engine->table();
            auto& append = *engine->append();
            // Written with ordinary writes, whose barrier is a flush.
            const auto target = take(
              co_await drive.lifecycle(
                table.create(lifecycle::whole_bound_creation(spec, 1), work)));
            co_await lifecycle::append_one<Clock>(
              append, target, 100, 1, budgets.appends, work, drive, timer);
            const auto held = co_await appends::settle(
              append.append(
                target,
                co_await (
                  unit_end
                    ? appends::request(second, budgets.appends, work, 4096)
                    : appends::request(second, budgets.appends, work)),
                work),
              drive);
            const auto& receipt = appends::durable(held);
            require(
              receipt.wal && !receipt.segment,
              "the second batch was not reported by the WAL alone");
            if (third_batch) {
                const auto third = co_await appends::settle(
                  append.append(
                    target,
                    co_await appends::request(
                      appends::child_wire(102, 1), budgets.appends, work),
                    work),
                  drive);
                const auto& also = appends::durable(third);
                require(
                  also.wal && !also.segment,
                  "the third batch was not reported by the WAL alone");
            }
            armed = found(data);
            std::optional<decltype(watch(data))> barrier;
            if (armed) barrier.emplace(watch(data));
            local_append_test_access::sync_all(append);
            if (armed) {
                require(
                  co_await lifecycle::eventually<Clock>(
                    drive,
                    timer,
                    [&] {
                        const auto left = table.failed_boundary(a);
                        return table.life(a) == segment_life::failed && left
                               && left->released;
                    }),
                  "a segment whose barrier failed did not fail and leave "
                  "the append owner");
                end = *table.failed_boundary(a)->sealable;
                const auto flushed = (*barrier)();
                require(
                  !flushed
                    || (!flushed->empty() && flushed->front().first % unit == 0),
                  "the failed barrier wrote no run, or one off a unit");
                auto sealing = watch(data);
                const auto sealed = co_await drive.lifecycle(
                  table.seal_failed(a, end, 1));
                const auto resealed = sealing();
                lifecycle::succeeded(
                  "a failure seal after a failed barrier",
                  sealed.failure.outcome());
                require(
                  sealed.sealed && sealed.sealed->seal.extent
                    && sealed.sealed->seal.extent->coverage.bytes().end() == end
                    && sealed.expected && table.life(a) == segment_life::sealed,
                  "a failure seal after a failed barrier did not seal at "
                  "the end its writer reported");
                require(
                  sealed.sealed->blocks + sealed.sealed->footers
                      + sealed.sealed->rewritten
                    == (third_batch ? 5U : 4U),
                  "the failure seal did not count the runs' blocks and "
                  "footers as written");
                rewritten = !flushed || !resealed
                            || covers(*resealed, *flushed);
                crashed = true;
                co_await crash(*engine);
            } else {
                co_await appends::covered<Clock>(append, drive, timer);
            }
        } catch (...) {
            failed.observe(std::current_exception());
        }
        if (!crashed) failed.observe(co_await drive.lifecycle(engine->stop()));
        take(failed.outcome());
    }
    if (!armed) co_return;
    lifecycle::told heard;
    auto engine = make();
    runtime::first_failure failed;
    try {
        const std::array catalog{listed(1)};
        const auto began = co_await drive.lifecycle(engine.start(
          timer, timer.deadlines(), catalog, {heard.sink(), {}, {}}, 0));
        take(began.failure.outcome());
        require(
          began.state == engine_state::ready && began.found_sealed.size() == 1,
          "a start after the crash did not find the segment sealed");
        const auto found_sealed = decode_sealed_expectation(
          began.found_sealed[0].expected.bytes());
        require(
          found_sealed && found_sealed->extent.coverage.bytes().end() == end,
          "the segment was not sealed at the end its writer reported");
        auto session = take(
          co_await drive.lifecycle(engine->table()->open_session(
            a, lifecycle::sight(200), budgets.readers, work, &*found_sealed)));
        const auto whole = co_await lifecycle::read_all(session, 100, drive);
        require(
          (third_batch ? lifecycle::begins(whole, {100, 101, 102})
                       : lifecycle::begins(whole, {100, 101}))
            && whole.stop == segment_read_stop::end_of_segment,
          "a batch the WAL alone reported did not read back after a crash "
          "that followed its segment's failure seal");
        require(
          rewritten,
          "the failure seal counted as written a block of the failed "
          "barrier's run that it did not write again before its flush, and "
          "its sealed publication let that block's PREPARE go");
    } catch (...) {
        failed.observe(std::current_exception());
    }
    failed.observe(co_await drive.lifecycle(engine->stop()));
    take(failed.outcome());
}

// A start awaited whole, with no step between its events.
struct unstepped final {
    template<typename Pending>
    seastar::future<bool> operator()(Pending&) const {
        return seastar::make_ready_future<bool>(false);
    }
};
// Starts `engine` over `catalog` until it is done; `most`, where given, is set
// to the most the start held of its lease.
template<typename Engine, typename Timer, typename Step, typename Driver>
seastar::future<engine_start> stepped_start(
  Engine& engine,
  Timer& timer,
  std::span<const recovery_catalog_entry> catalog,
  lifecycle::told& heard,
  Step& step,
  std::uint64_t* most,
  Driver drive) {
    auto starting = engine.start(
      timer, timer.deadlines(), catalog, {heard.sink(), {}, {}}, 0);
    while (co_await step(starting)) {
    }
    auto began = co_await drive.lifecycle(std::move(starting));
    if (most) *most = engine.lease().snapshot().peak_bytes;
    co_return began;
}

// What a case makes a restart's owners with by hand: the limits the engine's
// fitting shares between them, and windows no larger than one allocation
// `budget` may be charged for.
template<typename Backend, typename Owner, runtime::monotonic_clock Clock>
local_engine_config
owners_configuration(const workload_budget& budget, local_engine_config asked) {
    auto config = local_engine_fitting<Backend, Owner, Clock>::shared_limits(
      std::move(asked));
    const auto window = take(largest_chargeable(budget, byte_count{4_KiB}));
    for (auto* reader :
         {&config.merge.wal.reader, &config.merge.segment.reader})
        reader->window_bytes = std::min(reader->window_bytes, window);
    return config;
}

// Groups WAL-placed and held in one run as long as a segment may hold, each
// reported by its WAL barrier alone: the run is never written.
inline local_engine_config held_run_configuration() {
    auto config = wal_placed();
    config.wal.capacity_bytes = byte_count{32_MiB};
    config.append.held_run_bytes = maximum_segment_hold_bytes;
    config.merge.wal.working_bytes = byte_count{1_MiB};
    config.merge.segment.working_bytes = byte_count{1_MiB};
    return config;
}
template<typename Append, typename Driver>
seastar::future<> held_run_appended(
  Append& append,
  local_append_target target,
  std::uint32_t blocks,
  std::size_t block_bytes,
  workload_budget& budget,
  codec::cooperative_work& work,
  Driver drive) {
    // As many as keep one forming set of the segment below half the
    // placement threshold, so that each is WAL-placed.
    const auto wave = std::max<std::uint32_t>(
      1, static_cast<std::uint32_t>(128_KiB / block_bytes));
    std::vector<seastar::future<local_append_outcome>> pending;
    pending.reserve(wave);
    for (std::uint32_t done = 0; done != blocks;) {
        const auto count = std::min(blocks - done, wave);
        for (std::uint32_t i = 0; i != count; ++i) {
            auto stages = append.append(
              target,
              co_await appends::request(
                lifecycle::sized_wire(100 + done + i, block_bytes, 1),
                budget,
                work,
                appends::large_width),
              work);
            const auto decided = co_await drive.lifecycle(
              std::move(stages.accepted));
            require(decided.accepted(), "a valid request was refused");
            pending.push_back(std::move(stages.result));
        }
        for (auto& result : pending) {
            const auto& receipt = appends::durable(
              co_await drive.lifecycle(std::move(result)));
            require(
              receipt.wal && !receipt.segment,
              "a batch of the held run was not reported by its WAL barrier "
              "alone");
        }
        pending.clear();
        done += count;
    }
}

// A start whose tail is one held run longer than one write fills every batch
// from the WAL in writes of at most `write_bytes`, ready within a budget that
// holding the run whole would exceed.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer,
  typename Crash,
  typename Step = unstepped>
seastar::future<> held_run_tail_written_within_budget(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  const engine_budgets& budgets,
  start_bound restart,
  Driver drive,
  Timer& timer,
  std::uint32_t blocks,
  std::size_t block_bytes,
  Crash crash,
  byte_count write_bytes = maximum_segment_alignment_bytes,
  Step step = {},
  std::uint64_t* most = nullptr) {
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    co_await installation_contract::bootstrap(
      files, owner, spec, budgets.metadata, work, drive);
    const std::array devices{spec};
    auto config = held_run_configuration();
    config.merge.write_bytes = write_bytes;
    const auto a = appends::context(1);
    const std::array catalog{listed(1)};
    {
        lifecycle::told heard;
        auto engine = made_engine<Clock>(
          files, owner, devices, spec, budgets, config);
        runtime::first_failure failed;
        bool crashed = false;
        try {
            const auto began = co_await drive.lifecycle(engine.start(
              timer, timer.deadlines(), {}, {heard.sink(), {}, {}}, 0));
            take(began.failure.outcome());
            shared_out<Clock>(*engine);
            const auto target = take(
              co_await drive.lifecycle(
                engine->table()->create(lifecycle::creation(spec, 1), work)));
            co_await held_run_appended(
              *engine->append(),
              target,
              blocks,
              block_bytes,
              budgets.appends,
              work,
              drive);
            crashed = true;
            co_await crash(*engine);
        } catch (...) {
            failed.observe(std::current_exception());
        }
        if (!crashed) failed.observe(co_await drive.lifecycle(engine->stop()));
        take(failed.outcome());
    }
    lifecycle::told heard;
    auto engine = made_engine<Clock>(
      files,
      owner,
      devices,
      spec,
      budgets,
      config,
      restart.shared<local_engine_fitting<Backend, Owner, Clock>>(
        budgets, config));
    runtime::first_failure failed;
    try {
        const auto began = co_await stepped_start(
          engine, timer, catalog, heard, step, most, drive);
        take(began.failure.outcome());
        const auto boundary = engine->table()->recovered_boundary(a);
        require(
          began.state == engine_state::ready && began.recovered == 1
            && began.materialized == blocks && began.rewritten == 0 && boundary
            && boundary->logical_end.value() == 100 + blocks,
          "a start whose held run was lost did not write it from the WAL");
    } catch (...) {
        failed.observe(std::current_exception());
    }
    failed.observe(co_await drive.lifecycle(engine->stop()));
    take(failed.outcome());
    restart.require_kept(engine.lease());
}

// What a restart's establishment of its recovered state did, and the order its
// writes reached the backend in.
struct successor_order_outcome final {
    std::optional<runtime::operation_error> failure;
    bool prepared{false}, activated{false}, complete{false};
    std::optional<bool> successor_after_publications;
};
// A restart's steps run by hand, so that its WAL writer can be read once it
// established its state; no write it orders differs from a start's.
// `writes(path)` gives the first and last write the backend applied to `path`.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer,
  typename Crash,
  typename Writes>
seastar::future<successor_order_outcome> successor_order(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  const engine_budgets& budgets,
  workload_budget& writing,
  workload_budget& publishing,
  Driver drive,
  Timer& timer,
  std::uint32_t blocks,
  std::size_t block_bytes,
  Crash crash,
  Writes writes) {
    using engine_type = local_engine<Backend, Owner, Clock>;
    using control_type = typename engine_type::control_type;
    using allocator_type = typename engine_type::allocator_type;
    using wal_type = typename engine_type::wal_type;
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    co_await installation_contract::bootstrap(
      files, owner, spec, budgets.metadata, work, drive);
    const std::array devices{spec};
    auto config = owners_configuration<Backend, Owner, Clock>(
      budgets.appends, held_run_configuration());
    config.append.held_run_bytes = byte_count{256_KiB};
    const std::array catalog{listed(1)};
    {
        lifecycle::told heard;
        auto engine = made_engine<Clock>(
          files, owner, devices, spec, budgets, config);
        runtime::first_failure failed;
        bool crashed = false;
        try {
            const auto began = co_await drive.lifecycle(engine.start(
              timer, timer.deadlines(), {}, {heard.sink(), {}, {}}, 0));
            take(began.failure.outcome());
            shared_out<Clock>(*engine);
            const auto target = take(
              co_await drive.lifecycle(
                engine->table()->create(lifecycle::creation(spec, 1), work)));
            co_await held_run_appended(
              *engine->append(),
              target,
              blocks,
              block_bytes,
              budgets.appends,
              work,
              drive);
            crashed = true;
            co_await crash(*engine);
        } catch (...) {
            failed.observe(std::current_exception());
        }
        if (!crashed) failed.observe(co_await drive.lifecycle(engine->stop()));
        take(failed.outcome());
    }

    successor_order_outcome output;
    require(
      take(
        co_await drive.lifecycle(inspect_local_recovery(
          files,
          owner,
          std::span<const local_device_spec>{devices},
          0,
          publishing,
          config.metadata,
          work)))
          .verdict
        == recovery_store_verdict::ready,
      "the crashed store was not ready to recover");
    auto control = take(
      co_await drive.lifecycle(
        control_type::open(
          files,
          owner,
          spec,
          0,
          true,
          budgets.metadata,
          config.metadata,
          work)));
    std::unique_ptr<allocator_type> ids;
    std::unique_ptr<wal_type> writer;
    runtime::first_failure failed;
    try {
        const auto fields = take(control->snapshot()).fields;
        std::vector<local_segment_descriptor> descriptors;
        for (const auto& entry : catalog)
            descriptors.push_back(entry.descriptor);
        std::vector<recovery_decision_record> decided;
        const auto discovered = take(
          co_await drive.lifecycle(discover_recovery_decisions(
            files,
            owner,
            spec,
            0,
            fields,
            descriptors,
            publishing,
            config.decisions,
            work,
            [&decided](const recovery_decision_record& value) {
                decided.push_back(value);
                return seastar::make_ready_future<runtime::result<bool>>(true);
            })));
        require(
          discovered.complete && decided.empty(),
          "a restart without decisions found one");
        auto found = take(
          co_await drive.lifecycle(open_recovery_inventory(
            files,
            owner,
            std::span<const local_device_spec>{devices},
            0,
            catalog,
            decided,
            publishing,
            config.metadata,
            config.merge.segment,
            work)));
        auto planner = take(recovery_planner::make(found.targets, publishing));
        std::vector<recovery_obligation> rows;
        recovery_tails tails;
        const auto merged = take(
          co_await drive.lifecycle(reconcile_local_recovery(
            files,
            owner,
            std::span<const local_device_spec>{devices},
            spec,
            0,
            fields,
            std::nullopt,
            found.targets,
            publishing,
            config.merge,
            work,
            recovery_successor_contract::restart_view{&planner, &rows},
            recovery_writes::rewrite,
            std::nullopt,
            &tails)));
        take(planner.finish(merged));
        require(
          planner.ready()
            && planner.wal().action == recovery_plan_action::activate_successor
            && planner.segments().size() == 1
            && std::ranges::all_of(
              planner.segments(),
              [](const auto& planned) {
                  return planned.action
                         == recovery_plan_action::publish_recovering;
              }),
          "the restart did not plan a successor and a publication for its "
          "segment");
        ids = take(
          allocator_type::make(*control, budgets.metadata, config.id_block));
        writer = take(
          wal_type::make(
            *control,
            *ids,
            writing,
            store_contract::zeros_lent(config.wal, writing),
            wal_start_intent::recovered_head));
        auto recovering = config.writer;
        recovering.retry_object = take(
          co_await drive.lifecycle(ids->allocate_object(work)));
        auto established = co_await drive.lifecycle(
          establish_recovered_state<Clock>(
            files,
            owner,
            std::span<const local_device_spec>{devices},
            0,
            planner,
            found,
            tails,
            spec,
            std::span<const recovery_visibility>{},
            publishing,
            recovering,
            config.publications,
            *writer,
            config.policy,
            abort));
        if (!established)
            output.failure = established.error();
        else
            output.complete = established->complete;
        const auto head = writer->prepared_head();
        output.prepared = head.has_value();
        output.activated = writer->progress().has_value();
        if (head) {
            const auto paths = take(local_paths::make(spec.root));
            const auto& segment = catalog[0].descriptor.segment;
            const auto successor = writes(
              take(paths.wal(0, head->incarnation)));
            const auto published = writes(take(paths.segment_file(
              0,
              local_segment_name{segment.segment(), segment.generation()},
              local_segment_file::published)));
            if (successor && published)
                output.successor_after_publications = successor->first
                                                      > published->second;
        }
    } catch (...) {
        failed.observe(std::current_exception());
    }
    if (writer) failed.observe(co_await drive.lifecycle(writer->close()));
    if (ids) failed.observe(co_await drive.lifecycle(ids->close()));
    failed.observe(co_await drive.lifecycle(control->close()));
    // A refused activation is the outcome reported, not a failure here; a
    // close that failed is.
    take(failed.outcome());
    co_return output;
}

// What a restart's two job pools answered, read by hand as a start reads.
struct restart_pools_outcome final {
    std::optional<runtime::operation_error> failure;
    std::size_t sealed{0}, with_extent{0}, finds_again{0};
    std::vector<std::optional<runtime::operation_error>> publications;
    std::size_t publications_again{0};
    bool complete{false};
    bool failed_as_before{true};
};
// A restart read by hand as a start reads it, its inventory and publications
// each run as jobs at once, driven by `reader` so that jobs that run at once
// meet between their steps.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer,
  typename Reader,
  typename Before>
seastar::future<restart_pools_outcome> restart_pools(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  const engine_budgets& budgets,
  workload_budget& finding,
  workload_budget& publishing,
  Driver drive,
  Timer& timer,
  std::uint32_t sealed,
  std::uint32_t unsealed,
  Reader reader,
  Before before) {
    using engine_type = local_engine<Backend, Owner, Clock>;
    using control_type = typename engine_type::control_type;
    using allocator_type = typename engine_type::allocator_type;
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    co_await installation_contract::bootstrap(
      files, owner, spec, budgets.metadata, work, drive);
    const std::array devices{spec};
    auto config = owners_configuration<Backend, Owner, Clock>(
      budgets.appends, configuration());
    config.table.maximum_writable = std::max<std::uint32_t>(2, unsealed + 1);
    {
        lifecycle::told heard;
        auto engine = made_engine<Clock>(
          files, owner, devices, spec, budgets, config);
        runtime::first_failure failed;
        try {
            const auto began = co_await drive.lifecycle(engine.start(
              timer, timer.deadlines(), {}, {heard.sink(), {}, {}}, 0));
            take(began.failure.outcome());
            runtime::first_failure memory;
            memory.observe(std::make_exception_ptr(std::bad_alloc{}));
            for (std::uint64_t generation = 1; generation <= sealed;
                 ++generation) {
                shared_out<Clock>(*engine);
                const auto made = co_await lifecycle::failure_sealed<Clock>(
                  *engine->table(),
                  *engine->append(),
                  spec,
                  budgets.appends,
                  work,
                  drive,
                  timer,
                  generation,
                  memory);
                require(
                  made.sealed.has_value(),
                  "a segment failed on its own was not sealed");
            }
            for (std::uint64_t generation = sealed + 1;
                 generation <= sealed + unsealed;
                 ++generation) {
                shared_out<Clock>(*engine);
                const auto target = take(
                  co_await drive.lifecycle(engine->table()->create(
                    lifecycle::creation(spec, generation), work)));
                co_await lifecycle::append_one<Clock>(
                  *engine->append(),
                  target,
                  100,
                  generation,
                  budgets.appends,
                  work,
                  drive,
                  timer);
            }
        } catch (...) {
            failed.observe(std::current_exception());
        }
        failed.observe(co_await drive.lifecycle(engine->stop()));
        take(failed.outcome());
    }

    restart_pools_outcome output;
    std::vector<recovery_catalog_entry> catalog;
    for (std::uint64_t generation = 1; generation <= sealed + unsealed;
         ++generation)
        catalog.push_back(listed(generation));
    const auto paths = take(local_paths::make(spec.root));
    const auto published = [&](std::uint64_t generation) {
        const auto segment = appends::context(generation);
        return take(paths.segment_file(
          0,
          local_segment_name{segment.segment(), segment.generation()},
          local_segment_file::published));
    };
    require(
      take(
        co_await reader.lifecycle(inspect_local_recovery(
          files,
          owner,
          std::span<const local_device_spec>{devices},
          0,
          budgets.appends,
          config.metadata,
          work)))
          .verdict
        == recovery_store_verdict::ready,
      "the stopped store was not ready to recover");
    auto control = take(
      co_await reader.lifecycle(
        control_type::open(
          files,
          owner,
          spec,
          0,
          true,
          budgets.metadata,
          config.metadata,
          work)));
    std::unique_ptr<allocator_type> ids;
    runtime::first_failure failed;
    try {
        const auto fields = take(control->snapshot()).fields;
        std::vector<local_segment_descriptor> descriptors;
        for (const auto& entry : catalog)
            descriptors.push_back(entry.descriptor);
        std::vector<recovery_decision_record> decided;
        const auto discovered = take(
          co_await reader.lifecycle(discover_recovery_decisions(
            files,
            owner,
            spec,
            0,
            fields,
            descriptors,
            budgets.appends,
            config.decisions,
            work,
            [&decided](const recovery_decision_record& value) {
                decided.push_back(value);
                return seastar::make_ready_future<runtime::result<bool>>(true);
            })));
        require(discovered.complete, "a restart's decisions were not read");
        auto found = co_await reader.lifecycle(open_recovery_inventory(
          files,
          owner,
          std::span<const local_device_spec>{devices},
          0,
          std::span<const recovery_catalog_entry>{catalog},
          decided,
          finding,
          config.metadata,
          config.merge.segment,
          work));
        if (!found) {
            output.failure = found.error();
        } else {
            output.finds_again = found->retried;
            for (const auto& entry : found->entries) {
                if (
                  entry.state != recovery_entry_state::target
                  || entry.publication.state != local_object_state::sealed)
                    continue;
                ++output.sealed;
                if (entry.sealed && entry.sealed_times) ++output.with_extent;
            }
        }
        if (found && unsealed != 0) {
            auto planner = take(
              recovery_planner::make(found->targets, budgets.appends));
            std::vector<recovery_obligation> rows;
            recovery_tails tails;
            const auto merged = take(
              co_await reader.lifecycle(reconcile_local_recovery(
                files,
                owner,
                std::span<const local_device_spec>{devices},
                spec,
                0,
                fields,
                std::nullopt,
                found->targets,
                budgets.appends,
                config.merge,
                work,
                recovery_successor_contract::restart_view{&planner, &rows},
                recovery_writes::rewrite,
                std::nullopt,
                &tails)));
            take(planner.finish(merged));
            require(planner.ready(), "a stopped store's restart plan stopped");
            std::vector<std::string> kept;
            for (std::uint64_t generation = sealed + 1;
                 generation <= sealed + unsealed;
                 ++generation)
                kept.push_back(
                  co_await store_contract::read_all_bytes(
                    files, published(generation), reader));
            ids = take(
              allocator_type::make(
                *control, budgets.metadata, config.id_block));
            auto recovering = config.writer;
            recovering.retry_object = take(
              co_await reader.lifecycle(ids->allocate_object(work)));
            before(paths);
            const auto done = take(
              co_await reader.lifecycle(
                publish_recovered_segments<Clock>(
                  files,
                  owner,
                  std::span<const local_device_spec>{devices},
                  0,
                  planner,
                  *found,
                  tails,
                  spec,
                  std::span<const recovery_visibility>{},
                  publishing,
                  recovering,
                  config.publications,
                  work)));
            output.complete = done.complete;
            output.publications_again = done.retried;
            for (std::size_t i = 0; i != done.segments.size(); ++i) {
                const auto& segment = done.segments[i];
                output.publications.push_back(
                  segment.published ? std::nullopt : segment.failure);
                if (segment.published) continue;
                const auto generation = segment.segment.generation().value();
                if (generation <= sealed || generation > sealed + unsealed) {
                    output.failed_as_before = false;
                    continue;
                }
                const auto now = co_await store_contract::read_all_bytes(
                  files, published(generation), reader);
                if (now != kept[generation - sealed - 1])
                    output.failed_as_before = false;
            }
        }
    } catch (...) {
        failed.observe(std::current_exception());
    }
    if (ids) failed.observe(co_await reader.lifecycle(ids->close()));
    failed.observe(co_await reader.lifecycle(control->close()));
    take(failed.outcome());
    co_return output;
}

// A failure seal over one held run longer than one write writes it again in
// writes of at most one restart write before its one flush, within a budget
// that holding the run whole would exceed; `most` is its need.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer,
  typename Step>
seastar::future<> failure_seal_over_held_run(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  const engine_budgets& budgets,
  Driver drive,
  Timer& timer,
  std::uint32_t blocks,
  std::size_t block_bytes,
  Step step,
  std::uint64_t& most) {
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    co_await installation_contract::bootstrap(
      files, owner, spec, budgets.metadata, work, drive);
    const std::array devices{spec};
    const auto a = appends::context(1);
    lifecycle::told heard;
    auto engine = made_engine<Clock>(
      files, owner, devices, spec, budgets, held_run_configuration());
    runtime::first_failure failed;
    try {
        const auto began = co_await drive.lifecycle(engine.start(
          timer, timer.deadlines(), {}, {heard.sink(), {}, {}}, 0));
        take(began.failure.outcome());
        shared_out<Clock>(*engine);
        auto& table = *engine->table();
        auto& checkpoint = *engine->checkpoint();
        checkpoint.release_marks();
        static_cast<void>(take(co_await drive.lifecycle(checkpoint.request())));
        const auto target = take(
          co_await drive.lifecycle(
            table.create(lifecycle::creation(spec, 1), work)));
        co_await held_run_appended(
          *engine->append(),
          target,
          blocks,
          block_bytes,
          budgets.appends,
          work,
          drive);
        require(
          table.fail(
            a,
            lifecycle::file_failure_of(runtime::file_failure_detail::no_space))
            == std::optional{segment_failure_kind::space},
          "a segment that met no space did not fail for its space");
        co_await lifecycle::left_append_owner<Clock>(table, a, drive, timer);
        const auto end = *table.failed_boundary(a)->sealable;
        const auto held = [&] {
            std::uint64_t bytes = 0;
            for (const workload_budget* budget :
                 {&budgets.appends,
                  &budgets.readers,
                  &budgets.metadata,
                  &budgets.maintenance})
                bytes += budget->snapshot().bytes;
            return bytes;
        };
        auto sealing = table.seal_failed(a, end, 1);
        std::uint64_t peak = 0;
        while (co_await step(sealing))
            peak = std::max(peak, held());
        const auto sealed = co_await drive.lifecycle(std::move(sealing));
        const auto after = held();
        most = peak > after ? peak - after : 0;
        lifecycle::succeeded(
          "a failure seal over a held run", sealed.failure.outcome());
        require(
          sealed.sealed && sealed.sealed->seal.extent
            && sealed.sealed->seal.extent->coverage.bytes().end() == end
            && sealed.sealed->blocks + sealed.sealed->footers
                   + sealed.sealed->rewritten
                 == blocks + 1
            && sealed.expected && table.life(a) == segment_life::sealed,
          "a failure seal over a held run did not write it again at the end "
          "its writer reported");
        auto session = take(
          co_await drive.lifecycle(table.open_session(
            a,
            lifecycle::sight(100 + blocks),
            budgets.readers,
            work,
            &*sealed.expected)));
        const auto first = co_await lifecycle::read_all(session, 100, drive);
        require(
          !first.batches.empty()
            && first.batches[0].logical.begin().value() == 100,
          "a sealed held run did not serve its first batch");
    } catch (...) {
        failed.observe(std::current_exception());
    }
    failed.observe(co_await drive.lifecycle(engine->stop()));
    take(failed.outcome());
}

// A start over many small batches the WAL holds above an absent pin writes each
// again, holding what grows with no PREPARE nor run, within a budget that an
// entry for each PREPARE would exceed.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer,
  typename Crash,
  typename Step = unstepped>
seastar::future<> wal_held_batches_rewritten_within_budget(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  const engine_budgets& budgets,
  start_bound restart,
  Driver drive,
  Timer& timer,
  std::uint32_t batches,
  Crash crash,
  Step step = {},
  std::uint64_t* most = nullptr) {
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    co_await installation_contract::bootstrap(
      files, owner, spec, budgets.metadata, work, drive);
    const std::array devices{spec};
    // Every PREPARE in one WAL file: no rotation, so no checkpoint passes
    // them.
    auto config = wal_placed();
    config.wal.capacity_bytes = byte_count{32_MiB};
    // Decode working sets that fit these batches, so that the walks' fixed
    // charges leave room in `restart`.
    config.merge.wal.working_bytes = byte_count{1_MiB};
    config.merge.segment.working_bytes = byte_count{1_MiB};
    // As many requests as one formation's members can take while the
    // groups before them are in flight: they join one WAL group.
    constexpr std::uint32_t wave = 24;
    const auto a = appends::context(1);
    const std::array catalog{listed(1)};
    {
        lifecycle::told heard;
        auto engine = made_engine<Clock>(
          files, owner, devices, spec, budgets, config);
        runtime::first_failure failed;
        bool crashed = false;
        try {
            const auto began = co_await drive.lifecycle(engine.start(
              timer, timer.deadlines(), {}, {heard.sink(), {}, {}}, 0));
            take(began.failure.outcome());
            shared_out<Clock>(*engine);
            auto& append = *engine->append();
            const auto target = take(
              co_await drive.lifecycle(
                engine->table()->create(lifecycle::creation(spec, 1), work)));
            std::vector<seastar::future<local_append_outcome>> pending;
            pending.reserve(wave);
            for (std::uint32_t done = 0; done != batches;) {
                const auto count = std::min(batches - done, wave);
                // Each is accepted before the next is asked, so that they
                // join forming groups in order.
                for (std::uint32_t i = 0; i != count; ++i) {
                    auto stages = append.append(
                      target,
                      co_await appends::request(
                        appends::child_wire(100 + done + i, 1),
                        budgets.appends,
                        work),
                      work);
                    const auto decided = co_await drive.lifecycle(
                      std::move(stages.accepted));
                    require(decided.accepted(), "a valid request was refused");
                    pending.push_back(std::move(stages.result));
                }
                for (auto& result : pending)
                    static_cast<void>(appends::durable(
                      co_await drive.lifecycle(std::move(result))));
                pending.clear();
                done += count;
            }
            co_await appends::covered<Clock>(append, drive, timer);
            crashed = true;
            co_await crash(*engine);
        } catch (...) {
            failed.observe(std::current_exception());
        }
        if (!crashed) failed.observe(co_await drive.lifecycle(engine->stop()));
        take(failed.outcome());
    }
    lifecycle::told heard;
    auto engine = made_engine<Clock>(
      files,
      owner,
      devices,
      spec,
      budgets,
      config,
      restart.shared<local_engine_fitting<Backend, Owner, Clock>>(
        budgets, config));
    runtime::first_failure failed;
    try {
        const auto began = co_await stepped_start(
          engine, timer, catalog, heard, step, most, drive);
        take(began.failure.outcome());
        const auto boundary = engine->table()->recovered_boundary(a);
        require(
          began.state == engine_state::ready && began.recovered == 1
            && began.rewritten == batches && began.materialized == 0 && boundary
            && boundary->logical_end.value() == 100 + batches,
          "a start over many batches the WAL held, each found intact, did "
          "not write every one again");
    } catch (...) {
        failed.observe(std::current_exception());
    }
    failed.observe(co_await drive.lifecycle(engine->stop()));
    take(failed.outcome());
    restart.require_kept(engine.lease());
}

// How the runs of the segments a start finds came through the crash before
// it.
enum class tail_damage : std::uint8_t {
    // Every run was written and synced: the start finds every batch intact
    // under its run's footer, and a segment has no tail.
    none,
    // An ordinary crash, which keeps only what was synced: every run
    // written since a segment's header is lost, and its walk stops at its
    // data start.
    unsynced_lost,
    // A crash that keeps every write, then the first 512 bytes of the first
    // segment's first block zeroed: its walk stops there, before the runs
    // that follow intact.
    first_granule_zeroed,
};

// An engine's limits for the cases over long tails.
inline local_engine_config streamed_tail_configuration() {
    auto config = wal_placed();
    config.wal.capacity_bytes = byte_count{32_MiB};
    config.merge.wal.working_bytes = byte_count{1_MiB};
    config.merge.segment.working_bytes = byte_count{1_MiB};
    return config;
}
// The same for a store of `segments` segments.
inline local_engine_config streamed_tail_configuration(std::uint32_t segments) {
    auto config = streamed_tail_configuration();
    config.table.maximum_writable = std::max<std::uint32_t>(2, segments);
    config.append.maximum_segments = std::max(
      config.append.maximum_segments, segments);
    config.merge.obligations = std::max(config.merge.obligations, segments);
    return config;
}

// What the first life of those cases left: where segments' first blocks begin,
// the WAL file every PREPARE lies in, and where its content ended.
struct streamed_tail_stored final {
    std::uint64_t first{0};
    model::wal_incarnation_id wal;
    std::vector<std::uint64_t> firsts, ends;
};
// The first life of those cases: `batches` WAL-placed batches in each of
// `segments` segments, held runs written and not synced (with `synced`,
// synced), no checkpoint after the first; then `crash`.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer,
  typename Crash>
seastar::future<streamed_tail_stored> streamed_tail_store(
  Backend& files,
  Owner& owner,
  std::span<const local_device_spec> devices,
  const local_device_spec& control,
  const local_device_spec& data,
  const engine_budgets& budgets,
  Driver drive,
  Timer& timer,
  const local_engine_config& config,
  std::uint32_t segments,
  std::uint32_t batches,
  bool synced,
  Crash crash,
  bool in_turn = true) {
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    constexpr std::uint32_t wave = 24;
    require(
      in_turn || batches % wave == 0,
      "a store's segments one after another take whole waves each");
    std::optional<std::uint64_t> first;
    std::optional<model::wal_incarnation_id> wal;
    std::vector<std::uint64_t> firsts(segments), ends;
    const auto segment_of = [&](std::uint32_t i) {
        return in_turn ? i % segments : i / batches;
    };
    const auto place_of = [&](std::uint32_t i) {
        return in_turn ? i / segments : i % batches;
    };
    lifecycle::told heard;
    auto engine = made_engine<Clock>(
      files, owner, devices, control, budgets, config);
    runtime::first_failure failed;
    bool crashed = false;
    try {
        const auto began = co_await drive.lifecycle(engine.start(
          timer, timer.deadlines(), {}, {heard.sink(), {}, {}}, 0));
        take(began.failure.outcome());
        shared_out<Clock>(
          *engine,
          byte_count{std::max<std::uint64_t>(1_GiB, segments * 128_MiB)});
        auto& append = *engine->append();
        std::vector<local_append_target> targets;
        targets.reserve(segments);
        for (std::uint32_t g = 1; g <= segments; ++g)
            // Written with ordinary writes, which a crash may take.
            targets.push_back(take(
              co_await drive.lifecycle(engine->table()->create(
                lifecycle::whole_bound_creation(data, g), work))));
        const auto total = segments * batches;
        std::vector<seastar::future<local_append_outcome>> pending;
        pending.reserve(wave);
        for (std::uint32_t done = 0; done != total;) {
            const auto count = std::min(total - done, wave);
            for (std::uint32_t i = done; i != done + count; ++i) {
                const auto segment = segment_of(i);
                auto stages = append.append(
                  targets[segment],
                  co_await appends::request(
                    appends::child_wire(100 + place_of(i), segment + 1),
                    budgets.appends,
                    work),
                  work);
                const auto decided = co_await drive.lifecycle(
                  std::move(stages.accepted));
                require(decided.accepted(), "a valid request was refused");
                pending.push_back(std::move(stages.result));
            }
            for (std::uint32_t i = done; auto& result : pending) {
                const auto outcome = co_await drive.lifecycle(
                  std::move(result));
                const auto& receipt = appends::durable(outcome);
                const auto begin = receipt.block.records.bytes().begin();
                if (!first) first = begin.value();
                if (place_of(i) == 0) firsts[segment_of(i)] = begin.value();
                ++i;
            }
            pending.clear();
            done += count;
            if (in_turn ? done == total : done % batches == 0)
                ends.push_back(take(append.wal_end()).position().value());
        }
        if (synced) co_await appends::covered<Clock>(append, drive, timer);
        wal = take(append.wal_end()).incarnation();
        crashed = true;
        co_await crash(*engine);
    } catch (...) {
        failed.observe(std::current_exception());
    }
    if (!crashed) failed.observe(co_await drive.lifecycle(engine->stop()));
    take(failed.outcome());
    require(first && wal, "a store took no batch");
    co_return streamed_tail_stored{
      *first, *wal, std::move(firsts), std::move(ends)};
}

// What a start over those segments wrote back: each segment's data file through
// its recovered boundary.
template<typename Engine, typename Backend, typename Driver>
seastar::future<std::string> streamed_tail_written(
  Engine& engine,
  const engine_start& began,
  Backend& files,
  const local_device_spec& spec,
  std::uint32_t segments,
  std::uint32_t batches,
  Driver drive) {
    require(
      began.state == engine_state::ready && began.recovered == segments
        && began.entries.size() == segments,
      "a start over segments whose tails the WAL held was not ready with "
      "each of them");
    std::string written;
    for (std::uint32_t g = 1; g <= segments; ++g) {
        const auto boundary = engine.table()->recovered_boundary(
          appends::context(g));
        require(
          boundary && boundary->logical_end.value() == 100 + batches,
          "a start did not write back every batch of a segment the WAL held");
        const auto end = began.entries[g - 1].recovered_file_end.value();
        auto bytes = co_await store_contract::read_all_bytes(
          files, appends::segment_path(spec, g), drive);
        require(
          bytes.size() >= end,
          "a segment's data file ends before its recovered boundary");
        bytes.resize(end);
        written += bytes;
    }
    co_return written;
}

// A start whose interleaved tails hold `batches` PREPAREs each fills every slot
// the crash took from the WAL, within a budget that keeping an entry for each
// PREPARE would exceed. Returns what it wrote back.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer,
  typename Crash,
  typename Step = unstepped>
seastar::future<std::string> wal_held_tail_streamed_within_budget(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  const engine_budgets& budgets,
  start_bound restart,
  Driver drive,
  Timer& timer,
  std::uint32_t segments,
  std::uint32_t batches,
  tail_damage damage,
  Crash crash,
  Step step = {},
  std::uint64_t* most = nullptr) {
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    co_await installation_contract::bootstrap(
      files, owner, spec, budgets.metadata, work, drive);
    const std::array devices{spec};
    const auto config = streamed_tail_configuration(segments);
    std::vector<recovery_catalog_entry> catalog;
    for (std::uint32_t g = 1; g <= segments; ++g)
        catalog.push_back(listed(g));
    const auto first = (co_await streamed_tail_store<Clock>(
                          files,
                          owner,
                          devices,
                          spec,
                          spec,
                          budgets,
                          drive,
                          timer,
                          config,
                          segments,
                          batches,
                          damage == tail_damage::none,
                          crash))
                         .first;
    if (damage == tail_damage::first_granule_zeroed) {
        const auto data = appends::segment_path(spec, 1);
        auto stored = co_await store_contract::read_all_bytes(
          files, data, drive);
        require(
          stored.size() >= first + 512 && stored[first] != '\0',
          "the crash did not keep the segment's first block");
        std::fill_n(
          stored.begin() + static_cast<std::ptrdiff_t>(first), 512, '\0');
        co_await store_contract::write_bytes(files, data, stored, drive);
    }
    lifecycle::told heard;
    auto engine = made_engine<Clock>(
      files,
      owner,
      devices,
      spec,
      budgets,
      config,
      restart.shared<local_engine_fitting<Backend, Owner, Clock>>(
        budgets, config));
    std::string written;
    runtime::first_failure failed;
    try {
        const auto began = co_await stepped_start(
          engine, timer, catalog, heard, step, most, drive);
        lifecycle::succeeded(
          "a start over tails the WAL held", began.failure.outcome());
        const auto all = segments * batches;
        require(
          damage == tail_damage::none
            ? began.materialized == 0 && began.rewritten == all
          : damage == tail_damage::unsynced_lost
            ? began.materialized == all && began.rewritten == 0
            : began.materialized != 0
                && began.materialized + began.rewritten == all,
          "a start over tails the WAL held did not fill every slot the crash "
          "took and write again every slot it found");
        written = co_await streamed_tail_written(
          *engine, began, files, spec, segments, batches, drive);
    } catch (...) {
        failed.observe(std::current_exception());
    }
    failed.observe(co_await drive.lifecycle(engine->stop()));
    take(failed.outcome());
    restart.require_kept(engine.lease());
    co_return written;
}

// What a start over tails read of the WAL file, from where it began until it
// was ready; that file's size; and where the WAL's content ends.
struct tails_read final {
    std::uint64_t bytes{0}, file_bytes{0}, content{0};
};
// A start over interleaved tails lost by an ordinary crash; `count(path)`
// counts the bytes the backend reads of `path`. Returns what the start read of
// the WAL file.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer,
  typename Crash,
  typename Count>
seastar::future<tails_read> wal_read_by_tails(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  const engine_budgets& budgets,
  start_bound restart,
  Driver drive,
  Timer& timer,
  std::uint32_t segments,
  std::uint32_t batches,
  Crash crash,
  Count count) {
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    co_await installation_contract::bootstrap(
      files, owner, spec, budgets.metadata, work, drive);
    const std::array devices{spec};
    const auto config = streamed_tail_configuration(segments);
    std::vector<recovery_catalog_entry> catalog;
    for (std::uint32_t g = 1; g <= segments; ++g)
        catalog.push_back(listed(g));
    const auto stored = co_await streamed_tail_store<Clock>(
      files,
      owner,
      devices,
      spec,
      spec,
      budgets,
      drive,
      timer,
      config,
      segments,
      batches,
      false,
      crash);
    const auto wal = take(
      take(local_paths::make(spec.root)).wal(0, stored.wal));
    tails_read read;
    // The start may reclaim the file once its successor holds the head.
    read.file_bytes
      = (co_await store_contract::read_all_bytes(files, wal, drive)).size();
    read.content = stored.ends.back();
    lifecycle::told heard;
    auto engine = made_engine<Clock>(
      files,
      owner,
      devices,
      spec,
      budgets,
      config,
      restart.shared<local_engine_fitting<Backend, Owner, Clock>>(
        budgets, config));
    runtime::first_failure failed;
    try {
        const auto reads = count(wal);
        const auto began = co_await drive.lifecycle(engine.start(
          timer, timer.deadlines(), catalog, {heard.sink(), {}, {}}, 0));
        read.bytes = reads(0, std::numeric_limits<std::uint64_t>::max());
        lifecycle::succeeded(
          "a start over interleaved tails the WAL held",
          began.failure.outcome());
        require(
          began.materialized == segments * batches && began.rewritten == 0,
          "a start over lost tails did not fill every slot from the WAL");
        static_cast<void>(co_await streamed_tail_written(
          *engine, began, files, spec, segments, batches, drive));
    } catch (...) {
        failed.observe(std::current_exception());
    }
    failed.observe(co_await drive.lifecycle(engine->stop()));
    take(failed.outcome());
    co_return read;
}

// What a start over two tails far apart read of the WAL between them, and in
// all.
struct apart_read final {
    std::uint64_t between{0}, bytes{0};
};
// Two tails far apart in the WAL, with what restart finds whole between them:
// the start is ready with every batch. Returns what it read of the WAL between
// them, and in all.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer,
  typename Crash,
  typename Count>
seastar::future<apart_read> tails_read_apart(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  const engine_budgets& budgets,
  start_bound restart,
  Driver drive,
  Timer& timer,
  std::uint32_t batches,
  bool damaged,
  Crash crash,
  Count count) {
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    co_await installation_contract::bootstrap(
      files, owner, spec, budgets.metadata, work, drive);
    const std::array devices{spec};
    constexpr std::uint32_t segments = 3;
    const auto config = streamed_tail_configuration(segments);
    std::vector<recovery_catalog_entry> catalog;
    for (std::uint32_t g = 1; g <= segments; ++g)
        catalog.push_back(listed(g));
    const auto stored = co_await streamed_tail_store<Clock>(
      files,
      owner,
      devices,
      spec,
      spec,
      budgets,
      drive,
      timer,
      config,
      segments,
      batches,
      true,
      crash,
      false);
    const auto window = config.merge.wal.reader.window_bytes.value();
    require(
      stored.ends.size() == segments
        && stored.ends[1] > stored.ends[0] + 4 * window,
      "the tails of a store's first and last segments are not far apart");
    if (damaged)
        for (const std::uint32_t g : {1U, 3U}) {
            const auto data = appends::segment_path(spec, g);
            const auto first = stored.firsts[g - 1];
            auto bytes = co_await store_contract::read_all_bytes(
              files, data, drive);
            require(
              bytes.size() >= first + 512 && bytes[first] != '\0',
              "the crash did not keep a segment's first block");
            std::fill_n(
              bytes.begin() + static_cast<std::ptrdiff_t>(first), 512, '\0');
            co_await store_contract::write_bytes(files, data, bytes, drive);
        }
    const auto wal = take(
      take(local_paths::make(spec.root)).wal(0, stored.wal));
    apart_read read;
    lifecycle::told heard;
    auto engine = made_engine<Clock>(
      files,
      owner,
      devices,
      spec,
      budgets,
      config,
      restart.shared<local_engine_fitting<Backend, Owner, Clock>>(
        budgets, config));
    runtime::first_failure failed;
    try {
        const auto reads = count(wal);
        const auto began = co_await drive.lifecycle(engine.start(
          timer, timer.deadlines(), catalog, {heard.sink(), {}, {}}, 0));
        read.between = reads(stored.ends[0] + window, stored.ends[1] - window);
        read.bytes = reads(0, std::numeric_limits<std::uint64_t>::max());
        lifecycle::succeeded(
          "a start over tails far apart in the WAL", began.failure.outcome());
        static_cast<void>(co_await streamed_tail_written(
          *engine, began, files, spec, segments, batches, drive));
    } catch (...) {
        failed.observe(std::current_exception());
    }
    failed.observe(co_await drive.lifecycle(engine->stop()));
    take(failed.outcome());
    co_return read;
}

// A start over interleaved lost tails, cut after its `cut`th write to their
// data files: a start with nothing cut is then ready with every batch, and
// writes back the same whatever the cut. Returns whether the cut start was done
// before its cut, which ends a sweep.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer,
  typename Crash,
  typename Count,
  typename Step>
seastar::future<bool> streamed_tail_cut(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  const engine_budgets& budgets,
  Driver drive,
  Timer& timer,
  std::uint32_t batches,
  std::uint32_t cut,
  Crash crash,
  Count count,
  Step step,
  std::string& written,
  std::uint32_t segments = 1,
  std::optional<byte_count> window = std::nullopt) {
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    co_await installation_contract::bootstrap(
      files, owner, spec, budgets.metadata, work, drive);
    const std::array devices{spec};
    auto config = streamed_tail_configuration(segments);
    config.merge.write_bytes = maximum_segment_alignment_bytes;
    if (window) config.merge.tail_window = *window;
    const auto make = [&] {
        return made_engine<Clock>(files, owner, devices, spec, budgets, config);
    };
    std::vector<recovery_catalog_entry> catalog;
    std::vector<runtime::file_path> data;
    for (std::uint32_t g = 1; g <= segments; ++g) {
        catalog.push_back(listed(g));
        data.push_back(appends::segment_path(spec, g));
    }
    static_cast<void>(co_await streamed_tail_store<Clock>(
      files,
      owner,
      devices,
      spec,
      spec,
      budgets,
      drive,
      timer,
      config,
      segments,
      batches,
      false,
      crash));
    bool finished = false;
    {
        lifecycle::told heard;
        auto engine = make();
        const auto applied = count(std::span<const runtime::file_path>{data});
        auto starting = engine.start(
          timer, timer.deadlines(), catalog, {heard.sink(), {}, {}}, 0);
        while (applied() < cut && co_await step(starting)) {
        }
        finished = applied() < cut;
        if (finished) {
            runtime::first_failure failed;
            try {
                const auto began = co_await drive.lifecycle(
                  std::move(starting));
                lifecycle::succeeded(
                  "a start over a streamed tail", began.failure.outcome());
                // What a crash leaves of the tail is its draw's. A slot found
                // intact is written again, and counts as filled too where no
                // footer covers it.
                const auto all = segments * batches;
                require(
                  began.state == engine_state::ready
                    && began.materialized <= all && began.rewritten <= all
                    && began.materialized + began.rewritten >= all,
                  "a start over lost tails was not ready, or neither filled a "
                  "slot from the WAL nor wrote it again");
            } catch (...) {
                failed.observe(std::current_exception());
            }
            failed.observe(co_await drive.lifecycle(engine->stop()));
            take(failed.outcome());
        } else {
            take(co_await drive.lifecycle(files.crash()));
            // A start the crash broke may end in a failure or an exception.
            try {
                static_cast<void>(
                  co_await drive.lifecycle(std::move(starting)));
            } catch (...) {
                static_cast<void>(std::current_exception());
            }
            static_cast<void>(co_await drive.lifecycle(engine->stop()));
            files.power_on();
        }
    }
    lifecycle::told heard;
    auto engine = make();
    runtime::first_failure failed;
    try {
        const auto began = co_await drive.lifecycle(engine.start(
          timer, timer.deadlines(), catalog, {heard.sink(), {}, {}}, 0));
        lifecycle::succeeded(
          "a start after a crash in a streamed tail's writes",
          began.failure.outcome());
        written = co_await streamed_tail_written(
          *engine, began, files, spec, segments, batches, drive);
    } catch (...) {
        failed.observe(std::current_exception());
    }
    failed.observe(co_await drive.lifecycle(engine->stop()));
    take(failed.outcome());
    co_return finished;
}

// A start over synced held runs whose walks are suspended mid-run, cut after
// its `cut`th write: the start after it is ready with every batch, and writes
// back the same whatever the cut. Returns whether the cut start was done before
// its cut.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer,
  typename Crash,
  typename Count,
  typename Step>
seastar::future<bool> merge_suspension_cut(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  const engine_budgets& budgets,
  Driver drive,
  Timer& timer,
  std::uint32_t segments,
  std::uint32_t batches,
  std::uint32_t cut,
  Crash crash,
  Count count,
  Step step,
  std::string& written) {
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    co_await installation_contract::bootstrap(
      files, owner, spec, budgets.metadata, work, drive);
    const std::array devices{spec};
    auto config = streamed_tail_configuration();
    config.table.maximum_writable = std::max<std::uint32_t>(2, segments);
    config.merge.obligations = std::max(config.merge.obligations, segments);
    config.merge.cursors = 1;
    config.merge.pending = 8;
    config.merge.write_bytes = maximum_segment_alignment_bytes;
    const auto make = [&] {
        return made_engine<Clock>(files, owner, devices, spec, budgets, config);
    };
    std::vector<recovery_catalog_entry> catalog;
    std::vector<runtime::file_path> data;
    for (std::uint32_t g = 1; g <= segments; ++g) {
        catalog.push_back(listed(g));
        data.push_back(appends::segment_path(spec, g));
    }
    static_cast<void>(co_await streamed_tail_store<Clock>(
      files,
      owner,
      devices,
      spec,
      spec,
      budgets,
      drive,
      timer,
      config,
      segments,
      batches,
      true,
      crash));
    bool finished = false;
    {
        lifecycle::told heard;
        auto engine = make();
        const auto applied = count(std::span<const runtime::file_path>{data});
        auto starting = engine.start(
          timer, timer.deadlines(), catalog, {heard.sink(), {}, {}}, 0);
        while (applied() < cut && co_await step(starting)) {
        }
        finished = applied() < cut;
        if (finished) {
            runtime::first_failure failed;
            try {
                const auto began = co_await drive.lifecycle(
                  std::move(starting));
                lifecycle::succeeded(
                  "a start over suspended walks", began.failure.outcome());
                require(
                  began.state == engine_state::ready
                    && began.rewritten == segments * batches
                    && began.materialized == 0,
                  "a start over suspended walks was not ready with every "
                  "run found intact and written again");
            } catch (...) {
                failed.observe(std::current_exception());
            }
            failed.observe(co_await drive.lifecycle(engine->stop()));
            take(failed.outcome());
        } else {
            take(co_await drive.lifecycle(files.crash()));
            try {
                static_cast<void>(
                  co_await drive.lifecycle(std::move(starting)));
            } catch (...) {
                static_cast<void>(std::current_exception());
            }
            static_cast<void>(co_await drive.lifecycle(engine->stop()));
            files.power_on();
        }
    }
    lifecycle::told heard;
    auto engine = make();
    runtime::first_failure failed;
    try {
        const auto began = co_await drive.lifecycle(engine.start(
          timer, timer.deadlines(), catalog, {heard.sink(), {}, {}}, 0));
        lifecycle::succeeded(
          "a start after a crash in suspended walks' writes",
          began.failure.outcome());
        written = co_await streamed_tail_written(
          *engine, began, files, spec, segments, batches, drive);
    } catch (...) {
        failed.observe(std::current_exception());
    }
    failed.observe(co_await drive.lifecycle(engine->stop()));
    take(failed.outcome());
    co_return finished;
}

// A segment whose pinned footer is damaged before a long tail stops there: each
// PREPARE after it is reported a candidate, and the shard is not ready.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer,
  typename Crash>
seastar::future<> damaged_pin_before_streamed_tail(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  const engine_budgets& budgets,
  Driver drive,
  Timer& timer,
  Crash crash) {
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    co_await installation_contract::bootstrap(
      files, owner, spec, budgets.metadata, work, drive);
    const std::array devices{spec};
    const auto config = streamed_tail_configuration();
    const auto make = [&] {
        return made_engine<Clock>(files, owner, devices, spec, budgets, config);
    };
    constexpr std::uint32_t pinned = 24, after = 100;
    std::optional<std::uint64_t> footer;
    {
        lifecycle::told heard;
        auto engine = make();
        runtime::first_failure failed;
        bool crashed = false;
        try {
            const auto began = co_await drive.lifecycle(engine.start(
              timer, timer.deadlines(), {}, {heard.sink(), {}, {}}, 0));
            take(began.failure.outcome());
            shared_out<Clock>(*engine);
            auto& append = *engine->append();
            const auto target = take(
              co_await drive.lifecycle(
                engine->table()->create(lifecycle::creation(spec, 1), work)));
            for (std::uint32_t i = 0; i != pinned + after; ++i) {
                if (i == pinned) {
                    co_await appends::covered<Clock>(append, drive, timer);
                    static_cast<void>(take(
                      co_await drive.lifecycle(
                        engine->checkpoint()->request())));
                }
                const auto outcome = co_await appends::settle(
                  append.append(
                    target,
                    co_await appends::request(
                      appends::child_wire(100 + i, 1), budgets.appends, work),
                    work),
                  drive);
                const auto& receipt = appends::durable(outcome);
                if (i + 1 == pinned)
                    footer = receipt.block.records.bytes().end().value();
            }
            crashed = true;
            co_await crash(*engine);
        } catch (...) {
            failed.observe(std::current_exception());
        }
        if (!crashed) failed.observe(co_await drive.lifecycle(engine->stop()));
        take(failed.outcome());
    }
    const auto data = appends::segment_path(spec, 1);
    auto stored = co_await store_contract::read_all_bytes(files, data, drive);
    require(
      footer && stored.size() >= *footer + 64 && stored[*footer] != '\0',
      "the crash did not keep the pinned footer");
    std::fill_n(
      stored.begin() + static_cast<std::ptrdiff_t>(*footer), 64, '\0');
    co_await store_contract::write_bytes(files, data, stored, drive);
    lifecycle::told heard;
    auto engine = make();
    runtime::first_failure failed;
    try {
        const std::array catalog{listed(1)};
        const auto began = co_await drive.lifecycle(engine.start(
          timer, timer.deadlines(), catalog, {heard.sink(), {}, {}}, 0));
        lifecycle::succeeded(
          "a start over a damaged pin before a long tail",
          began.failure.outcome());
        require(
          began.state != engine_state::ready && began.candidates == after,
          "a start over a damaged pin did not report each PREPARE after it a "
          "candidate");
    } catch (...) {
        failed.observe(std::current_exception());
    }
    failed.observe(co_await drive.lifecycle(engine->stop()));
    take(failed.outcome());
}

// A start over held runs in many segments at once finds every batch intact
// under its run's footer and writes each again. Returns what it wrote back.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer,
  typename Crash,
  typename Step = unstepped>
seastar::future<std::string> held_runs_across_segments(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  const engine_budgets& budgets,
  start_bound restart,
  Driver drive,
  Timer& timer,
  std::uint32_t segments,
  std::uint32_t batches,
  std::optional<std::uint32_t> records,
  Crash crash,
  Step step = {},
  std::uint64_t* most = nullptr) {
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    co_await installation_contract::bootstrap(
      files, owner, spec, budgets.metadata, work, drive);
    const std::array devices{spec};
    // The one WAL file holds every PREPARE: a rotation's checkpoint would pass
    // the synced runs' PREPAREs.
    auto config = streamed_tail_configuration(segments);
    config.wal.capacity_bytes = std::max(
      config.wal.capacity_bytes,
      byte_count{std::uint64_t{segments} * batches * 4_KiB});
    if (records) config.merge.records = *records;
    std::vector<recovery_catalog_entry> catalog;
    for (std::uint32_t g = 1; g <= segments; ++g)
        catalog.push_back(listed(g));
    static_cast<void>(co_await streamed_tail_store<Clock>(
      files,
      owner,
      devices,
      spec,
      spec,
      budgets,
      drive,
      timer,
      config,
      segments,
      batches,
      true,
      crash));
    lifecycle::told heard;
    auto engine = made_engine<Clock>(
      files,
      owner,
      devices,
      spec,
      budgets,
      config,
      restart.shared<local_engine_fitting<Backend, Owner, Clock>>(
        budgets, config));
    std::string written;
    runtime::first_failure failed;
    try {
        const auto began = co_await stepped_start(
          engine, timer, catalog, heard, step, most, drive);
        lifecycle::succeeded(
          "a start over held runs in many segments", began.failure.outcome());
        require(
          began.state == engine_state::ready && began.recovered == segments
            && began.rewritten == segments * batches && began.materialized == 0,
          "a start over held runs in many segments did not write every batch "
          "again");
        written = co_await streamed_tail_written(
          *engine, began, files, spec, segments, batches, drive);
    } catch (...) {
        failed.observe(std::current_exception());
    }
    failed.observe(co_await drive.lifecycle(engine->stop()));
    take(failed.outcome());
    restart.require_kept(engine.lease());
    co_return written;
}

// A crash after a seal's publication and before its owner records it: the next
// start reports the segment found sealed with what its device holds, and the
// seal's extent opens and removes it.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer>
seastar::future<> found_sealed_reported(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  const engine_budgets& budgets,
  Driver drive,
  Timer& timer) {
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    co_await installation_contract::bootstrap(
      files, owner, spec, budgets.metadata, work, drive);
    const std::array devices{spec};
    const auto make = [&] {
        return made_engine<Clock>(
          files, owner, devices, spec, budgets, configuration());
    };
    const auto a = appends::context(1);
    std::optional<sealed_segment_expectation> own;
    std::optional<boundary_times> times;
    {
        lifecycle::told heard;
        auto engine = make();
        runtime::first_failure failed;
        try {
            const auto began = co_await drive.lifecycle(engine.start(
              timer, timer.deadlines(), {}, {heard.sink(), {}, {}}, 0));
            take(began.failure.outcome());
            shared_out<Clock>(*engine);
            auto& table = *engine->table();
            const auto target = take(
              co_await drive.lifecycle(
                table.create(lifecycle::creation(spec, 1), work)));
            co_await lifecycle::append_one<Clock>(
              *engine->append(),
              target,
              100,
              1,
              budgets.appends,
              work,
              drive,
              timer);
            const auto sealed = co_await drive.lifecycle(table.seal(a));
            take(sealed.failure.outcome());
            require(sealed.expected.get() != nullptr, "a seal kept nothing");
            own = *sealed.expected;
            times = sealed.times;
            // The crash comes before its owner records the seal.
            take(co_await drive.lifecycle(files.crash()));
        } catch (...) {
            failed.observe(std::current_exception());
        }
        static_cast<void>(co_await drive.lifecycle(engine->stop()));
        files.power_on();
        take(failed.outcome());
    }
    constexpr std::uint64_t floor = 9;
    {
        lifecycle::told heard;
        auto engine = make();
        runtime::first_failure failed;
        try {
            const std::array catalog{listed(1)};
            const auto began = co_await drive.lifecycle(engine.start(
              timer,
              timer.deadlines(),
              catalog,
              {heard.sink(), {}, {}},
              floor));
            take(began.failure.outcome());
            require(
              began.state == engine_state::ready && began.entries.size() == 1
                && began.entries[0].sealed && began.entries[0].covered
                && !began.entries[0].recovered
                && began.found_sealed.size() == 1,
              "a segment sealed before its owner recorded it was not "
              "reported sealed");
            const auto& found = began.found_sealed[0];
            auto decoded = decode_sealed_expectation(found.expected.bytes());
            require(
              decoded && lifecycle::same_expectation(*decoded, *own)
                && found.entry == 0 && times && found.times == *times
                && found.mark.cut() == floor + 1
                && found.mark.quiet() == began.head_start,
              "a segment found sealed is not reported with its seal's own "
              "expectation, times and the mark a start gives");
        } catch (...) {
            failed.observe(std::current_exception());
        }
        failed.observe(co_await drive.lifecycle(engine->stop()));
        take(failed.outcome());
    }
    lifecycle::told heard;
    auto engine = make();
    runtime::first_failure failed;
    try {
        auto held = listed(1);
        held.sealed = own->generation;
        const std::array catalog{held};
        const auto began = co_await drive.lifecycle(engine.start(
          timer, timer.deadlines(), catalog, {heard.sink(), {}, {}}, floor));
        take(began.failure.outcome());
        require(
          began.state == engine_state::ready && began.found_sealed.size() == 0
            && began.entries[0].sealed && began.entries[0].covered,
          "a segment its owner holds sealed was reported again");
        auto& table = *engine->table();
        {
            auto session = take(
              co_await drive.lifecycle(table.open_session(
                a, lifecycle::sight(200), budgets.readers, work, &*own)));
            const auto whole = co_await lifecycle::read_all(
              session, 100, drive);
            require(
              lifecycle::begins(whole, {100}),
              "a segment found sealed did not read through its expectation");
        }
        const auto gone = co_await drive.lifecycle(
          table.remove({a, own->extent}, &*own));
        take(gone.failure.outcome());
        require(
          gone.verdict == authorization_verdict::authorized && gone.gone,
          "a segment found sealed was not removed by its seal's extent");
    } catch (...) {
        failed.observe(std::current_exception());
    }
    failed.observe(co_await drive.lifecycle(engine->stop()));
    take(failed.outcome());
}

// A recovered seal that fails after its decision is durable leaves the decision
// for the next start, which carries it out before its merge, reading no WAL
// file. `found` says whether the data file's next write fails; `watched`
// reports the WAL reads of that span.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer,
  typename Found,
  typename Watched>
seastar::future<> recovered_decision_carried_at_start(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  const engine_budgets& budgets,
  Driver drive,
  Timer& timer,
  Found found,
  Watched& watched) {
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    co_await installation_contract::bootstrap(
      files, owner, spec, budgets.metadata, work, drive);
    const std::array devices{spec};
    const auto make = [&] {
        return made_engine<Clock>(
          files, owner, devices, spec, budgets, wal_placed());
    };
    const auto a = appends::context(1);
    const auto paths = take(local_paths::make(spec.root));
    const auto data = take(paths.segment_file(
      0, {a.segment(), a.generation()}, local_segment_file::data));
    const std::array catalog{listed(1)};
    {
        lifecycle::told heard;
        auto engine = make();
        runtime::first_failure failed;
        try {
            const auto began = co_await drive.lifecycle(engine.start(
              timer, timer.deadlines(), {}, {heard.sink(), {}, {}}, 0));
            take(began.failure.outcome());
            shared_out<Clock>(*engine);
            const auto target = take(
              co_await drive.lifecycle(
                engine->table()->create(lifecycle::creation(spec, 1), work)));
            for (std::uint64_t logical = 100; logical != 103; ++logical)
                co_await lifecycle::append_one<Clock>(
                  *engine->append(),
                  target,
                  logical,
                  1,
                  budgets.appends,
                  work,
                  drive,
                  timer);
        } catch (...) {
            failed.observe(std::current_exception());
        }
        failed.observe(co_await drive.lifecycle(engine->stop()));
        take(failed.outcome());
    }
    std::optional<recovery_decision_record> decision;
    std::optional<segment_recovered_boundary> boundary;
    bool armed = false;
    {
        lifecycle::told heard;
        auto engine = make();
        runtime::first_failure failed;
        try {
            const auto began = co_await drive.lifecycle(engine.start(
              timer, timer.deadlines(), catalog, {heard.sink(), {}, {}}, 0));
            take(began.failure.outcome());
            auto& table = *engine->table();
            boundary = table.recovered_boundary(a);
            require(
              began.state == engine_state::ready && began.recovered == 1
                && boundary,
              "a restart did not take in its unsealed segment at R");
            armed = found(data);
            const auto sealed = co_await drive.lifecycle(
              table.seal_recovered(a, boundary->file_end, 7));
            if (!armed) {
                lifecycle::succeeded(
                  "a recovered seal", sealed.failure.outcome());
            } else {
                require(
                  sealed.decided
                    && sealed.decided->status
                         == recovery_decision_status::created
                    && sealed.decided->record.value.prepare_digest
                         == empty_suffix_plan(a, boundary->file_end)
                    && !sealed.sealed && !sealed.expected
                    && sealed.failure.failed()
                    && table.life(a) == segment_life::recovering,
                  "a recovered seal whose write failed after its decision "
                  "did not leave the decision and the segment recovering");
                decision = sealed.decided->record;
                take(co_await drive.lifecycle(files.crash()));
            }
        } catch (...) {
            failed.observe(std::current_exception());
        }
        const auto stopped = co_await drive.lifecycle(engine->stop());
        if (armed)
            files.power_on();
        else
            failed.observe(stopped);
        take(failed.outcome());
    }
    if (!armed) co_return;
    watched.watch(spec, data);
    lifecycle::told heard;
    auto engine = make();
    runtime::first_failure failed;
    try {
        const auto began = co_await drive.lifecycle(engine.start(
          timer, timer.deadlines(), catalog, {heard.sink(), {}, {}}, 0));
        const auto read = watched.reads();
        take(began.failure.outcome());
        require(
          began.state == engine_state::ready && began.executed == 1
            && began.sealing == 0 && began.recovered == 0
            && began.entries.size() == 1 && began.entries[0].executed
            && began.entries[0].sealed && began.entries[0].covered,
          "a start did not carry out the decision a failed recovered seal "
          "left");
        require(
          read.has_value(),
          "a start's execution of a recovered seal's decision was not seen "
          "from its first write to its first write of the segment");
        require(
          *read == 0,
          "a start's execution of a recovered seal's decision read the WAL");
        require(
          began.found_sealed.size() == 1 && began.found_sealed[0].entry == 0,
          "a segment the start sealed was not reported with what its device "
          "holds");
        const auto expected = decode_sealed_expectation(
          began.found_sealed[0].expected.bytes());
        require(
          expected
            && expected->extent.coverage.logical().end()
                 == boundary->logical_end
            && expected->extent.coverage.bytes().end() <= boundary->file_end,
          "a recovered seal's decision was not carried out at R");
        require(
          !take(
            co_await drive.lifecycle(files.exists(take(paths.sequence_file(
              0,
              local_sequence_file::decision,
              decision->pin.sequence.value()))))),
          "a carried-out decision was not retired");
        auto session = take(
          co_await drive.lifecycle(engine->table()->open_session(
            a, lifecycle::sight(200), budgets.readers, work, &*expected)));
        const auto whole = co_await lifecycle::read_all(session, 100, drive);
        require(
          lifecycle::begins(whole, {100, 101, 102})
            && whole.stop == segment_read_stop::end_of_segment,
          "a reported batch did not read back after the start sealed its "
          "segment");
    } catch (...) {
        failed.observe(std::current_exception());
    }
    failed.observe(co_await drive.lifecycle(engine->stop()));
    take(failed.outcome());
}

// The owners a restart takes in as recovering number twice the writable bound,
// so two crashes in a row leave nothing a start cannot take in.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer>
seastar::future<> two_crashes_taken_in(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  const engine_budgets& budgets,
  Driver drive,
  Timer& timer) {
    using engine_type = local_engine<Backend, Owner, Clock>;
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    co_await installation_contract::bootstrap(
      files, owner, spec, budgets.metadata, work, drive);
    const std::array devices{spec};
    const auto life = [&](
                        std::span<const recovery_catalog_entry> catalogued,
                        auto body) -> seastar::future<> {
        lifecycle::told heard;
        auto engine = made_engine<Clock>(
          files, owner, devices, spec, budgets, configuration());
        runtime::first_failure failed;
        try {
            const auto began = co_await drive.lifecycle(engine.start(
              timer, timer.deadlines(), catalogued, {heard.sink(), {}, {}}, 0));
            take(began.failure.outcome());
            co_await body(*engine, began);
            take(co_await drive.lifecycle(files.crash()));
        } catch (...) {
            failed.observe(std::current_exception());
        }
        static_cast<void>(co_await drive.lifecycle(engine->stop()));
        files.power_on();
        take(failed.outcome());
    };
    const auto written =
      [&](engine_type& engine, std::uint64_t first) -> seastar::future<> {
        shared_out<Clock>(engine);
        for (auto generation = first; generation != first + 2; ++generation) {
            const auto target = take(
              co_await drive.lifecycle(engine.table()->create(
                lifecycle::creation(spec, generation), work)));
            co_await lifecycle::append_one<Clock>(
              *engine.append(),
              target,
              100,
              generation,
              budgets.appends,
              work,
              drive,
              timer);
        }
    };
    co_await life({}, [&](engine_type& engine, const engine_start& began) {
        require(
          began.state == engine_state::ready && began.segments == 2,
          "a store that was never used did not start with two writable "
          "segments");
        return written(engine, 1);
    });
    const std::array twice{listed(1), listed(2)};
    co_await life(twice, [&](engine_type& engine, const engine_start& began) {
        require(
          began.state == engine_state::ready && began.recovered == 2
            && began.adoptable == 0,
          "a start after one crash did not take in both unsealed segments");
        return written(engine, 3);
    });
    const std::array all{listed(1), listed(2), listed(3), listed(4)};
    lifecycle::told heard;
    auto engine = made_engine<Clock>(
      files, owner, devices, spec, budgets, configuration());
    runtime::first_failure failed;
    try {
        const auto began = co_await drive.lifecycle(engine.start(
          timer, timer.deadlines(), all, {heard.sink(), {}, {}}, 0));
        take(began.failure.outcome());
        bool every = began.entries.size() == all.size();
        for (std::uint32_t i = 0; every && i != began.entries.size(); ++i)
            every = began.entries[i].recovered && !began.entries[i].adoptable
                    && engine->table()->life(appends::context(i + 1))
                         == segment_life::recovering;
        require(
          began.state == engine_state::ready && began.recovered == 4
            && began.adoptable == 0
            && segment_table_test_access::adoptions(*engine->table()) == 0
            && every,
          "a start after two crashes in a row did not take in every unsealed "
          "segment at once");
    } catch (...) {
        failed.observe(std::current_exception());
    }
    failed.observe(co_await drive.lifecycle(engine->stop()));
    take(failed.outcome());
}

// A failure seal that reads the WAL holds its decision's cutoff for as long as
// the decision may still be carried out: through a failed attempt, a forced
// checkpoint and a stop, to its sealed publication.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer,
  typename Found,
  typename Crash = std::nullptr_t>
seastar::future<> failure_seal_attempt_keeps_cutoff(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  const engine_budgets& budgets,
  Driver drive,
  Timer& timer,
  Found found,
  bool stopped,
  Crash crash = nullptr) {
    constexpr bool crashes = !std::is_same_v<Crash, std::nullptr_t>;
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    co_await installation_contract::bootstrap(
      files, owner, spec, budgets.metadata, work, drive);
    const std::array devices{spec};
    const auto make = [&] {
        return made_engine<Clock>(
          files, owner, devices, spec, budgets, wal_placed());
    };
    const auto a = appends::context(1);
    const auto paths = take(local_paths::make(spec.root));
    const auto data = take(paths.segment_file(
      0, {a.segment(), a.generation()}, local_segment_file::data));
    std::optional<recovery_decision_record> decision;
    runtime::file_position end;
    bool armed = false, crashed = false;
    {
        lifecycle::told heard;
        auto engine = make();
        runtime::first_failure failed;
        try {
            const auto began = co_await drive.lifecycle(engine.start(
              timer, timer.deadlines(), {}, {heard.sink(), {}, {}}, 0));
            take(began.failure.outcome());
            shared_out<Clock>(*engine);
            auto& table = *engine->table();
            auto& checkpoint = *engine->checkpoint();
            checkpoint.release_marks();
            static_cast<void>(
              take(co_await drive.lifecycle(checkpoint.request())));
            const auto target = take(
              co_await drive.lifecycle(
                table.create(lifecycle::creation(spec, 1), work)));
            for (std::uint64_t logical = 100; logical != 102; ++logical)
                co_await lifecycle::append_one<Clock>(
                  *engine->append(),
                  target,
                  logical,
                  1,
                  budgets.appends,
                  work,
                  drive,
                  timer);
            require(
              table.fail(
                a,
                lifecycle::file_failure_of(
                  runtime::file_failure_detail::no_space))
                == std::optional{segment_failure_kind::space},
              "a segment that met no space did not fail for its space");
            co_await lifecycle::left_append_owner<Clock>(
              table, a, drive, timer);
            end = *table.failed_boundary(a)->sealable;
            require(
              co_await lifecycle::eventually<Clock>(
                drive, timer, [&] { return !checkpoint.running(); }),
              "a checkpoint run did not end");
            const auto before = checkpoint.end();
            armed = found(data);
            const auto attempt = co_await drive.lifecycle(
              table.seal_failed(a, end, 1));
            if (!armed) {
                lifecycle::succeeded(
                  "a failure seal", attempt.failure.outcome());
            } else {
                require(
                  attempt.decided
                    && attempt.decided->status
                         == recovery_decision_status::created
                    && attempt.decided->record.value.prepare_digest
                         != empty_suffix_plan(a, end)
                    && !attempt.sealed && !attempt.expected
                    && attempt.failure.failed() && attempt.room_wanted
                    && table.life(a) == segment_life::failed,
                  "a failure seal whose first write met no space did not "
                  "leave its decision and its segment failed");
                decision = attempt.decided->record;
                require(
                  before && checkpoint.holds() == 1,
                  "a failure seal's owner did not hold the cutoff after an "
                  "attempt that failed after its decision");
                if (!stopped) {
                    checkpoint.release_marks();
                    static_cast<void>(
                      take(co_await drive.lifecycle(checkpoint.request())));
                    require(
                      checkpoint.end() == before && checkpoint.holds() == 1,
                      "a checkpoint between a failure seal's attempt and its "
                      "retry moved the cutoff its decision was classified "
                      "from");
                    const auto again = co_await drive.lifecycle(
                      table.seal_failed(a, end, 1));
                    lifecycle::succeeded(
                      "a failure seal asked again", again.failure.outcome());
                    require(
                      again.decided
                        && again.decided->record.pin == decision->pin
                        && again.sealed && again.sealed->seal.extent
                        && again.sealed->seal.extent->coverage.bytes().end()
                             == end
                        && again.expected
                        && table.life(a) == segment_life::sealed
                        && checkpoint.holds() == 0 && !checkpoint.kept(),
                      "a failure seal asked again with room did not carry "
                      "out its decision at the decided end, or kept its "
                      "hold");
                    if constexpr (crashes) {
                        crashed = true;
                        co_await crash(*engine);
                    }
                }
            }
        } catch (...) {
            failed.observe(std::current_exception());
        }
        if (!crashed) failed.observe(co_await drive.lifecycle(engine->stop()));
        take(failed.outcome());
    }
    if (crashed) {
        lifecycle::told heard;
        auto engine = make();
        runtime::first_failure failed;
        try {
            const std::array catalog{listed(1)};
            const auto began = co_await drive.lifecycle(engine.start(
              timer, timer.deadlines(), catalog, {heard.sink(), {}, {}}, 0));
            take(began.failure.outcome());
            require(
              began.state == engine_state::ready
                && began.found_sealed.size() == 1,
              "a start after the crash did not find the segment sealed");
            const auto found_sealed = decode_sealed_expectation(
              began.found_sealed[0].expected.bytes());
            require(
              found_sealed
                && found_sealed->extent.coverage.bytes().end() == end,
              "the segment was not sealed at the decided end");
            auto session = take(
              co_await drive.lifecycle(engine->table()->open_session(
                a,
                lifecycle::sight(200),
                budgets.readers,
                work,
                &*found_sealed)));
            const auto whole = co_await lifecycle::read_all(
              session, 100, drive);
            require(
              lifecycle::begins(whole, {100, 101})
                && whole.stop == segment_read_stop::end_of_segment,
              "a batch below the decided end did not read back after the "
              "crash that followed a seal asked again");
        } catch (...) {
            failed.observe(std::current_exception());
        }
        failed.observe(co_await drive.lifecycle(engine->stop()));
        take(failed.outcome());
        co_return;
    }
    if (!armed || !stopped) co_return;
    lifecycle::told heard;
    auto engine = make();
    runtime::first_failure failed;
    try {
        const std::array catalog{listed(1)};
        const auto began = co_await drive.lifecycle(engine.start(
          timer, timer.deadlines(), catalog, {heard.sink(), {}, {}}, 0));
        require(
          !began.failure.failed() && began.state == engine_state::ready
            && began.executed == 1 && began.sealing == 0
            && began.entries.size() == 1 && began.entries[0].executed
            && began.entries[0].sealed && began.found_sealed.size() == 1,
          "a start did not carry out the decision a failure seal's failed "
          "attempt left");
        const auto found_sealed = decode_sealed_expectation(
          began.found_sealed[0].expected.bytes());
        require(
          found_sealed && found_sealed->extent.coverage.bytes().end() == end,
          "the segment was not sealed at the decided end");
        require(
          !take(
            co_await drive.lifecycle(files.exists(take(paths.sequence_file(
              0,
              local_sequence_file::decision,
              decision->pin.sequence.value()))))),
          "a carried-out decision was not retired");
        auto session = take(
          co_await drive.lifecycle(engine->table()->open_session(
            a, lifecycle::sight(200), budgets.readers, work, &*found_sealed)));
        const auto whole = co_await lifecycle::read_all(session, 100, drive);
        require(
          lifecycle::begins(whole, {100, 101}),
          "a batch below the decided end did not read back");
    } catch (...) {
        failed.observe(std::current_exception());
    }
    failed.observe(co_await drive.lifecycle(engine->stop()));
    take(failed.outcome());
}

// A seal of a recovered segment takes a place among the open sealed owners as a
// live seal does, a try, never a wait; the table never holds more open sealed
// owners than its bound.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer>
seastar::future<> recovered_seals_take_sealed_places(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  const engine_budgets& budgets,
  Driver drive,
  Timer& timer) {
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    co_await installation_contract::bootstrap(
      files, owner, spec, budgets.metadata, work, drive);
    const std::array devices{spec};
    const auto make = [&](local_engine_config config) {
        return made_engine<Clock>(files, owner, devices, spec, budgets, config);
    };
    const auto written = [&](
                           std::span<const recovery_catalog_entry> catalogued,
                           std::uint64_t first) -> seastar::future<> {
        lifecycle::told heard;
        auto engine = make(configuration());
        runtime::first_failure failed;
        try {
            const auto began = co_await drive.lifecycle(engine.start(
              timer, timer.deadlines(), catalogued, {heard.sink(), {}, {}}, 0));
            take(began.failure.outcome());
            require(
              began.state == engine_state::ready
                && began.recovered == catalogued.size(),
              "a start did not take in the segments a stop left unsealed");
            shared_out<Clock>(*engine);
            for (auto generation = first; generation != first + 2;
                 ++generation) {
                const auto target = take(
                  co_await drive.lifecycle(engine->table()->create(
                    lifecycle::creation(spec, generation), work)));
                co_await lifecycle::append_one<Clock>(
                  *engine->append(),
                  target,
                  100,
                  generation,
                  budgets.appends,
                  work,
                  drive,
                  timer);
            }
        } catch (...) {
            failed.observe(std::current_exception());
        }
        failed.observe(co_await drive.lifecycle(engine->stop()));
        take(failed.outcome());
    };
    co_await written({}, 1);
    const std::array two{listed(1), listed(2)};
    co_await written(two, 3);
    auto narrow = configuration();
    narrow.table.maximum_writable = 1;
    narrow.table.maximum_open_sealed = 1;
    const std::array all{listed(1), listed(2), listed(3), listed(4)};
    lifecycle::told heard;
    auto engine = make(narrow);
    runtime::first_failure failed;
    try {
        const auto began = co_await drive.lifecycle(engine.start(
          timer, timer.deadlines(), all, {heard.sink(), {}, {}}, 0));
        take(began.failure.outcome());
        auto& table = *engine->table();
        require(
          began.state == engine_state::ready && began.recovered == 2
            && began.adoptable == 2
            && segment_table_test_access::adoptions(table) == 2,
          "a start with a narrower bound did not keep the rest for places");
        const auto context = [](std::uint64_t generation) {
            return appends::context(generation);
        };
        const auto open_sealed = [&] {
            std::uint32_t open = 0;
            for (std::uint64_t generation = 1; generation != 5; ++generation)
                if (table.life(context(generation)) == segment_life::sealed)
                    ++open;
            return open;
        };
        std::vector<seastar::lw_shared_ptr<const sealed_segment_expectation>>
          expected(4);
        // A seal that finds no place begins its owner's close as it answers.
        const auto seal =
          [&](std::uint64_t generation, bool placed) -> seastar::future<> {
            const auto boundary = table.recovered_boundary(context(generation));
            require(
              boundary.has_value(), "a segment taken in has no recovered R");
            const auto sealed = co_await drive.lifecycle(table.seal_recovered(
              context(generation), boundary->file_end, 100 + generation));
            lifecycle::succeeded("a recovered seal", sealed.failure.outcome());
            require(
              sealed.sealed && sealed.expected,
              "a recovered segment did not seal at R");
            expected[generation - 1] = sealed.expected;
            require(
              !placed || open_sealed() <= 1,
              "the table held more open sealed owners than its bound");
        };
        co_await seal(1, true);
        require(
          table.life(context(1)) == segment_life::sealed,
          "a recovered seal with a place free did not keep its owner open");
        require(
          co_await lifecycle::eventually<Clock>(
            drive,
            timer,
            [&] { return table.life(context(3)) == segment_life::recovering; }),
          "a kept segment was not taken in once a recovered seal left its "
          "place");
        {
            auto in_use = take(
              co_await drive.lifecycle(table.open_session(
                context(1), lifecycle::sight(200), budgets.readers, work)));
            co_await seal(2, false);
            require(
              co_await lifecycle::eventually<Clock>(
                drive, timer, [&] { return !table.life(context(2)); }),
              "a recovered seal with no place did not close its owner once "
              "sealed");
            require(
              table.life(context(1)) == segment_life::sealed
                && open_sealed() <= 1,
              "a recovered seal with no place let go of an owner in use");
            require(
              co_await lifecycle::eventually<Clock>(
                drive,
                timer,
                [&] {
                    return table.life(context(4)) == segment_life::recovering;
                }),
              "the second kept segment was not taken in once a place freed");
        }
        {
            auto cold = take(
              co_await drive.lifecycle(table.open_session(
                context(2),
                lifecycle::sight(200),
                budgets.readers,
                work,
                expected[1].get())));
            const auto whole = co_await lifecycle::read_all(cold, 100, drive);
            require(
              lifecycle::begins(whole, {100}) && open_sealed() <= 1,
              "a recovered segment closed once sealed did not open cold "
              "from its expectation");
        }
        co_await seal(3, true);
        co_await seal(4, true);
        require(
          segment_table_test_access::adoptions(table) == 0
            && open_sealed() == 1,
          "the segments kept for places were not all taken in and sealed");
    } catch (...) {
        failed.observe(std::current_exception());
    }
    failed.observe(co_await drive.lifecycle(engine->stop()));
    take(failed.outcome());
}

// A discard decision is retired once no durable checkpoint can carry it: one a
// run's cut took waits until a cut taken after its segment's cover is adopted.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer>
seastar::future<> discard_retired_by_checkpoint(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  const engine_budgets& budgets,
  Driver drive,
  Timer& timer) {
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    co_await installation_contract::bootstrap(
      files, owner, spec, budgets.metadata, work, drive);
    const std::array devices{spec};
    lifecycle::told heard;
    auto engine = made_engine<Clock>(
      files, owner, devices, spec, budgets, configuration());
    runtime::first_failure failed;
    try {
        const auto began = co_await drive.lifecycle(engine.start(
          timer, timer.deadlines(), {}, {heard.sink(), {}, {}}, 0));
        take(began.failure.outcome());
        shared_out<Clock>(*engine);
        runtime::first_failure memory;
        memory.observe(std::make_exception_ptr(std::bad_alloc{}));
        const auto sealed = co_await lifecycle::failure_sealed<Clock>(
          *engine->table(),
          *engine->append(),
          spec,
          budgets.appends,
          work,
          drive,
          timer,
          1,
          memory);
        require(
          sealed.decided && sealed.decided->record.pin.sequence.value() == 1,
          "a failure seal did not take the first decision");
        const auto discarded = appends::context(7);
        const local_recovery_decision value{
          take(
            local_wal_cursor::make(
              local_wal_high{}.checked_advance(1)->incarnation().value(),
              runtime::file_position{4096})),
          codec::immutable_object_digest{codec::content_digest{}},
          discarded,
          runtime::file_position{8192},
          local_recovery_action::discard,
          7};
        const auto path = co_await planted_decision(
          files, spec, 2, value, drive);
        const recovery_decision_record held{
          {take(local_decision_sequence::make(2)),
           codec::immutable_object_digest{codec::content_digest{}},
           byte_count{4096}},
          value};
        auto& checkpoint = *engine->checkpoint();
        require(
          co_await lifecycle::eventually<Clock>(
            drive, timer, [&] { return !checkpoint.running(); }),
          "a checkpoint run did not end");
        take(checkpoint.hold(held));
        take(checkpoint.cover(
          local_object_publication{
            discarded, local_object_state::sealed, std::nullopt, {}}));
        require(
          checkpoint.pins().retiring() == 1
            && checkpoint.pins().next_retirable(0)
                 == std::optional<std::uint64_t>{2}
            && take(co_await drive.lifecycle(files.exists(path))),
          "a covered discard no cut took was not waiting to be retired");
        const auto before = take(
          co_await drive.lifecycle(checkpoint.request()));
        require(
          checkpoint.pins().retiring() == 0
            && !take(co_await drive.lifecycle(files.exists(path))),
          "the checkpoint owner's run did not retire the discard");

        require(
          before.end.position().value() > 4096,
          "the durable cutoff is not past the WAL's first block");
        const auto kept = appends::context(8);
        const local_recovery_decision carried{
          take(
            local_wal_cursor::make(
              before.end.incarnation(), runtime::file_position{4096})),
          codec::immutable_object_digest{codec::content_digest{}},
          kept,
          runtime::file_position{8192},
          local_recovery_action::discard,
          8};
        const auto carried_path = co_await planted_decision(
          files, spec, 3, carried, drive);
        take(checkpoint.hold(
          recovery_decision_record{
            {take(local_decision_sequence::make(3)),
             codec::immutable_object_digest{codec::content_digest{}},
             byte_count{4096}},
            carried}));
        const auto carries = [&checkpoint] {
            return std::ranges::count_if(
                     checkpoint.pins().entries(),
                     [](const local_checkpoint_entry& entry) {
                         return entry.disposition
                                  == local_checkpoint_disposition::
                                    authorized_discard
                                && entry.locator == 3;
                     })
                   == 1;
        };
        checkpoint.release_marks();
        take(co_await drive.lifecycle(checkpoint.request()));
        require(
          co_await lifecycle::eventually<Clock>(
            drive, timer, [&] { return !checkpoint.running(); }),
          "a checkpoint run did not end");
        require(
          carries() && checkpoint.pins().retiring() == 0
            && take(co_await drive.lifecycle(files.exists(carried_path))),
          "a discard a run's cut took was not carried, or was retired");
        take(checkpoint.cover(
          local_object_publication{
            kept, local_object_state::sealed, std::nullopt, {}}));
        require(
          !carries() && checkpoint.pins().retiring() == 1
            && checkpoint.pins().next_retirable(0) == std::nullopt
            && take(co_await drive.lifecycle(files.exists(carried_path))),
          "a covered discard the durable checkpoint carries was not waiting "
          "for a later cut");
        const auto later = take(co_await drive.lifecycle(checkpoint.let_go()));
        require(
          later.published && checkpoint.pins().retiring() == 0
            && !take(co_await drive.lifecycle(files.exists(carried_path))),
          "a cut adopted after the cover did not retire the carried discard");
    } catch (...) {
        failed.observe(std::current_exception());
    }
    failed.observe(co_await drive.lifecycle(engine->stop()));
    take(failed.outcome());
}

// What a shard tells of its durable checkpoints, kept in a table made before
// any is told: nothing is allocated when one is.
struct checkpoints_told final {
    std::array<std::optional<checkpoint_mark>, 256> marks{};
    std::size_t count{0};
    [[nodiscard]] checkpoint_sink sink() {
        return [this](const checkpoint_mark& told) noexcept {
            if (count != marks.size()) marks[count] = told;
            ++count;
        };
    }
    [[nodiscard]] std::size_t size() const noexcept {
        return std::min(count, marks.size());
    }
    [[nodiscard]] const checkpoint_mark& last() const {
        require(size() != 0, "no checkpoint was told");
        return *marks[size() - 1];
    }
    // Every cut told is above `floor`, each above the one before it.
    [[nodiscard]] bool above(std::uint64_t floor) const noexcept {
        for (std::size_t i = 0; i != size(); ++i) {
            if (marks[i]->cut <= floor) return false;
            floor = marks[i]->cut;
        }
        return true;
    }
};

// A shard tells each durable checkpoint once, numbering its cuts above its
// start's floor, and lets a sealed segment's restart mark go with the first
// checkpoint that passes it; the tell allocates nothing.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer>
seastar::future<> restart_marks_told(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  const engine_budgets& budgets,
  Driver drive,
  Timer& timer) {
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    co_await installation_contract::bootstrap(
      files, owner, spec, budgets.metadata, work, drive);
    const std::array devices{spec};
    const auto a = appends::context(1);
    const auto b = appends::context(2);
    const auto make = [&] {
        return made_engine<Clock>(
          files, owner, devices, spec, budgets, configuration());
    };
    constexpr std::uint64_t floor = 6;
    std::uint64_t newest = 0;
    {
        lifecycle::told heard;
        checkpoints_told told;
        auto engine = make();
        runtime::first_failure failed;
        try {
            const auto began = co_await drive.lifecycle(engine.start(
              timer,
              timer.deadlines(),
              {},
              {heard.sink(), {}, {}, told.sink()},
              floor));
            take(began.failure.outcome());
            shared_out<Clock>(*engine);
            auto& table = *engine->table();
            const auto first = take(
              co_await drive.lifecycle(
                table.create(lifecycle::creation(spec, 1), work)));
            co_await lifecycle::append_one<Clock>(
              *engine->append(),
              first,
              100,
              1,
              budgets.appends,
              work,
              drive,
              timer);
            engine->checkpoint()->release_marks();
            require(
              co_await lifecycle::eventually<Clock>(
                drive, timer, [&] { return told.size() != 0; })
                && told.marks[0]->cut == floor + 1 && told.above(floor)
                && table.restart_names(a)
                && std::ranges::any_of(
                  engine->checkpoint()->pins().entries(),
                  [&](const local_checkpoint_entry& entry) {
                      return entry.segment == a;
                  }),
              "the first durable checkpoint was not told, was not numbered "
              "above its start's floor, or did not pin the segment");
            const auto sealed = co_await drive.lifecycle(table.seal(a));
            take(sealed.failure.outcome());
            require(
              sealed.mark && sealed.mark->quiet()
                && sealed.mark->cut() > told.last().cut
                && table.restart_names(a)
                && segment_table_test_access::unpassed_marks(table) == 1,
              "a sealed segment the durable checkpoint carries was not marked "
              "with a cut after it");
            const auto mark = *sealed.mark;
            const auto released = take(
              co_await drive.lifecycle(engine->checkpoint()->let_go()));
            const auto owner_context = spec.shard_owner(0).value();
            require(
              released.published && told.above(floor)
                && told.last().passes(mark, owner_context)
                && !table.restart_names(a)
                && segment_table_test_access::unpassed_marks(table) == 0,
              "the checkpoint that let go of a sealed segment did not pass "
              "its mark, or the table kept its place");
            shared_out<Clock>(*engine);
            const auto second = take(
              co_await drive.lifecycle(
                table.create(lifecycle::creation(spec, 2), work)));
            co_await lifecycle::append_one<Clock>(
              *engine->append(),
              second,
              100,
              2,
              budgets.appends,
              work,
              drive,
              timer);
            const auto before = told.size();
            const auto unpinned = co_await drive.lifecycle(table.seal(b));
            take(unpinned.failure.outcome());
            require(
              unpinned.mark && unpinned.mark->quiet()
                && (told.size() != before || unpinned.mark->cut() == 0)
                && segment_table_test_access::unpassed_marks(table) == 1,
              "a segment no checkpoint pinned was marked as one a checkpoint "
              "carries");
            take(co_await drive.lifecycle(table.close_segment(b)));
            require(!table.life(b), "a closed sealed owner stayed");
            const auto told_before = told.size();
            engine->checkpoint()->release_marks();
            require(
              co_await lifecycle::eventually<Clock>(
                drive, timer, [&] { return told.size() != told_before; })
                && segment_table_test_access::unpassed_marks(table) == 0
                && told.last().passes(*unpinned.mark, owner_context),
              "a segment sealed before any checkpoint pinned it was not "
              "released by the checkpoint whose cutoff passed it");
        } catch (...) {
            failed.observe(std::current_exception());
        }
        failed.observe(co_await drive.lifecycle(engine->stop()));
        take(failed.outcome());
        require(told.above(floor), "a stop's checkpoint was told below");
        newest = told.last().cut;
    }
    {
        lifecycle::told heard;
        checkpoints_told told;
        auto engine = make();
        runtime::first_failure failed;
        try {
            const std::array catalog{listed(1), listed(2)};
            const auto began = co_await drive.lifecycle(engine.start(
              timer,
              timer.deadlines(),
              catalog,
              {heard.sink(), {}, {}, told.sink()},
              newest));
            take(began.failure.outcome());
            require(
              began.state == engine_state::ready && began.restarted
                && told.size() != 0 && told.marks[0]->cut == newest + 1
                && told.above(newest)
                && segment_table_test_access::unpassed_marks(*engine->table())
                     == 0,
              "a restart's own checkpoint did not follow the floor, or did "
              "not pass the sealed segments its catalog lists");
            shared_out<Clock>(*engine);
            auto& table = *engine->table();
            const auto c = appends::context(3);
            const auto third = take(
              co_await drive.lifecycle(
                table.create(lifecycle::creation(spec, 3), work)));
            co_await lifecycle::append_one<Clock>(
              *engine->append(),
              third,
              100,
              3,
              budgets.appends,
              work,
              drive,
              timer);
            const auto sealed = co_await drive.lifecycle(table.seal(c));
            take(sealed.failure.outcome());
            require(
              segment_table_test_access::unpassed_marks(table) == 1
                && sealed.mark,
              "a sealed segment's mark was not kept");
            const checkpoint_mark everything{
              told.last().cut + 100, take(engine->append()->wal_end())};
            const auto heard_before = told.count;
            auto& injector = seastar::memory::local_failure_injector();
            const auto mallocs = seastar::memory::stats().mallocs();
            injector.fail_after(0);
            local_engine_test_access::checkpointed(*engine, everything);
            const bool injected = injector.failed();
            injector.cancel();
            const auto allocated = seastar::memory::stats().mallocs() - mallocs;
#if defined(SEASTAR_DEFAULT_ALLOCATOR)
            // The system allocator keeps no count.
            const bool counted = false;
#else
            const bool counted = true;
#endif
            std::printf(
              "a checkpoint told: %" PRIu64 " allocations\n",
              static_cast<std::uint64_t>(allocated));
            require(
              !injected && (!counted || allocated == 0)
                && told.count == heard_before + 1
                && segment_table_test_access::unpassed_marks(table) == 0,
              "telling a durable checkpoint allocated, or was not heard");
        } catch (...) {
            failed.observe(std::current_exception());
        }
        failed.observe(co_await drive.lifecycle(engine->stop()));
        take(failed.outcome());
    }
}

// A shard asks for a checkpoint once a quarter of its restart catalog's room
// for sealed segments holds marks, so a run of seals never finds the room full.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer>
seastar::future<> restart_mark_cadence(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  const engine_budgets& budgets,
  Driver drive,
  Timer& timer,
  std::uint32_t rolls,
  bool counted) {
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    co_await installation_contract::bootstrap(
      files, owner, spec, budgets.metadata, work, drive);
    const std::array devices{spec};
    auto config = configuration();
    config.table.maximum_prepared = config.table.maximum_writable;
    constexpr std::uint32_t room = 4;
    config.table.maximum_restart_catalog = static_cast<std::uint32_t>(
      config.table.listed_unsealed() + room);
    lifecycle::told heard;
    checkpoints_told told;
    auto engine = made_engine<Clock>(
      files, owner, devices, spec, budgets, config);
    runtime::first_failure failed;
    try {
        const auto began = co_await drive.lifecycle(engine.start(
          timer,
          timer.deadlines(),
          {},
          {heard.sink(), {}, {}, told.sink()},
          0));
        take(began.failure.outcome());
        shared_out<Clock>(*engine);
        auto& table = *engine->table();
        std::uint32_t peak = 0;
        for (std::uint32_t generation = 1; generation <= rolls; ++generation) {
            // A sample of the device as fresh as a shard's sampler keeps it.
            shared_out<Clock>(*engine);
            const auto target = take(
              co_await drive.lifecycle(
                table.create(lifecycle::creation(spec, generation), work)));
            co_await lifecycle::append_one<Clock>(
              *engine->append(),
              target,
              100,
              generation,
              budgets.appends,
              work,
              drive,
              timer);
            const auto sealed = co_await drive.lifecycle(
              table.seal(appends::context(generation)));
            take(sealed.failure.outcome());
            peak = std::max(
              peak, segment_table_test_access::unpassed_marks(table));
            take(
              co_await drive.lifecycle(
                table.close_segment(appends::context(generation))));
        }
        const auto quarter = std::max<std::uint32_t>(1, room / 4);
        require(
          co_await lifecycle::eventually<Clock>(
            drive,
            timer,
            [&] {
                return segment_table_test_access::unpassed_marks(table)
                       < quarter;
            }),
          "the checkpoints a run of seals asked for did not pass its marks");
        std::printf(
          "restart marks: %" PRIu32 " rolls, room %" PRIu32
          ", a let-go asked at %" PRIu32 ", peak unpassed %" PRIu32
          ", checkpoints told %zu\n",
          rolls,
          room,
          quarter,
          peak,
          told.count);
        require(
          told.count != 0 && told.above(0),
          "no checkpoint was asked for by a run of seals");
        require(
          peak < room, "a run of seals found the room for their marks full");
        require(
          !counted || told.count >= rolls / quarter,
          "a run of seals was told fewer checkpoints than one for each "
          "quarter of the room its marks filled");
    } catch (...) {
        failed.observe(std::current_exception());
    }
    failed.observe(co_await drive.lifecycle(engine->stop()));
    take(failed.outcome());
}

// When an attached segment's held group keeps the WAL cutoff below the one
// sealed segment's mark, the table has the append owner sync it, so the next
// checkpoint passes the mark; a seal waiting for a place no checkpoint can free
// is told once.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer>
seastar::future<> release_syncs_holders(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  const engine_budgets& budgets,
  Driver drive,
  Timer& timer) {
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    co_await installation_contract::bootstrap(
      files, owner, spec, budgets.metadata, work, drive);
    const std::array devices{spec};
    auto config = configuration();
    config.table.maximum_prepared = config.table.maximum_writable;
    config.table.maximum_restart_catalog = static_cast<std::uint32_t>(
      config.table.listed_unsealed() + 1);
    config.append.segment_placement_bytes
      = local_append_config{}.segment_placement_bytes;
    config.append.held_run_bytes = local_append_config{}.held_run_bytes;
    lifecycle::told heard;
    checkpoints_told told;
    std::vector<sealed_places_pressure> places;
    places.reserve(8);
    auto engine = made_engine<Clock>(
      files, owner, devices, spec, budgets, config);
    runtime::first_failure failed;
    try {
        const auto began = co_await drive.lifecycle(engine.start(
          timer,
          timer.deadlines(),
          {},
          {heard.sink(),
           {},
           {},
           told.sink(),
           {},
           [&places](const sealed_places_pressure& pressure) noexcept {
               if (places.size() != places.capacity())
                   places.push_back(pressure);
           }},
          0));
        take(began.failure.outcome());
        auto& table = *engine->table();
        auto& append = *engine->append();
        // Nothing here syncs an attachment, so a group stays in the WAL until
        // its segment's seal or a sync asked for it.
        const auto written =
          [&](std::uint64_t generation) -> seastar::future<> {
            shared_out<Clock>(*engine);
            const auto target = take(
              co_await drive.lifecycle(
                table.create(lifecycle::creation(spec, generation), work)));
            static_cast<void>(appends::durable(
              co_await appends::settle(
                append.append(
                  target,
                  co_await appends::request(
                    appends::child_wire(100, generation),
                    budgets.appends,
                    work),
                  work),
                drive)));
        };
        const auto sealed = [&](std::uint64_t generation) {
            return table.seal(appends::context(generation));
        };
        co_await written(1);
        co_await written(2);
        take((co_await drive.lifecycle(sealed(2))).failure.outcome());
        co_await written(3);
        auto third = sealed(3);
        require(
          co_await lifecycle::eventually<Clock>(
            drive, timer, [&] { return third.available(); }),
          "a seal waited for a place that only the attached segments' syncs "
          "could free");
        take((co_await drive.lifecycle(std::move(third))).failure.outcome());
        require(
          co_await lifecycle::eventually<Clock>(
            drive,
            timer,
            [&] {
                return segment_table_test_access::unpassed_marks(table) == 0;
            }),
          "the checkpoints asked for did not pass the marks once the "
          "attached segment was synced");
        require(places.empty(), "a wait was told with no cutoff kept");
        engine->checkpoint()->keep_cutoff();
        co_await written(4);
        take((co_await drive.lifecycle(sealed(4))).failure.outcome());
        co_await written(5);
        auto fifth = sealed(5);
        require(
          co_await lifecycle::eventually<Clock>(
            drive, timer, [&] { return !places.empty(); }),
          "a seal waiting for a place a kept cutoff holds was not told");
        co_await lifecycle::pass<Clock>(drive, timer, 5);
        require(
          !fifth.available() && places.size() == 1 && places[0].waiting == 1
            && places[0].places == 1,
          "a seal waiting for a place a kept cutoff holds was told other "
          "than once");
        take(
          co_await drive.lifecycle(table.close_segment(appends::context(5))));
        const auto left = co_await drive.lifecycle(std::move(fifth));
        require(
          left.failure.failed() && places.size() == 2 && places[1].waiting == 0
            && places[1].places == 1,
          "the end of a wait for a kept cutoff was not told once");
    } catch (...) {
        failed.observe(std::current_exception());
    }
    failed.observe(co_await drive.lifecycle(engine->stop()));
    take(failed.outcome());
}

// With the cutoff held, a seal waiting for a place has the attached segments
// synced once, not at each checkpoint; a failure seal of a segment a restart
// takes in takes no place.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer>
seastar::future<> release_held_back(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  const engine_budgets& budgets,
  Driver drive,
  Timer& timer) {
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    co_await installation_contract::bootstrap(
      files, owner, spec, budgets.metadata, work, drive);
    const std::array devices{spec};
    auto config = configuration();
    config.table.maximum_prepared = config.table.maximum_writable;
    config.table.maximum_restart_catalog = static_cast<std::uint32_t>(
      config.table.listed_unsealed() + 1);
    config.append.segment_placement_bytes
      = local_append_config{}.segment_placement_bytes;
    config.append.held_run_bytes = local_append_config{}.held_run_bytes;
    lifecycle::told heard;
    checkpoints_told told;
    std::vector<sealed_places_pressure> places;
    places.reserve(8);
    auto engine = made_engine<Clock>(
      files, owner, devices, spec, budgets, config);
    runtime::first_failure failed;
    try {
        const auto began = co_await drive.lifecycle(engine.start(
          timer,
          timer.deadlines(),
          {},
          {heard.sink(),
           {},
           {},
           told.sink(),
           {},
           [&places](const sealed_places_pressure& pressure) noexcept {
               if (places.size() != places.capacity())
                   places.push_back(pressure);
           }},
          0));
        take(began.failure.outcome());
        auto& table = *engine->table();
        auto& append = *engine->append();
        auto& checkpoint = *engine->checkpoint();
        const auto created =
          [&](
            std::uint64_t generation) -> seastar::future<local_append_target> {
            shared_out<Clock>(*engine);
            co_return take(
              co_await drive.lifecycle(
                table.create(lifecycle::creation(spec, generation), work)));
        };
        // One group, durable in the WAL and held in its segment.
        const auto held = [&](
                            local_append_target target,
                            std::uint64_t logical,
                            std::uint64_t generation) -> seastar::future<> {
            static_cast<void>(appends::durable(
              co_await appends::settle(
                append.append(
                  target,
                  co_await appends::request(
                    appends::child_wire(logical, generation),
                    budgets.appends,
                    work),
                  work),
                drive)));
        };
        const auto first = co_await created(1);
        const auto doomed = appends::context(2);
        const auto failing_target = co_await created(2);
        co_await lifecycle::append_one<Clock>(
          append, failing_target, 100, 2, budgets.appends, work, drive, timer);
        checkpoint.release_marks();
        static_cast<void>(take(co_await drive.lifecycle(checkpoint.request())));
        require(
          table.fail(
            doomed,
            lifecycle::file_failure_of(runtime::file_failure_detail::device_io))
            == std::optional{segment_failure_kind::device},
          "a device failure is not of its device");
        co_await lifecycle::left_append_owner<Clock>(
          table, doomed, drive, timer);
        std::optional<checkpoint_hold> hold;
        hold.emplace(take(co_await drive.lifecycle(checkpoint.hold_cutoff())));
        co_await held(first, 100, 1);
        co_await held(co_await created(3), 100, 3);
        take((co_await drive.lifecycle(table.seal(appends::context(3))))
               .failure.outcome());
        const auto asked = told.count;
        co_await held(co_await created(5), 100, 5);
        auto waiting = table.seal(appends::context(5));
        require(
          co_await lifecycle::eventually<Clock>(
            drive, timer, [&] { return told.count - asked >= 2; }),
          "a seal waiting for a place asked no release, or the attached "
          "segment was not synced for it");
        co_await lifecycle::pass<Clock>(drive, timer, 10);
        require(
          !waiting.available()
            && segment_table_test_access::unpassed_marks(table) == 1
            && told.count - asked == 2,
          "a seal found a place a held cutoff keeps, or its release was "
          "asked more than once");
        const auto before = told.count;
        for (std::uint64_t logical = 101; logical != 104; ++logical) {
            co_await held(first, logical, 1);
            checkpoint.release_marks();
            require(
              co_await lifecycle::eventually<Clock>(
                drive,
                timer,
                [&] { return told.count - before >= logical - 100; }),
              "a checkpoint asked while the cutoff was held was not told");
        }
        co_await lifecycle::pass<Clock>(drive, timer, 10);
        require(
          told.count - before == 3 && !waiting.available(),
          "a release the held cutoff kept from passing a mark had the "
          "attached segments synced, and a checkpoint written, again");
        require(
          places.empty(),
          "a seal waiting with no cutoff kept and nothing pinned was told");
        const auto decided = co_await drive.lifecycle(table.seal_failed(
          doomed, *table.failed_boundary(doomed)->sealable, 1));
        lifecycle::succeeded("a device's decision", decided.failure.outcome());
        require(
          decided.decided && !decided.sealed && checkpoint.kept(),
          "a failure seal on a device set aside did not keep the cutoff");
        hold.reset();
        checkpoint.release_marks();
        co_await lifecycle::pass<Clock>(drive, timer, 10);
        require(
          !waiting.available() && places.size() == 1 && places[0].waiting == 1
            && places[0].places == 1,
          "a seal left waiting when the cutoff was kept was not told once, "
          "or found a place no checkpoint could free");
        take(
          co_await drive.lifecycle(table.close_segment(appends::context(5))));
        const auto ended = co_await drive.lifecycle(std::move(waiting));
        require(
          ended.failure.failed() && !ended.mark && places.size() == 2
            && places[1].waiting == 0 && places[1].places == 1,
          "the end of the wait of a seal left waiting when the cutoff was "
          "kept was not told once");
    } catch (...) {
        failed.observe(std::current_exception());
    }
    failed.observe(co_await drive.lifecycle(engine->stop()));
    take(failed.outcome());
}

// A segment that failed for want of space with groups only in the WAL pins them
// and holds the cutoff until its failure seal's publication, which takes no
// place among the sealed segments a restart names.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer,
  typename Found>
seastar::future<> failure_seal_takes_its_own_row(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  const engine_budgets& budgets,
  Driver drive,
  Timer& timer,
  Found found,
  bool waiting) {
    using access = segment_table_test_access;
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    co_await installation_contract::bootstrap(
      files, owner, spec, budgets.metadata, work, drive);
    const std::array devices{spec};
    auto config = configuration();
    config.table.maximum_prepared = config.table.maximum_writable;
    config.table.maximum_restart_catalog = static_cast<std::uint32_t>(
      config.table.listed_unsealed() + 1);
    config.append.segment_placement_bytes
      = local_append_config{}.segment_placement_bytes;
    config.append.held_run_bytes = local_append_config{}.held_run_bytes;
    lifecycle::told heard;
    checkpoints_told told;
    std::vector<sealed_places_pressure> places;
    places.reserve(8);
    auto engine = made_engine<Clock>(
      files, owner, devices, spec, budgets, config);
    const auto paths = take(local_paths::make(spec.root));
    runtime::first_failure failed;
    try {
        const auto began = co_await drive.lifecycle(engine.start(
          timer,
          timer.deadlines(),
          {},
          {heard.sink(),
           {},
           {},
           told.sink(),
           {},
           [&places](const sealed_places_pressure& pressure) noexcept {
               if (places.size() != places.capacity())
                   places.push_back(pressure);
           }},
          0));
        take(began.failure.outcome());
        auto& table = *engine->table();
        auto& append = *engine->append();
        auto& checkpoint = *engine->checkpoint();
        const auto created =
          [&](
            std::uint64_t generation) -> seastar::future<local_append_target> {
            engine->placement()->await_shares();
            shared_out<Clock>(*engine);
            co_return take(
              co_await drive.lifecycle(
                table.create(lifecycle::creation(spec, generation), work)));
        };
        const auto held = [&](
                            local_append_target target,
                            std::uint64_t logical,
                            std::uint64_t generation) -> seastar::future<> {
            static_cast<void>(appends::durable(
              co_await appends::settle(
                append.append(
                  target,
                  co_await appends::request(
                    appends::child_wire(logical, generation),
                    budgets.appends,
                    work),
                  work),
                drive)));
        };
        const auto rows = [&] {
            return access::available(table, access::bound::adoptable);
        };
        static_cast<void>(co_await created(1));
        const auto doomed = appends::context(2);
        const auto failing_target = co_await created(2);
        checkpoint.release_marks();
        static_cast<void>(take(co_await drive.lifecycle(checkpoint.request())));
        co_await held(failing_target, 100, 2);
        co_await held(failing_target, 101, 2);
        const auto data = take(paths.segment_file(
          0,
          {doomed.segment(), doomed.generation()},
          local_segment_file::data));
        const bool armed = found(data);
        require(
          table.fail(
            doomed,
            lifecycle::file_failure_of(runtime::file_failure_detail::no_space))
            == std::optional{segment_failure_kind::space},
          "a segment that met no space did not fail for its space");
        co_await lifecycle::left_append_owner<Clock>(
          table, doomed, drive, timer);
        require(
          co_await lifecycle::eventually<Clock>(
            drive, timer, [&] { return !checkpoint.running(); }),
          "a checkpoint run did not end");
        if (armed) {
            std::uint32_t pinned = 0;
            take(append.obligations([&](const local_obligation& row) {
                if (row.segment == doomed) pinned += row.pinned;
            }));
            const auto before = checkpoint.end();
            checkpoint.release_marks();
            static_cast<void>(
              take(co_await drive.lifecycle(checkpoint.request())));
            require(
              pinned != 0 && checkpoint.end() == before
                && checkpoint.holds() == 0 && !checkpoint.kept(),
              "a failed segment whose held run's write was refused pinned "
              "nothing, or its pins did not hold the cutoff");
        }
        co_await held(co_await created(3), 100, 3);
        take((co_await drive.lifecycle(table.seal(appends::context(3))))
               .failure.outcome());
        if (armed) {
            co_await lifecycle::pass<Clock>(drive, timer, 5);
            require(
              segment_table_test_access::unpassed_marks(table) == 1,
              "a checkpoint passed a mark above a failed segment's pins");
        }
        std::optional<seastar::future<segment_sealed>> fourth;
        if (waiting) {
            co_await held(co_await created(4), 100, 4);
            fourth.emplace(table.seal(appends::context(4)));
            co_await lifecycle::pass<Clock>(drive, timer, 5);
            require(
              !armed
                || (!fourth->available() && places.size() == 1
                    && places[0].waiting == 1 && places[0].places == 1),
              "a seal waiting for a place that a failed segment's pinned "
              "PREPAREs keep from being freed was not told");
        }
        const auto rows_before = rows();
        auto failing = table.seal_failed(
          doomed, *table.failed_boundary(doomed)->sealable, 1);
        require(
          co_await lifecycle::eventually<Clock>(
            drive, timer, [&] { return failing.available(); }),
          "a failure seal waited for a place that only its own publication "
          "could free");
        const auto sealed = co_await std::move(failing);
        lifecycle::succeeded("a failure seal", sealed.failure.outcome());
        require(
          sealed.sealed && sealed.expected && !sealed.room_wanted
            && table.life(doomed) == segment_life::sealed,
          "a failure seal listed among what a restart takes in did not "
          "seal");
        checkpoint.release_marks();
        if (fourth) {
            require(
              co_await lifecycle::eventually<Clock>(
                drive, timer, [&] { return fourth->available(); }),
              "a seal waiting for a place did not take the one a checkpoint "
              "freed once a failed segment's seal released its pins");
            take((co_await std::move(*fourth)).failure.outcome());
            require(
              !armed
                || (places.size() == 2 && places[1].waiting == 0 && places[1].places == 1),
              "the end of a seal's wait behind a failed segment's pins was "
              "not told");
        }
        require(
          co_await lifecycle::eventually<Clock>(
            drive,
            timer,
            [&] {
                return segment_table_test_access::unpassed_marks(table) == 0
                       && rows() > rows_before;
            }),
          "the marks above a failed segment's pins were not passed once "
          "its seal released them, or its row did not come back");
    } catch (...) {
        failed.observe(std::current_exception());
    }
    failed.observe(co_await drive.lifecycle(engine->stop()));
    take(failed.outcome());
}

// What a start holds of the appends' and the readers' budgets never passes
// what the fitting says their owners hold (fitted_charge()), on a fresh
// start and on a restart, whatever DMA memory alignment the device's files
// report; the start's own work is charged to its lease, never past what the
// engine says a restart holds of it (lease_charge()), and the lease holds
// nothing once start() returns.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer>
seastar::future<> start_within_charge(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  const engine_budgets& budgets,
  Driver drive,
  Timer& timer) {
    using fitting = local_engine_fitting<Backend, Owner, Clock>;
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    co_await installation_contract::bootstrap(
      files, owner, spec, budgets.metadata, work, drive);
    const std::array devices{spec};
    // Groups placed in the WAL, so that a restart has a WAL to merge.
    const auto config = wal_placed();
    const auto made = fitted_on<fitting>(budgets, config);
    const auto charged = take(
      fitting::fitted_charge(budgets.appends, budgets.readers, made));
    // What the start gives back of what the fitting prices: the WAL's making
    // of its files but the header publication its head keeps, and, of each of
    // its two files' completion reserves, what the largest any device needs
    // holds past this device's.
    using wal_type = wal_writer<Backend, Owner>;
    const auto making = take(
      wal_type::start_charge(budgets.appends, made.metadata));
    const auto file = take(
      completion_resources::largest_charge(
        budgets.appends, made.wal.completion));
    const auto a = appends::context(1);
    // A restart's checkpoint (started(), let_go()) and a stop's run their
    // own work on the metadata beside its owners and the control record's
    // updates.
    const auto owned = take(fitting::metadata_charge(budgets.metadata, made));
    const auto within_metadata =
      [&](const engine_budgets& life, const char* when) {
          const auto held = life.metadata.snapshot();
          std::printf(
            "start within charge: %s, metadata peak %" PRIu64 " of %" PRIu64
            ", %" PRIu64 " of %" PRIu64 " tasks, %" PRIu64 " of %" PRIu64
            " handles\n",
            when,
            held.peak_bytes,
            owned.bytes.value(),
            held.peak_tasks,
            owned.tasks,
            held.peak_handles,
            owned.handles);
          require(
            held.peak_bytes <= owned.bytes.value()
              && held.peak_tasks <= owned.tasks
              && held.peak_handles <= owned.handles,
            "a start held more of the metadata than its charge");
      };
    const auto started = [&](
                           const engine_budgets& life,
                           auto& engine,
                           lifecycle::told& heard,
                           std::span<const recovery_catalog_entry> catalog)
      -> seastar::future<engine_start> {
        auto began = co_await drive.lifecycle(engine.start(
          timer, timer.deadlines(), catalog, {heard.sink(), {}, {}}, 0));
        take(began.failure.outcome());
        const auto held = life.appends.snapshot();
        const auto read = life.readers.snapshot();
        const auto lease = engine.lease().snapshot();
        // Once a start returns its owners hold what the fitting prices of
        // them, but what it gave back: an owner priced by nothing holds more.
        const auto kept = local_engine_test_access::wal(*engine)
                            ->header_publication()
                            .charged_bytes();
        const auto owners = held.bytes - kept.value() + making.value();
        require(
          owners <= charged.appends.value()
            && owners + 2 * file.value() >= charged.appends.value(),
          "what a start's owners hold of the appends once it returned is not "
          "what the fitting prices of them");
        // Every entry of these catalogs is a segment left unsealed.
        const auto entries = static_cast<std::uint32_t>(catalog.size());
        const auto bound = take(
          fitting::lease_charge(engine.lease(), made, entries, entries));
        std::printf(
          "start within charge: %s, appends peak %" PRIu64 " of %" PRIu64
          ", readers peak %" PRIu64 " of %" PRIu64 ", lease peak %" PRIu64
          " of %" PRIu64 ", %" PRIu64 " of %" PRIu64 " tasks, %" PRIu64
          " of %" PRIu64 " handles\n",
          began.restarted ? "restart" : "fresh start",
          held.peak_bytes,
          charged.appends.value(),
          read.peak_bytes,
          charged.readers.value(),
          lease.peak_bytes,
          bound.bytes.value(),
          lease.peak_tasks,
          bound.tasks,
          lease.peak_handles,
          bound.handles);
        require(
          held.peak_bytes <= charged.appends.value()
            && read.peak_bytes <= charged.readers.value(),
          "a start held more of the appends or the readers than its charge");
        require(
          lease.peak_bytes <= bound.bytes.value()
            && lease.peak_tasks <= bound.tasks
            && lease.peak_handles <= bound.handles,
          "a start held more of its lease than its lease charge");
        within_metadata(life, began.restarted ? "restart" : "fresh start");
        co_return began;
    };
    {
        lifecycle::told heard;
        const auto life = budgets.renewed();
        auto engine = made_engine<Clock>(
          files, owner, devices, spec, life, config);
        runtime::first_failure failed;
        try {
            const auto began = co_await started(life, engine, heard, {});
            require(
              began.state == engine_state::ready && !began.restarted,
              "a store that was never used did not start ready");
            require(
              local_append_test_access::slots(*engine->append())
                == began.segments,
              "the append owner reserved a slot for a segment the shard "
              "never writes");
            shared_out<Clock>(*engine);
            const auto target = take(
              co_await drive.lifecycle(
                engine->table()->create(lifecycle::creation(spec, 1), work)));
            co_await lifecycle::append_one<Clock>(
              *engine->append(),
              target,
              100,
              1,
              life.appends,
              work,
              drive,
              timer);
        } catch (...) {
            failed.observe(std::current_exception());
        }
        failed.observe(co_await drive.lifecycle(engine->stop()));
        take(failed.outcome());
        within_metadata(life, "fresh start, stopped");
    }
    {
        lifecycle::told heard;
        const auto life = budgets.renewed();
        auto engine = made_engine<Clock>(
          files, owner, devices, spec, life, config);
        runtime::first_failure failed;
        try {
            const std::array catalog{listed(1)};
            const auto began = co_await started(life, engine, heard, catalog);
            require(
              began.state == engine_state::ready && began.restarted
                && began.recovered == 1
                && engine->table()->life(a) == segment_life::recovering,
              "a restart did not take in the segment its catalog lists");
            require(
              engine.lease().snapshot().peak_bytes != 0,
              "a restart's reading of the store was not charged to its "
              "lease");
        } catch (...) {
            failed.observe(std::current_exception());
        }
        failed.observe(co_await drive.lifecycle(engine->stop()));
        take(failed.outcome());
        within_metadata(life, "restart, stopped");
    }
}

// A restart over a catalog of `sealed` segments sealed before the stop and
// two left unsealed with PREPAREs after their boundary holds no more of its
// lease than the engine says a restart over that catalog holds of it
// (lease_charge()), and nothing once it has returned.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer>
seastar::future<> restart_within_lease_charge(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  const engine_budgets& budgets,
  Driver drive,
  Timer& timer,
  std::uint32_t sealed) {
    using fitting = local_engine_fitting<Backend, Owner, Clock>;
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    co_await installation_contract::bootstrap(
      files, owner, spec, budgets.metadata, work, drive);
    const std::array devices{spec};
    // Groups placed in the WAL, so that the unsealed segments have a tail.
    const auto config = wal_placed();
    const auto made = fitted_on<fitting>(budgets, config);
    const auto entries = sealed + 2;
    const auto make = [&] {
        return made_engine<Clock>(files, owner, devices, spec, budgets, config);
    };
    {
        lifecycle::told heard;
        auto engine = make();
        runtime::first_failure failed;
        try {
            const auto began = co_await drive.lifecycle(engine.start(
              timer, timer.deadlines(), {}, {heard.sink(), {}, {}}, 0));
            take(began.failure.outcome());
            auto& table = *engine->table();
            for (std::uint64_t generation = 1; generation <= entries;
                 ++generation) {
                shared_out<Clock>(*engine);
                const auto target = take(
                  co_await drive.lifecycle(
                    table.create(lifecycle::creation(spec, generation), work)));
                co_await lifecycle::append_one<Clock>(
                  *engine->append(),
                  target,
                  100,
                  generation,
                  budgets.appends,
                  work,
                  drive,
                  timer);
                if (generation <= sealed)
                    take((co_await drive.lifecycle(
                            table.seal(appends::context(generation))))
                           .failure.outcome());
            }
        } catch (...) {
            failed.observe(std::current_exception());
        }
        failed.observe(co_await drive.lifecycle(engine->stop()));
        take(failed.outcome());
    }
    lifecycle::told heard;
    auto engine = make();
    runtime::first_failure failed;
    try {
        std::vector<recovery_catalog_entry> catalog;
        catalog.reserve(entries);
        for (std::uint64_t generation = 1; generation <= entries; ++generation)
            catalog.push_back(listed(generation));
        const auto began = co_await drive.lifecycle(engine.start(
          timer, timer.deadlines(), catalog, {heard.sink(), {}, {}}, 0));
        take(began.failure.outcome());
        const auto lease = engine.lease().snapshot();
        const auto bound = take(
          fitting::lease_charge(engine.lease(), made, entries, 2));
        std::printf(
          "restart over %" PRIu32 " entries: lease peak %" PRIu64 " of %" PRIu64
          ", %" PRIu64 " of %" PRIu64 " tasks, %" PRIu64 " of %" PRIu64
          " handles\n",
          entries,
          lease.peak_bytes,
          bound.bytes.value(),
          lease.peak_tasks,
          bound.tasks,
          lease.peak_handles,
          bound.handles);
        require(
          began.state == engine_state::ready && began.restarted
            && began.recovered == 2,
          "a restart did not take in the two unsealed segments its catalog "
          "lists");
        require(
          lease.peak_bytes != 0 && lease.peak_bytes <= bound.bytes.value()
            && lease.peak_tasks <= bound.tasks
            && lease.peak_handles <= bound.handles,
          "a restart held more of its lease than its lease charge");
    } catch (...) {
        failed.observe(std::current_exception());
    }
    failed.observe(co_await drive.lifecycle(engine->stop()));
    take(failed.outcome());
}

// A restart whose merge would fold a pin for more segments than the append
// owner restores (local_append::restorable_pins()) is refused at the first
// pin past them, before anything of the store changes: four segments'
// PREPAREs kept in the WAL, none of them in the restart's catalog (an unknown
// target's PREPAREs stay pinned until a supplied resolution), and a restart
// with one request and one writable segment, which restores three.
// `changes()` tells what the backend has changed so far.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer,
  typename Changes>
seastar::future<> pins_past_restorable(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  const engine_budgets& budgets,
  Driver drive,
  Timer& timer,
  Changes changes) {
    using fitting = local_engine_fitting<Backend, Owner, Clock>;
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    co_await installation_contract::bootstrap(
      files, owner, spec, budgets.metadata, work, drive);
    const std::array devices{spec};
    constexpr std::uint32_t segments = 4;
    auto written = wal_placed();
    written.table.maximum_writable = segments;
    auto restarted = wal_placed();
    restarted.table.maximum_writable = 1;
    restarted.append.maximum_requests = 1;
    const auto restores = local_append<Backend, Owner, Clock>::restorable_pins(
      fitted_on<fitting>(budgets, restarted).append);
    require(
      restores < segments,
      "the restart restores a pin for each segment the WAL holds");
    const auto make = [&](const local_engine_config& config) {
        return made_engine<Clock>(files, owner, devices, spec, budgets, config);
    };
    {
        lifecycle::told heard;
        auto engine = make(written);
        runtime::first_failure failed;
        try {
            const auto began = co_await drive.lifecycle(engine.start(
              timer, timer.deadlines(), {}, {heard.sink(), {}, {}}, 0));
            take(began.failure.outcome());
            auto& table = *engine->table();
            for (std::uint64_t generation = 1; generation <= segments;
                 ++generation) {
                shared_out<Clock>(*engine);
                const auto target = take(
                  co_await drive.lifecycle(
                    table.create(lifecycle::creation(spec, generation), work)));
                co_await lifecycle::append_one<Clock>(
                  *engine->append(),
                  target,
                  100,
                  generation,
                  budgets.appends,
                  work,
                  drive,
                  timer);
            }
            // The stop's checkpoint keeps the cutoff below them: the restart
            // reads every PREPARE again.
            engine->checkpoint()->keep_cutoff();
        } catch (...) {
            failed.observe(std::current_exception());
        }
        failed.observe(co_await drive.lifecycle(engine->stop()));
        take(failed.outcome());
    }
    lifecycle::told heard;
    auto engine = make(restarted);
    runtime::first_failure failed;
    try {
        const auto before = changes();
        const auto began = co_await drive.lifecycle(engine.start(
          timer, timer.deadlines(), {}, {heard.sink(), {}, {}}, 0));
        const auto& error = began.failure.error();
        const auto refused = error
                             && store_contract::refused_at(*error, restores);
        std::printf(
          "pins past restorable: %" PRIu64 " restored, start %s, state %d\n",
          std::uint64_t{restores},
          refused ? "refused" : "not refused",
          static_cast<int>(began.state));
        require(
          refused && began.state == engine_state::stopped,
          "a restart that folds more pins than the append owner restores "
          "was not refused");
        require(
          changes() == before,
          "a restart refused for its pins changed the store");
    } catch (...) {
        failed.observe(std::current_exception());
    }
    failed.observe(co_await drive.lifecycle(engine->stop()));
    take(failed.outcome());
}

// The most an engine holds of the metadata, at a start and while it runs, fits
// it exactly (metadata_charge()): a budget one byte, task or handle short is
// refused by the fitting before a store is opened, naming the metadata and
// the unit, and one of the charge itself carries a life that writes and
// checkpoints, and a restart that checkpoints again, with nothing refused.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer>
seastar::future<> metadata_at_charge(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  resource::resource_manager& manager,
  Driver drive,
  Timer& timer) {
    using fitting = local_engine_fitting<Backend, Owner, Clock>;
    const auto budgets_with = [&manager](const workload_charge& metadata) {
        return engine_budgets{
          manager,
          {.metadata = {
             .tasks = static_cast<std::uint32_t>(metadata.tasks),
             .bytes = metadata.bytes,
             .handles = static_cast<std::uint32_t>(metadata.handles)}}};
    };
    // Groups placed in the WAL, so that the restart has a WAL to merge and
    // the checkpoints a cutoff to move.
    const auto config = wal_placed();
    workload_charge owned;
    {
        const auto budgets = budgets_with({byte_count{8_MiB}, 64, 16});
        owned = take(
          fitting::metadata_charge(
            budgets.metadata, fitted_on<fitting>(budgets, config)));
    }
    std::printf(
      "metadata charge: %" PRIu64 " bytes, %" PRIu64 " tasks, %" PRIu64
      " handles\n",
      owned.bytes.value(),
      owned.tasks,
      owned.handles);
    const std::array devices{spec};
    for (const auto unit :
         {engine_unit::bytes, engine_unit::tasks, engine_unit::handles}) {
        auto short_charge = owned;
        std::uint64_t needed = 0;
        switch (unit) {
        case engine_unit::bytes:
            needed = owned.bytes.value();
            short_charge.bytes = byte_count{needed - 1};
            break;
        case engine_unit::tasks:
            needed = owned.tasks;
            --short_charge.tasks;
            break;
        case engine_unit::handles:
            needed = owned.handles;
            --short_charge.handles;
            break;
        }
        const auto budgets = budgets_with(short_charge);
        const auto refused = fit_on<fitting>(budgets, config);
        const auto* short_of = refused ? nullptr
                                       : std::get_if<engine_shortfall>(
                                           &refused.error());
        require(
          short_of != nullptr && short_of->budget == engine_budget::metadata
            && short_of->need == engine_need::start && short_of->unit == unit
            && short_of->needed == needed && short_of->held == needed - 1,
          "a metadata budget one short of its charge was not refused naming "
          "the metadata and the unit");
        // A lease of the plan on the whole charge: make() fits again and
        // finds the metadata short itself.
        const auto lease = budgets.cut_lease(
          plan_lease<fitting>(
            budgets, fitted_on<fitting>(budgets_with(owned), config))
            .limits);
        const auto made = local_engine<Backend, Owner, Clock>::make(
          {.files = files,
           .ownership = owner,
           .devices = devices,
           .control = spec,
           .shard = 0,
           .appends = budgets.appends,
           .readers = budgets.readers,
           .metadata = budgets.metadata,
           .maintenance = budgets.maintenance,
           .recovery = *lease,
           .shared = budgets.shared,
           .control_latch = seastar::make_lw_shared<device_latch>()},
          config);
        require(
          !made && made.error() == fit_refusal_error(*short_of),
          "an engine made on a metadata budget one short of its charge was "
          "not refused for the metadata's shortfall");
    }
    const auto budgets = budgets_with(owned);
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    co_await installation_contract::bootstrap(
      files, owner, spec, budgets.metadata, work, drive);
    // A life that writes, checkpoints and stops, then a restart over its
    // segment that checkpoints again: nothing of it is refused for the
    // metadata, and it never holds more of it than the charge.
    std::uint32_t published = 0;
    const auto life = [&](
                        std::span<const recovery_catalog_entry> catalog,
                        std::uint64_t created) -> seastar::future<> {
        lifecycle::told heard;
        auto engine = made_engine<Clock>(
          files, owner, devices, spec, budgets, config);
        runtime::first_failure failed;
        try {
            const auto began = co_await drive.lifecycle(engine.start(
              timer, timer.deadlines(), catalog, {heard.sink(), {}, {}}, 0));
            take(began.failure.outcome());
            require(
              began.state == engine_state::ready,
              "an engine on a metadata budget of its charge did not start");
            shared_out<Clock>(*engine);
            const auto target = take(
              co_await drive.lifecycle(engine->table()->create(
                lifecycle::creation(spec, created), work)));
            for (std::uint64_t round = 0; round != 3; ++round) {
                for (const std::uint64_t logical : {100U, 101U})
                    co_await lifecycle::append_one<Clock>(
                      *engine->append(),
                      target,
                      logical + 2 * round,
                      created,
                      budgets.appends,
                      work,
                      drive,
                      timer);
                const auto checkpointed = take(
                  co_await drive.lifecycle(engine->checkpoint()->request()));
                if (checkpointed.published) ++published;
            }
        } catch (...) {
            failed.observe(std::current_exception());
        }
        failed.observe(co_await drive.lifecycle(engine->stop()));
        take(failed.outcome());
    };
    co_await life({}, 1);
    const std::array catalog{listed(1)};
    co_await life(catalog, 2);
    const auto held = budgets.metadata.snapshot();
    std::printf(
      "metadata at its charge: %" PRIu32 " checkpoints published, peak %" PRIu64
      " of %" PRIu64 ", %" PRIu64 " of %" PRIu64 " tasks, %" PRIu64
      " of %" PRIu64 " handles, %" PRIu64 " refused\n",
      published,
      held.peak_bytes,
      owned.bytes.value(),
      held.peak_tasks,
      owned.tasks,
      held.peak_handles,
      owned.handles,
      held.rejected);
    require(
      published >= 2,
      "the lives at the metadata's charge published no checkpoint");
    require(
      held.rejected == 0 && held.peak_bytes <= owned.bytes.value()
        && held.peak_tasks <= owned.tasks && held.peak_handles <= owned.handles,
      "an engine on a metadata budget of its charge was refused for it, or "
      "held more of it");
}

// A restart reads back a PREPARE of the largest batch a shard admits, its one
// record the largest the default policy admits and compressed, under the
// start's read-back sets at the largest object the store holds: it checks the
// PREPARE by its checksums and fixed facts, so a set below a quarter of the
// policy's expansion bound holds it. A restart that decoded it was refused
// there. The seals' sets are fitted the same way.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer>
seastar::future<> maximal_prepare_at_floors(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  const engine_budgets& budgets,
  Driver drive,
  Timer& timer) {
    using fitting = local_engine_fitting<Backend, Owner, Clock>;
    seastar::abort_source abort;
    const auto policy = codec::limits::defaults();
    codec::cooperative_work work{policy, abort};
    co_await installation_contract::bootstrap(
      files, owner, spec, budgets.metadata, work, drive);
    const std::array devices{spec};
    auto config = wal_placed();
    config.policy = policy;
    // Every portion in the WAL, in files that hold the largest batch.
    config.append.segment_placement_bytes = runtime::maximum_file_io_bytes;
    config.wal.capacity_bytes = byte_count{8_MiB};
    config.writer.admission.working_bytes = byte_count{8_MiB};
    config.maximum_batch_bytes = default_shard_batch_bytes;
    // The start's and the seals' read-back sets at the largest object the
    // store holds: a decode of the PREPARE's batch needs more.
    config.merge = recovery_merge_limits{};
    const auto held = largest_store_object(
      config.maximum_batch_bytes, policy, config.wal.alignment);
    config.merge.wal.working_bytes = held;
    config.merge.segment.working_bytes = held;
    config.table.scan.working_bytes = held;
    const auto made = fitted_on<fitting>(budgets, config);
    std::printf(
      "maximal PREPARE: fitted WAL scan %" PRIu64 "+%" PRIu64 ", walk %" PRIu64
      "+%" PRIu64 ", window %" PRIu64 ", cursors %" PRIu32 ", C %" PRIu32 "\n",
      made.merge.wal.working_bytes.value(),
      made.merge.wal.decode_metadata_bytes.value(),
      made.merge.segment.working_bytes.value(),
      made.merge.segment.decode_metadata_bytes.value(),
      made.merge.wal.reader.window_bytes.value(),
      made.merge.cursors,
      made.table.maximum_restart_catalog);
    // Where the allocator serves a window with more than its bytes, reading the
    // object takes more than it, by the window.
    const auto as_held = [&](const auto& limits) {
        const auto least = fitting::read_back_floor(made, limits);
        return limits.working_bytes == std::max(held, least)
               && (least <= held || !bytes::native_charge_profile);
    };
    require(
      as_held(made.merge.wal) && as_held(made.merge.segment)
        && as_held(made.table.wal_scan) && as_held(made.table.scan)
        && held.value() * 4 < policy.config().max_expanded_batch_bytes.value(),
      "the read-back sets are not at the largest object the store holds, or "
      "it is not well below the policy's expansion bound");
    // The largest record the policy admits, alone in its batch, which its
    // producer compressed: the decode expands it to about the policy's bound
    // on a batch's expansion.
    const auto value = policy.config().max_record_bytes.value() - 256;
    const auto make = [&] {
        return made_engine<Clock>(files, owner, devices, spec, budgets, config);
    };
    {
        lifecycle::told heard;
        auto engine = make();
        runtime::first_failure failed;
        try {
            const auto began = co_await drive.lifecycle(engine.start(
              timer, timer.deadlines(), {}, {heard.sink(), {}, {}}, 0));
            take(began.failure.outcome());
            shared_out<Clock>(*engine);
            auto creation = lifecycle::creation(spec, 1);
            creation.writer.policy = policy;
            creation.writer.admission.working_bytes = byte_count{8_MiB};
            const auto target = take(
              co_await drive.lifecycle(
                engine->table()->create(std::move(creation), work)));
            auto request = co_await appends::large_request(
              compressed_child(appends::valued_wire(100, value, 1)),
              budgets.appends,
              work);
            static_cast<void>(appends::durable(
              co_await appends::settle(
                engine->append()->append(target, std::move(request), work),
                drive)));
            std::printf("maximal PREPARE: appended\n");
            // The stop's checkpoint keeps the cutoff below it: the restart
            // reads the PREPARE again.
            engine->checkpoint()->keep_cutoff();
        } catch (...) {
            failed.observe(std::current_exception());
        }
        failed.observe(co_await drive.lifecycle(engine->stop()));
        take(failed.outcome());
    }
    lifecycle::told heard;
    auto engine = make();
    runtime::first_failure failed;
    try {
        const std::array catalog{listed(1)};
        const auto began = co_await drive.lifecycle(engine.start(
          timer, timer.deadlines(), catalog, {heard.sink(), {}, {}}, 0));
        take(began.failure.outcome());
        std::printf(
          "maximal PREPARE: restarted, %" PRIu32 " recovered, %" PRIu64
          " WAL files\n",
          began.recovered,
          began.wal_files);
        auto& table = *engine->table();
        const auto boundary = table.recovered_boundary(appends::context(1));
        require(
          began.state == engine_state::ready && began.recovered == 1 && boundary
            && boundary->logical_end.value() == 101,
          "a restart did not take in the largest batch its WAL held");
        // A seal reads the batch's block back under its own set.
        const auto sealed = co_await drive.lifecycle(
          table.seal_recovered(appends::context(1), boundary->file_end, 1));
        lifecycle::succeeded(
          "a recovered seal over the largest batch", sealed.failure.outcome());
        require(
          sealed.sealed && sealed.expected
            && sealed.expected->extent.coverage.logical().end().value() == 101,
          "a segment holding the largest batch was not sealed at its end");
    } catch (...) {
        failed.observe(std::current_exception());
    }
    failed.observe(co_await drive.lifecycle(engine->stop()));
    take(failed.outcome());
}

// The engine's configuration at the production defaults, as the broker makes
// it: each limit's own default, the charge every budget charges with, a WAL on
// 4 KiB units, the cache's capacity `cache` and 1,024 consume streams.
inline local_engine_config production_configuration(byte_count cache) {
    local_engine_config config{.wal = {alignment(4096)}};
    config.metadata = store_contract::limits();
    config.cache.capacity = cache;
    config.consume_streams = 1024;
    return config;
}
// The largest batch a topic may be given: 8 MiB of records that nobody
// compressed, 200 bytes around them as it was submitted and 16 more once its
// place was assigned. An engine on the budgets that its broker plans takes one,
// in the WAL first or straight into its segment, and after a restart reads it
// back whole and seals what holds it. The codec refuses a larger one.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer>
seastar::future<> largest_batch_round_trip(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  const engine_budgets& budgets,
  workload_budget& streams,
  local_engine_config config,
  Driver drive,
  Timer& timer,
  bool in_wal) {
    constexpr std::uint64_t largest = 8'388'808;
    constexpr std::uint32_t records = 8;
    seastar::abort_source abort;
    codec::cooperative_work work{config.policy, abort};
    co_await installation_contract::bootstrap(
      files, owner, spec, budgets.metadata, work, drive);
    const std::array devices{spec};
    require(
      config.maximum_batch_bytes.value() == largest,
      "the engine is not sized for the largest batch");
    if (in_wal)
        config.append.segment_placement_bytes = runtime::maximum_file_io_bytes;

    // Records whose whole encodings take these bytes, each near a MiB.
    const auto wire_of = [](std::vector<std::size_t> encoded) {
        for (auto& bytes : encoded)
            bytes -= valued_record(bytes - 64).size() - (bytes - 64);
        return appends::records_wire(100, encoded);
    };
    const auto wire = wire_of(std::vector<std::size_t>(records, 1_MiB));
    require(
      wire.size() == largest + 16,
      "the batch is not the largest one, assigned");
    // A ninth record is within the bound on all of them, and one byte is not.
    std::vector<std::size_t> nine(9, 932'068);
    for (const std::size_t over : {0U, 1U}) {
        nine.back() = 932'064 + over;
        const auto checked = co_await validate_encoded_assigned_batch(
          co_await appends::large_child(wire_of(nine), 64_KiB),
          batch_expected(),
          budget(),
          work);
        require(
          over == 0
            ? checked.has_value()
            : !checked && checked.error().code() == errc::resource_exhausted,
          "the codec's bound on a batch is not where the largest one ends");
    }
    // Whether these are its bytes, however they are cut.
    const auto same = [&wire](const bytes::fragmented_buffer& bytes) {
        std::string_view rest{wire};
        for (const auto fragment : bytes) {
            const std::string_view piece{fragment.data(), fragment.size()};
            if (!rest.starts_with(piece)) return false;
            rest.remove_prefix(piece.size());
        }
        return rest.empty();
    };
    const auto returned = [&](segment_reader& session) -> seastar::future<> {
        const auto read = co_await lifecycle::read_from(
          session,
          {model::range_logical_end{100}, std::nullopt},
          byte_count{1_MiB},
          drive);
        require(
          read.batches.size() == 1 && same(read.batches[0].bytes),
          "a read did not return the largest batch as it was written");
    };

    const auto make = [&] {
        return take(
          engine_on<Clock>(files, owner, devices, spec, budgets, config));
    };
    {
        lifecycle::told heard;
        auto engine = make();
        runtime::first_failure failed;
        try {
            const auto began = co_await drive.lifecycle(engine.start(
              timer, timer.deadlines(), {}, {heard.sink(), {}, {}}, 0));
            take(began.failure.outcome());
            shared_out<Clock>(*engine);
            const auto target = take(
              co_await drive.lifecycle(
                engine->table()->create(lifecycle::creation(spec, 1), work)));
            // Submitted, and given its place as acceptance gives it.
            auto assigned = co_await appends::assigned_twin(wire, work, 64_KiB);
            require(
              same(assigned.bytes()),
              "the largest batch was not assigned as its bytes have it");
            auto backing = take(
              budgets.appends.try_reserve_buffer(assigned.bytes()));
            const auto outcome = co_await appends::settle(
              engine->append()->append(
                target,
                {std::move(assigned),
                 std::move(backing),
                 batch_expected(),
                 appends::routing(),
                 appends::request_time,
                 {}},
                work),
              drive);
            require(
              appends::durable(outcome).placement
                == (in_wal ? local_append_placement::wal : local_append_placement::segment),
              "the largest batch was not placed where it was to be");
            auto session = take(
              co_await drive.lifecycle(engine->table()->open_session(
                appends::context(1), lifecycle::sight(200), streams, work)));
            co_await returned(session);
            if (in_wal) engine->checkpoint()->keep_cutoff();
        } catch (...) {
            failed.observe(std::current_exception());
        }
        failed.observe(co_await drive.lifecycle(engine->stop()));
        take(failed.outcome());
    }
    lifecycle::told heard;
    auto engine = make();
    runtime::first_failure failed;
    try {
        const std::array catalog{listed(1)};
        const auto began = co_await drive.lifecycle(engine.start(
          timer, timer.deadlines(), catalog, {heard.sink(), {}, {}}, 0));
        take(began.failure.outcome());
        auto& table = *engine->table();
        const auto boundary = table.recovered_boundary(appends::context(1));
        require(
          began.state == engine_state::ready && began.recovered == 1 && boundary
            && boundary->logical_end.value() == 100 + records,
          "a restart did not find the largest batch");
        const auto sealed = co_await drive.lifecycle(
          table.seal_recovered(appends::context(1), boundary->file_end, 1));
        lifecycle::succeeded(
          "a seal over the largest batch", sealed.failure.outcome());
        require(
          sealed.sealed && sealed.expected
            && sealed.expected->extent.coverage.logical().end().value()
                 == 100 + records,
          "a segment holding the largest batch was not sealed at its end");
        auto session = take(
          co_await drive.lifecycle(table.open_session(
            appends::context(1),
            lifecycle::sight(200),
            streams,
            work,
            sealed.expected.get())));
        co_await returned(session);
    } catch (...) {
        failed.observe(std::current_exception());
    }
    failed.observe(co_await drive.lifecycle(engine->stop()));
    take(failed.outcome());
}

// One fitting of the engine at a scale point.
struct scale_row final {
    std::uint64_t total{0};
    std::uint64_t foreground{0}, maintenance{0}, metadata{0};
    std::uint64_t appends{0}, readers{0}, cache{0}, lease{0};
    // W after the first stage; what the shard's owners hold of the appends
    // and the readers at the fitted W (U), the lease the class less that;
    // what a start over C holds of the lease.
    std::uint32_t first{0};
    std::uint64_t start_appends{0}, start_readers{0}, held{0};
    std::uint64_t held_tasks{0}, held_handles{0};
    // What the engine holds of the metadata class (metadata_charge()).
    workload_charge owned;
    std::optional<local_engine_config> fitted;
    std::optional<engine_shortfall> shortfall;
};
// What the cases below find of the fitting, as they found it under the layout
// their figures were measured under (measured_layout): the least shard memory
// whose engine fits; the first, in steps of 8 MiB from it, where the
// configured start sets give a catalog between the table's places and the one
// the halved sets give; the first, in the same steps, where the first stage
// cuts a seal slot and keeps every observer; and the least where it keeps more
// than one writable segment.
inline constexpr std::uint64_t measured_smallest_point = 114_MiB;
inline constexpr std::uint64_t measured_catalog_between = 242_MiB;
inline constexpr std::uint64_t measured_seal_slot_cut = 130_MiB;
inline constexpr std::uint64_t measured_lowering_point = 114_MiB;

// The shortfall of a refused fitting; a refusal of the configuration
// itself fails the case.
inline engine_shortfall shortfall_of(const engine_fit_refusal& refused) {
    if (const auto* short_of = std::get_if<engine_shortfall>(&refused))
        return *short_of;
    take(
      runtime::result<void>{
        runtime::failure(std::get<runtime::operation_error>(refused))});
    return {};
}
// A configuration and the budgets of the shard it is fitted to.
struct point_budgets final {
    engine_budgets budgets;
    local_engine_config config;
};
// A budget of `bytes` with as many tasks and handles as any asks for.
inline workload_budget_limits unbounded_units(byte_count bytes) {
    return {.tasks = most_units, .bytes = bytes, .handles = most_units};
}
// The configuration of a shard at a scale point: a cache of 1 MiB, and the
// fewest reads.
template<typename Fitting>
local_engine_config point_configuration() {
    return Fitting::least_reads(production_configuration(byte_count{1_MiB}));
}
// The budgets of a shard whose classes are `classes`, cut from `manager`: the
// appends all the foreground class but what the readers' owners and the table's
// reads hold; the readers that, at the most writable segments the appends then
// hold too; the metadata and the maintenance their classes. Refused with the
// appends' own shortfall when they hold no owners.
template<runtime::monotonic_clock Clock, typename Backend, typename Owner>
engine_fitted<point_budgets> budgets_at(
  resource::resource_manager& manager,
  const resource::resource_config& classes,
  local_engine_config config) {
    using fitting = local_engine_fitting<Backend, Owner, Clock>;
    using resource::workload_class;
    constexpr auto foreground = workload_class::foreground_protocol;
    const auto shared = classes.budget(foreground);
    const auto cut = manager_cut(manager);
    const auto whole = cut(foreground, unbounded_units(shared));
    const auto running = fitting::fit_running(*whole, *whole, config);
    if (!running) return std::unexpected(running.error());
    const auto reads = take(fitting::reads_charge(*whole, config));
    byte_count readers, appends;
    for (auto writable = running->table.maximum_writable; writable != 0;
         --writable) {
        const auto fewer = fitting::lower(*running, writable);
        if (!fewer) return std::unexpected(fewer.error());
        const auto owners = fitting::fitted_charge(*whole, *whole, *fewer);
        if (!owners) return std::unexpected(owners.error());
        readers = byte_count{owners->readers.value() + reads.bytes.value()};
        appends = byte_count{shared.value() - readers.value()};
        const auto kept = fitting::fit_running(
          *cut(foreground, unbounded_units(appends)),
          *cut(foreground, unbounded_units(readers)),
          config);
        if (kept && kept->table.maximum_writable >= writable) break;
    }
    return point_budgets{
      engine_budgets{
        manager,
        {.appends = unbounded_units(appends),
         .readers = unbounded_units(readers),
         .metadata = unbounded_units(classes.budget(workload_class::metadata)),
         .maintenance = unbounded_units(
           classes.budget(workload_class::maintenance)),
         .shared = shared}},
      std::move(config)};
}
// The point of a shard of `total` bytes, which holds its owners.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Classes>
point_budgets point_at(
  resource::resource_manager& manager,
  Classes classes_of,
  std::uint64_t total) {
    auto point = budgets_at<Clock, Backend, Owner>(
      manager,
      classes_of(byte_count{total}),
      point_configuration<local_engine_fitting<Backend, Owner, Clock>>());
    if (!point)
        take(
          runtime::result<void>{
            runtime::failure(fit_refusal_error(point.error()))});
    return std::move(*point);
}
// The fitting of a shard whose classes are `classes` (budgets_at()), the lease
// cut as the class less what the owners hold at the fitted W.
template<runtime::monotonic_clock Clock, typename Backend, typename Owner>
scale_row fit_at_point(
  resource::resource_manager& manager,
  const resource::resource_config& classes) {
    using fitting = local_engine_fitting<Backend, Owner, Clock>;
    using resource::workload_class;
    scale_row row{.total = classes.total_memory().value()};
    row.foreground
      = classes.budget(workload_class::foreground_protocol).value();
    row.maintenance = classes.budget(workload_class::maintenance).value();
    row.metadata = classes.budget(workload_class::metadata).value();
    const auto config = point_configuration<fitting>();
    row.cache = config.cache.capacity.value();
    const auto point = budgets_at<Clock, Backend, Owner>(
      manager, classes, config);
    if (!point) {
        row.appends = row.foreground;
        row.shortfall = shortfall_of(point.error());
        return row;
    }
    const auto& budgets = point->budgets;
    row.appends = budgets.appends.limits().bytes.value();
    row.readers = budgets.readers.limits().bytes.value();
    const auto running = fitting::fit_running(
      budgets.appends, budgets.readers, point->config);
    if (!running) {
        row.shortfall = shortfall_of(running.error());
        return row;
    }
    row.first = running->table.maximum_writable;
    auto fitted = fit_on<fitting>(budgets, point->config);
    if (!fitted) {
        row.shortfall = shortfall_of(fitted.error());
        return row;
    }
    const auto owners = take(
      fitting::fitted_charge(budgets.appends, budgets.readers, *fitted));
    row.start_appends = owners.appends.value();
    row.start_readers = owners.readers.value();
    const auto planned = plan_lease<fitting>(budgets, *fitted);
    row.lease = planned.limits.bytes.value();
    row.held = planned.start.bytes.value();
    row.held_tasks = planned.start.tasks;
    row.held_handles = planned.start.handles;
    row.owned = take(fitting::metadata_charge(budgets.metadata, *fitted));
    row.fitted = std::move(*fitted);
    return row;
}
// The least shard memory, in whole MiB, whose engine fits at its point
// (fit_at_point()), found by halving from the registry's least to 1 GiB: every
// memory from it to 1 GiB fits, which the scale test's full sweep checks.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Classes>
std::uint64_t
smallest_point(resource::resource_manager& manager, Classes classes_of) {
    const auto fits = [&](std::uint64_t mebibytes) {
        return fit_at_point<Clock, Backend, Owner>(
                 manager, classes_of(byte_count{mebibytes * 1_MiB}))
          .fitted.has_value();
    };
    auto low = resource::resource_config::minimum_total_memory().value()
               / 1_MiB;
    auto high = std::uint64_t{1_GiB} / 1_MiB;
    while (low < high) {
        const auto middle = low + (high - low) / 2;
        if (fits(middle))
            high = middle;
        else
            low = middle + 1;
    }
    std::printf("smallest point: %" PRIu64 " MiB\n", high);
    return high * 1_MiB;
}
// What the fitting's catalog is at one point: at the W fit_start() chose,
// the catalog the configured sets give, the one the sets at their floors
// give, and the least halving step whose sets reach that.
struct catalog_steps final {
    local_engine_config fitted;
    std::uint64_t listed{0};
    std::uint32_t configured{0}, floors{0}, last{0}, least{0};
    local_engine_config at_least;
};
template<runtime::monotonic_clock Clock, typename Backend, typename Owner>
std::optional<catalog_steps> catalog_steps_at(const point_budgets& point) {
    using fitting = local_engine_fitting<Backend, Owner, Clock>;
    const auto& budgets = point.budgets;
    auto fitted = fit_on<fitting>(budgets, point.config);
    if (!fitted) return std::nullopt;
    const auto running = fitting::fit_running(
      budgets.appends, budgets.readers, point.config);
    require(running.has_value(), "a fitted start's owners were refused");
    const auto base = take(
      fitting::lower(*running, fitted->table.maximum_writable));
    const auto most = std::min<std::uint32_t>(
      base.table.maximum_restart_catalog,
      static_cast<std::uint32_t>(maximum_recovery_catalog));
    const auto room = take(
      fitting::room_at(
        budgets.appends,
        budgets.readers,
        {budgets.shared, most_units, most_units},
        base));
    const auto catalog_of = [&](std::uint32_t step) {
        return take(
          fitting::largest_catalog(
            room, budgets.maintenance, fitting::start_sets(base, step), most));
    };
    catalog_steps steps{.fitted = *fitted, .at_least = base};
    steps.listed = base.table.listed_unsealed();
    steps.configured = catalog_of(0);
    while (fitting::scale_start(base, steps.last + 1))
        ++steps.last;
    steps.floors = catalog_of(steps.last);
    while (catalog_of(steps.least) < steps.floors)
        ++steps.least;
    steps.at_least = fitting::with_catalog(
      fitting::start_sets(base, steps.least), steps.floors);
    return steps;
}
// The catalog bounds the segments a shard holds, while the start's working
// sets only pace its start: a shard, found in steps of 8 MiB from the smallest
// point, where the configured sets give a catalog past the table's places but
// short of the one the halved sets give, has the larger, with the sets of the
// least halving step that reaches it. Larger shards reach a memory where the
// configured sets reach it, 1 GiB where the figures were measured.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Classes>
void fit_takes_largest_catalog(
  resource::resource_manager& manager, Classes classes_of) {
    using fitting = local_engine_fitting<Backend, Owner, Clock>;
    const auto steps_at = [&manager, &classes_of](std::uint64_t total) {
        auto steps = catalog_steps_at<Clock, Backend, Owner>(
          point_at<Clock, Backend, Owner>(manager, classes_of, total));
        require(steps.has_value(), "a scale point refused its start");
        std::printf(
          "largest catalog at %" PRIu64 " MiB: W %" PRIu32 ", places %" PRIu64
          ", configured sets %" PRIu32 ", floors %" PRIu32 " (step %" PRIu32
          "), least step %" PRIu32 ", fitted %" PRIu32 "\n",
          total / 1_MiB,
          steps->fitted.table.maximum_writable,
          steps->listed,
          steps->configured,
          steps->floors,
          steps->last,
          steps->least,
          steps->fitted.table.maximum_restart_catalog);
        return std::move(*steps);
    };
    const auto least = smallest_point<Clock, Backend, Owner>(
      manager, classes_of);
    std::optional<std::uint64_t> between;
    for (auto memory = least; memory <= 1_GiB && !between; memory += 8_MiB) {
        const auto steps = steps_at(memory);
        if (
          steps.configured <= steps.listed || steps.configured >= steps.floors)
            continue;
        between = memory;
        require(
          steps.fitted.table.maximum_restart_catalog == steps.floors,
          "the fitting kept a smaller catalog than its halved sets give");
        require(
          steps.least != 0
            && fitting::same_start_sets(steps.fitted, steps.at_least),
          "the fitting did not take the sets of the least halving step that "
          "reaches its catalog");
    }
    require(
      between.has_value(),
      "no shard's configured sets give a catalog between the table's places "
      "and the one the halved sets give");
    std::printf(
      "configured sets between the places and the halved sets' catalog at "
      "%" PRIu64 " MiB\n",
      *between / 1_MiB);
    if constexpr (measured_layout)
        require(
          *between == measured_catalog_between,
          "the first shard whose configured sets give a catalog between the "
          "places and the halved sets' moved");
    const auto reached = [&](std::uint64_t memory) {
        const auto steps = steps_at(memory);
        return steps.least == 0
               && steps.fitted.table.maximum_restart_catalog == steps.floors
               && fitting::same_start_sets(steps.fitted, steps.at_least);
    };
    std::optional<std::uint64_t> reaches;
    for (auto memory = *between; memory <= 4_GiB && !reaches; memory += 64_MiB)
        if (reached(memory)) reaches = memory;
    require(
      reaches.has_value(),
      "the fitting halved the configured sets of every shard to 4 GiB");
    std::printf(
      "configured sets reach the catalog from %" PRIu64 " MiB\n",
      *reaches / 1_MiB);
    if constexpr (measured_layout)
        require(
          reached(1_GiB),
          "the fitting halved the configured sets where they reach the "
          "largest catalog");
}
// A start shares the foreground class's bytes with what the owners the shard
// runs hold for the writable segments and the restart catalog it is fitted for:
// there is a shard, of the first 64 MiB above the least, that fits on a lease
// that one cut beside the first stage's owners, which keep the marks of the
// configured catalog, is short of. An engine is made on the lease the class
// leaves beside the fitted owners, and one on the other is refused for want of
// the start it was fitted for.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Classes>
void fit_beside_fitted_owners(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  resource::resource_manager& manager,
  Classes classes_of) {
    using fitting = local_engine_fitting<Backend, Owner, Clock>;
    const auto least = smallest_point<Clock, Backend, Owner>(
      manager, classes_of);
    for (auto memory = least;; memory += 1_MiB) {
        require(
          memory < least + 64_MiB,
          "no shard near the least is short on a lease cut beside the first "
          "stage's owners");
        const auto point = point_at<Clock, Backend, Owner>(
          manager, classes_of, memory);
        const auto& budgets = point.budgets;
        const auto running = fitting::fit_running(
          budgets.appends, budgets.readers, point.config);
        require(running.has_value(), "the point refused its owners");
        const auto first = take(
          fitting::fitted_charge(budgets.appends, budgets.readers, *running));
        const auto plan = fit_on<fitting>(budgets, point.config);
        if (!plan) {
            const auto short_of = shortfall_of(plan.error());
            std::printf(
              "%" PRIu64 " MiB refused: budget %d, need %d, unit %d, "
              "needed %" PRIu64 ", held %" PRIu64 "\n",
              memory / 1_MiB,
              static_cast<int>(short_of.budget),
              static_cast<int>(short_of.need),
              static_cast<int>(short_of.unit),
              short_of.needed,
              short_of.held);
        }
        require(plan.has_value(), "a shard above the least refused its plan");
        const auto& made = *plan;
        const auto owners = take(
          fitting::fitted_charge(budgets.appends, budgets.readers, made));
        const auto [leased, start] = plan_lease<fitting>(budgets, made);
        const auto beside_first = budgets.shared.value() - first.appends.value()
                                  - first.readers.value();
        if (start.bytes.value() <= beside_first) continue;
        std::printf(
          "%" PRIu64 " MiB: W %" PRIu32 " of %" PRIu32 ", C %" PRIu32
          ", places %" PRIu64 ", owners %" PRIu64 " of %" PRIu64
          " at W %" PRIu32 ", lease %" PRIu64
          " (beside the first stage %" PRIu64 "), a start at C holds %" PRIu64
          "\n",
          memory / 1_MiB,
          made.table.maximum_writable,
          running->table.maximum_writable,
          made.table.maximum_restart_catalog,
          made.table.listed_unsealed(),
          owners.appends.value() + owners.readers.value(),
          first.appends.value() + first.readers.value(),
          running->table.maximum_writable,
          leased.bytes.value(),
          beside_first,
          start.bytes.value());
        require(
          start.bytes <= leased.bytes && leased.bytes.value() > beside_first,
          "the start fitted beside its owners does not fit the lease the class "
          "less those owners leaves");
        const std::array devices{spec};
        {
            const auto engine = take(
              engine_on<Clock>(
                files, owner, devices, spec, budgets, point.config));
            require(
              engine->state() == engine_state::constructed,
              "an engine made on the derived lease was not constructed");
        }
        {
            auto beside = leased;
            beside.bytes = byte_count{beside_first};
            const auto lease = budgets.cut_lease(beside);
            const auto refused = local_engine<Backend, Owner, Clock>::make(
              {.files = files,
               .ownership = owner,
               .devices = devices,
               .control = spec,
               .shard = 0,
               .appends = budgets.appends,
               .readers = budgets.readers,
               .metadata = budgets.metadata,
               .maintenance = budgets.maintenance,
               .recovery = *lease,
               .shared = budgets.shared,
               .control_latch = seastar::make_lw_shared<device_latch>()},
              point.config);
            require(
              !refused && refused.error().code() == errc::resource_exhausted,
              "an engine was made on a lease cut beside the first stage's "
              "owners, "
              "which does not hold the start fitted beside its own");
        }
        return;
    }
}
// The group commit's observers are on every append's commit path and a seal
// slot is on the failure path: some shard, found in steps of 8 MiB from the
// smallest point, has the first stage cut a seal slot and keep every observer.
// Were the observers cut first, none would.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Classes>
void fit_cuts_seal_slots_first(
  resource::resource_manager& manager, Classes classes_of) {
    using fitting = local_engine_fitting<Backend, Owner, Clock>;
    std::optional<std::uint64_t> cut;
    for (auto memory = smallest_point<Clock, Backend, Owner>(
           manager, classes_of);
         memory <= 1_GiB && !cut;
         memory += 8_MiB) {
        const auto point = point_at<Clock, Backend, Owner>(
          manager, classes_of, memory);
        const auto running = fitting::fit_running(
          point.budgets.appends, point.budgets.readers, point.config);
        require(running.has_value(), "the scale point refused its owners");
        if (
          running->table.maximum_seals >= point.config.table.maximum_seals
          || running->commit.maximum_observers
               != point.config.commit.maximum_observers)
            continue;
        cut = memory;
        std::printf(
          "first stage at %" PRIu64 " MiB: W %" PRIu32 ", seals %" PRIu32
          " of %" PRIu32 ", observers %" PRIu32 " of %" PRIu32 "\n",
          memory / 1_MiB,
          running->table.maximum_writable,
          running->table.maximum_seals,
          point.config.table.maximum_seals,
          running->commit.maximum_observers,
          point.config.commit.maximum_observers);
    }
    require(
      cut.has_value(),
      "no shard had the first stage cut a seal slot and keep every observer");
    if constexpr (measured_layout)
        require(
          *cut == measured_seal_slot_cut,
          "the first shard whose seal slots are cut before its observers "
          "moved");
}
// A start's lease is fitted in tasks and handles as in bytes: at the smallest
// point, the fewest tasks (handles) of a lease whose start fits are what the
// least start the fitting derives holds, and one fewer is refused naming the
// lease, the start and that unit.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Classes>
void fit_names_lease_units(
  resource::resource_manager& manager, Classes classes_of) {
    using fitting = local_engine_fitting<Backend, Owner, Clock>;
    const auto point = point_at<Clock, Backend, Owner>(
      manager,
      classes_of,
      smallest_point<Clock, Backend, Owner>(manager, classes_of));
    const auto& budgets = point.budgets;
    static constexpr std::uint32_t most = most_units;
    const auto fitted_on = [&](std::uint32_t tasks, std::uint32_t handles) {
        return fitting::fit_start(
          budgets.appends,
          budgets.readers,
          budgets.metadata,
          budgets.maintenance,
          {budgets.shared, tasks, handles},
          point.config);
    };
    for (const auto unit : {engine_unit::tasks, engine_unit::handles}) {
        const bool tasks = unit == engine_unit::tasks;
        const auto limits = [tasks](std::uint32_t count) {
            return tasks ? std::pair{count, most} : std::pair{most, count};
        };
        std::uint32_t low = 0, high = most;
        while (high - low > 1) {
            const auto mid = low + (high - low) / 2;
            const auto [t, h] = limits(mid);
            if (fitted_on(t, h))
                high = mid;
            else
                low = mid;
        }
        std::printf(
          "the fewest %s of a lease whose start fits: %" PRIu32 "\n",
          tasks ? "tasks" : "handles",
          high);
        require(high > 1, "a start's lease was not fitted in that unit");
        const auto [t, h] = limits(high - 1);
        const auto refused = fitted_on(t, h);
        const auto* short_of = refused ? nullptr
                                       : std::get_if<engine_shortfall>(
                                           &refused.error());
        require(
          short_of != nullptr && short_of->budget == engine_budget::lease
            && short_of->need == engine_need::start && short_of->unit == unit
            && short_of->needed == high && short_of->held == high - 1,
          "a lease one short of what the least start holds was not refused "
          "naming the lease, the start and the unit");
    }
}
// At the smallest point the start's working sets are
// fitted down, the decodes to the codec's floor, and the table lists fewer
// places than its catalog; at the least shard where the first stage keeps
// more than one writable segment, a smaller share of the class lowers the
// writable segments, as far as a catalog past the places they list fits and
// no further.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Classes>
void fit_lowers_writable(
  resource::resource_manager& manager, Classes classes_of) {
    using fitting = local_engine_fitting<Backend, Owner, Clock>;
    const auto least = smallest_point<Clock, Backend, Owner>(
      manager, classes_of);
    // On the smallest point's own share: the sets of the least halving step
    // that reaches the largest catalog the sets give.
    {
        const auto point = point_at<Clock, Backend, Owner>(
          manager, classes_of, least);
        const auto made = fit_on<fitting>(point.budgets, point.config);
        require(made.has_value(), "the smallest point refused its start");
        const auto steps = catalog_steps_at<Clock, Backend, Owner>(point);
        require(steps.has_value(), "the smallest point refused its start");
        // The read-back sets at the largest object the store holds, below
        // the defaults.
        const auto floor = made->merge.wal.working_bytes;
        std::printf(
          "smallest point: W %" PRIu32 ", C %" PRIu32 ", places %" PRIu64
          ", least step %" PRIu32 " of %" PRIu32 ", decode %" PRIu64
          ", tail window %" PRIu64 "\n",
          made->table.maximum_writable,
          made->table.maximum_restart_catalog,
          made->table.listed_unsealed(),
          steps->least,
          steps->last,
          floor.value(),
          made->merge.tail_window.value());
        require(
          steps->least != 0 && fitting::same_start_sets(*made, steps->at_least)
            && made->table.maximum_restart_catalog == steps->floors,
          "the start's working sets are not the least halving step's that "
          "reaches the largest catalog at the smallest point");
        // The largest object, or what its retained windows are charged past
        // its own bytes when that is more: those its bytes fill and two at
        // its ends; with the codec's metadata ceiling beyond it.
        const auto& walk = made->merge.wal;
        const auto object = largest_store_object(
                              made->maximum_batch_bytes,
                              made->policy,
                              made->wal.alignment)
                              .value();
        const auto window = walk.reader.window_bytes.value();
        const auto served = bytes::charge(walk.reader.window_bytes).value();
        const auto retained = (object * served + window - 1) / window
                              + 2 * served;
        const byte_count held{
          std::max(object, retained - object)
          + walk.decode_metadata_bytes.value()};
        require(
          floor == held && floor < wal_scan_limits{}.working_bytes
            && made->merge.segment.working_bytes == floor,
          "the start's read-back sets are not what a check holds at the "
          "smallest point");
        require(
          made->table.listed_unsealed() < made->table.maximum_restart_catalog,
          "the table lists as many places as its catalog");
    }
    // The least shard, a MiB at a time from the smallest point, whose first
    // stage keeps more than one writable segment.
    auto lowering = least;
    for (;; lowering += 1_MiB) {
        require(
          lowering <= 1_GiB,
          "no shard to 1 GiB keeps more than one writable segment");
        const auto at = point_at<Clock, Backend, Owner>(
          manager, classes_of, lowering);
        const auto kept = fitting::fit_running(
          at.budgets.appends, at.budgets.readers, at.config);
        require(kept.has_value(), "a shard above the least refused its owners");
        if (kept->table.maximum_writable > 1) break;
    }
    std::printf(
      "the first stage keeps more than one writable segment from %" PRIu64
      " MiB\n",
      lowering / 1_MiB);
    if constexpr (measured_layout)
        require(
          lowering == measured_lowering_point,
          "the least shard keeping more than one writable segment moved");
    const auto point = point_at<Clock, Backend, Owner>(
      manager, classes_of, lowering);
    const auto& budgets = point.budgets;
    const auto& appends = budgets.appends;
    const auto& readers = budgets.readers;
    const auto running = fitting::fit_running(appends, readers, point.config);
    require(running.has_value(), "the lowering point refused its owners");
    const auto first = take(fitting::fitted_charge(appends, readers, *running));
    const auto writable = running->table.maximum_writable;
    const auto fitted_on = [&](std::uint64_t bytes) {
        return fit_on<fitting>(budgets, point.config, byte_count{bytes});
    };
    // The least share that keeps the first stage's W, found by halving; a
    // byte less lowers W.
    std::uint64_t low = 0, high = budgets.shared.value();
    while (high - low > 1) {
        const auto mid = low + (high - low) / 2;
        const auto made = fitted_on(mid);
        if (made && made->table.maximum_writable == writable)
            high = mid;
        else
            low = mid;
    }
    const auto made = fitted_on(low);
    require(made.has_value(), "a share a byte short of W refused the start");
    const auto w = made->table.maximum_writable;
    const auto catalog = made->table.maximum_restart_catalog;
    std::printf(
      "lowered on a share of %" PRIu64 " (a byte below %" PRIu64 "): W %" PRIu32
      " of %" PRIu32 ", C %" PRIu32 ", places %" PRIu64 "\n",
      low,
      high,
      w,
      writable,
      catalog,
      made->table.listed_unsealed());
    require(
      w < writable && made->table.listed_unsealed() < catalog,
      "lowering the writable segments left the catalog no place past its "
      "unsealed ones");
    // What the made engine's owners hold beside the lease is no more than at
    // the first stage's W, and with the start's fits the share.
    const auto lowered = take(fitting::fitted_charge(appends, readers, *made));
    const auto [lease, held] = plan_lease<fitting>(
      budgets, *made, byte_count{low});
    std::printf(
      "lowered start charge: appends %" PRIu64 " of %" PRIu64
      ", readers %" PRIu64 " of %" PRIu64 ", start %" PRIu64 " of %" PRIu64
      "\n",
      lowered.appends.value(),
      first.appends.value(),
      lowered.readers.value(),
      first.readers.value(),
      held.bytes.value(),
      lease.bytes.value());
    require(
      lowered.appends <= first.appends && lowered.readers <= first.readers,
      "lowering the writable segments raised what the owners hold");
    require(
      held.bytes <= lease.bytes,
      "the lowered start does not fit the share beside its owners");
    // The least share whose plan fits, found by halving, is its start beside
    // what the owners hold at the W it lowered to (not at the first
    // stage's), and a byte less is refused naming the share.
    {
        std::uint64_t none = 0, some = budgets.shared.value();
        while (some - none > 1) {
            const auto mid = none + (some - none) / 2;
            if (fitted_on(mid))
                some = mid;
            else
                none = mid;
        }
        const auto least = fitted_on(some);
        require(least.has_value(), "the least share's plan was refused");
        const auto c = least->table.maximum_restart_catalog;
        const auto w_least = least->table.maximum_writable;
        const auto start = take(
          fitting::lease_charge(appends, *least, c, std::min(c, 2 * w_least)));
        const auto owners = take(
          fitting::fitted_charge(appends, readers, *least));
        std::printf(
          "least share %" PRIu64 ": W %" PRIu32 " of %" PRIu32 ", C %" PRIu32
          ", start %" PRIu64 ", owners %" PRIu64 " at W %" PRIu32 ", %" PRIu64
          " at W %" PRIu32 "\n",
          some,
          w_least,
          writable,
          c,
          start.bytes.value(),
          owners.appends.value() + owners.readers.value(),
          w_least,
          first.appends.value() + first.readers.value(),
          writable);
        require(
          w_least < writable
            && start.bytes.value() + owners.appends.value()
                   + owners.readers.value()
                 == some,
          "the least share is not the least start beside what the owners "
          "hold at the writable segments it was fitted for");
        const auto refused = fitted_on(some - 1);
        const auto* short_of = refused ? nullptr
                                       : std::get_if<engine_shortfall>(
                                           &refused.error());
        require(
          short_of != nullptr && short_of->budget == engine_budget::shared
            && short_of->need == engine_need::start
            && short_of->unit == engine_unit::bytes
            && short_of->held == some - 1 && short_of->needed >= some,
          "a share a byte short of the least plan was not refused naming the "
          "share");
    }
    // One more writable segment, and no catalog past its places fits the
    // share beside what the owners hold there.
    auto more = *made;
    more.table.maximum_writable = w + 1;
    more.table.maximum_prepared = w + 1;
    more.append.maximum_segments = w + 1;
    more.decisions.decisions = std::max(
      more.decisions.decisions, 2 * (w + 1) + more.checkpoint.pins.decisions);
    const auto past = static_cast<std::uint32_t>(
      more.table.listed_unsealed() + 1);
    more.table.maximum_restart_catalog = past;
    more.merge.obligations = past * more.wal.retained_files;
    const auto owners = take(fitting::fitted_charge(appends, readers, more));
    const auto start = take(
      fitting::lease_charge(appends, more, past, std::min(past, 2 * (w + 1))));
    require(
      start.bytes.value() + owners.appends.value() + owners.readers.value()
        > low,
      "the writable segments were lowered further than the catalog needed");
}

// What a start over its catalog is watched by: told just before the start, with
// the engine that starts and how many entries its catalog has, and once it has
// returned; and whether what it was given to fail failed in it.
struct unwatched_start final {
    template<typename Backend, typename Engine>
    void opened(Backend&, const Engine&, std::uint32_t) noexcept {}
    void closed() noexcept {}
    [[nodiscard]] bool failed() const noexcept { return false; }
};
// The writable segments and the catalog entries an engine is asked for.
struct catalog_bound final {
    std::uint32_t writable, catalog;
};
// A start over a catalog of C entries, 2W of them unsealed with PREPAREs
// after their boundary and the rest sealed empty, at the point of a shard
// whose classes are `classes` (budgets_at()), W and C at most `most` when it is
// given: it succeeds, and its lease's peak is at most what the engine says such
// a start holds (lease_charge()), within the lease. With a failure `watch` gave
// it, the start may fail; either way its lease holds nothing once it returns,
// the stop that follows succeeds unless the shard told that one of its logs
// failed since, and no budget holds anything after it. The
// fake device keeps every file in memory, so no file is preallocated and WAL
// files are 8 MiB.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer,
  typename Watch = unwatched_start>
seastar::future<> start_at_catalog(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  resource::resource_manager& manager,
  resource::resource_config classes,
  Driver drive,
  Timer& timer,
  Watch watch = {},
  std::optional<catalog_bound> most = std::nullopt) {
    using fitting = local_engine_fitting<Backend, Owner, Clock>;
    const auto policy = codec::limits::defaults();
    auto asked = point_configuration<fitting>();
    asked.wal.capacity_bytes = byte_count{8_MiB};
    asked.wal.preallocation_bytes = {};
    asked.writer.preallocation_bytes = {};
    asked.writer.preallocation_extension_bytes = {};
    if (most) {
        asked.table.maximum_writable = most->writable;
        asked.table.maximum_creations = std::min(
          asked.table.maximum_creations, most->writable);
        asked.table.maximum_prepared = most->writable;
        asked.table.maximum_restart_catalog = most->catalog;
    }
    const auto point = budgets_at<Clock, Backend, Owner>(
      manager, classes, std::move(asked));
    require(point.has_value(), "the point refused its budgets");
    const auto& budgets = point->budgets;
    const auto& config = point->config;
    const auto made = fitted_on<fitting>(budgets, config);
    seastar::abort_source abort;
    codec::cooperative_work work{policy, abort};
    co_await installation_contract::bootstrap(
      files, owner, spec, budgets.metadata, work, drive);
    const std::array devices{spec};
    const auto writable = made.table.maximum_writable;
    const auto catalogued = made.table.maximum_restart_catalog;
    const auto unsealed = std::min(catalogued, 2 * writable);
    const auto sealed = catalogued - unsealed;
    std::printf(
      "start at C: %" PRIu64 " MiB, W %" PRIu32 ", C %" PRIu32
      ", lease %" PRIu64 "\n",
      classes.total_memory().value() / 1_MiB,
      writable,
      catalogued,
      plan_lease<fitting>(budgets, made).limits.bytes.value());
    const auto make = [&] {
        return take(
          engine_on<Clock>(files, owner, devices, spec, budgets, config));
    };
    const auto listing = [](std::uint64_t entries) {
        std::vector<recovery_catalog_entry> catalog;
        catalog.reserve(entries);
        for (std::uint64_t generation = 1; generation <= entries; ++generation)
            catalog.push_back(listed(generation));
        return catalog;
    };
    // Each life makes segments, sealing those below `seal_below` as they are
    // made and writing one request to each of the rest; with `kept`, its
    // stop's checkpoint keeps the cutoff below them, so the next start reads
    // them again.
    const auto life = [&](
                        std::uint64_t listed_entries,
                        std::uint64_t from,
                        std::uint64_t to,
                        std::uint64_t seal_below,
                        bool kept) -> seastar::future<> {
        lifecycle::told heard;
        auto engine = make();
        runtime::first_failure failed;
        try {
            const auto catalog = listing(listed_entries);
            const auto began = co_await drive.lifecycle(engine.start(
              timer, timer.deadlines(), catalog, {heard.sink(), {}, {}}, 0));
            take(began.failure.outcome());
            auto& table = *engine->table();
            for (auto generation = from; generation < to; ++generation) {
                shared_out<Clock>(*engine);
                const auto target = take(
                  co_await drive.lifecycle(
                    table.create(lifecycle::creation(spec, generation), work)));
                if (generation < seal_below) {
                    take((co_await drive.lifecycle(
                            table.seal(appends::context(generation))))
                           .failure.outcome());
                    continue;
                }
                co_await lifecycle::append_one<Clock>(
                  *engine->append(),
                  target,
                  100,
                  generation,
                  budgets.appends,
                  work,
                  drive,
                  timer);
            }
            if (kept) engine->checkpoint()->keep_cutoff();
        } catch (...) {
            failed.observe(std::current_exception());
        }
        failed.observe(co_await drive.lifecycle(engine->stop()));
        take(failed.outcome());
    };
    // The sealed segments and W written; then W more beside the W the
    // restart takes in.
    co_await life(0, 1, sealed + writable + 1, sealed + 1, false);
    co_await life(
      sealed + writable, sealed + writable + 1, sealed + unsealed + 1, 0, true);
    lifecycle::told heard;
    auto engine = make();
    runtime::first_failure failed;
    bool lost = false;
    try {
        const auto catalog = listing(catalogued);
        watch.opened(files, *engine, catalogued);
        const auto began = co_await drive.lifecycle(engine.start(
          timer,
          timer.deadlines(),
          catalog,
          {heard.sink(),
           [&lost](const local_storage_failure& failure) noexcept {
               lost = lost || is_shard_log(failure.path);
           },
           {}},
          0));
        watch.closed();
        const auto lease = engine.lease().snapshot();
        if (watch.failed()) {
            std::printf(
              "start at C with a failure: %s\n",
              began.failure.failed() ? "failed" : "started");
        } else {
            take(began.failure.outcome());
        }
        const auto bound = take(
          fitting::lease_charge(engine.lease(), made, catalogued, unsealed));
        std::printf(
          "start at C: lease peak %" PRIu64 " of %" PRIu64 " (lease %" PRIu64
          "), peak tasks %" PRIu64 " of %" PRIu64 ", peak handles %" PRIu64
          " of %" PRIu64 "\n",
          lease.peak_bytes,
          bound.bytes.value(),
          engine.lease().limits().bytes.value(),
          lease.peak_tasks,
          bound.tasks,
          lease.peak_handles,
          bound.handles);
        require(
          watch.failed()
            || (began.state == engine_state::ready && began.restarted
                && began.recovered + began.adoptable == unsealed),
          "a start over its catalog did not take in every unsealed segment");
        require(
          lease.peak_bytes <= bound.bytes.value()
            && bound.bytes <= engine.lease().limits().bytes,
          "a start over its catalog held more of its lease than its lease "
          "charge, or that charge is past the lease");
        require(
          lease.peak_tasks <= bound.tasks
            && lease.peak_handles <= bound.handles,
          "a start over its catalog held more of its lease's tasks or "
          "handles than its lease charge");
    } catch (...) {
        watch.closed();
        failed.observe(std::current_exception());
    }
    const auto stopped = co_await drive.lifecycle(engine->stop());
    if (!watch.failed() || !lost) failed.observe(stopped);
    take(failed.outcome());
    budgets.require_released();
}

// The seal case's limits: a prepared place for each writable one, and
// portions placed by size.
inline local_engine_config seal_configuration() {
    auto config = configuration();
    config.table.maximum_prepared = config.table.maximum_writable;
    config.append.segment_placement_bytes
      = local_append_config{}.segment_placement_bytes;
    return config;
}
// The foreground bytes whose start of `config` fits a catalog `past` entries
// beyond the places the table lists with the start's sets at their floors: the
// fitting takes the largest catalog any of its sets give.
template<typename Fitting>
byte_count shared_past_places(
  const engine_budgets& budgets,
  const local_engine_config& config,
  std::uint32_t past) {
    const auto running = Fitting::fit_running(
      budgets.appends, budgets.readers, config);
    require(running.has_value(), "a start's owners do not fit its budgets");
    std::uint32_t last = 0;
    while (Fitting::scale_start(*running, last + 1))
        ++last;
    const auto room = take(
      Fitting::room_at(budgets.appends, budgets.readers, {}, *running));
    const auto held = take(
      Fitting::room_charge(
        room,
        Fitting::start_sets(*running, last),
        static_cast<std::uint32_t>(running->table.listed_unsealed() + past)));
    return byte_count{room.beside + held.bytes.value()};
}
// With the catalog C the engine derives from its lease, and the cutoff held so
// that no checkpoint passes a mark: each seal takes a sealed place until C -
// (2W
// + P + D) are taken; the next waits for a place and its segment stays
// unsealed, so a restart looks for no more than C; once the hold goes and a
// checkpoint passes the marks, the seal ends. With the cutoff kept for good,
// the seal that waits is told.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer>
seastar::future<> seal_past_catalog(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  const engine_budgets& budgets,
  Driver drive,
  Timer& timer) {
    using fitting = local_engine_fitting<Backend, Owner, Clock>;
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    co_await installation_contract::bootstrap(
      files, owner, spec, budgets.metadata, work, drive);
    const std::array devices{spec};
    const auto config = seal_configuration();
    // A catalog 16 entries past the table's places.
    const auto shared = shared_past_places<fitting>(budgets, config, 16);
    const auto made = fitted_on<fitting>(budgets, config, shared);
    const auto catalog = made.table.maximum_restart_catalog;
    const auto places = made.table.restart_headroom();
    std::printf(
      "seal past C: C %" PRIu32 " of %" PRIu32 ", %" PRIu32 " sealed places\n",
      catalog,
      config.table.maximum_restart_catalog,
      places);
    require(
      catalog < config.table.maximum_restart_catalog && places != 0,
      "the catalog was not derived from the lease");
    lifecycle::told heard;
    std::vector<sealed_places_pressure> told;
    told.reserve(8);
    auto engine = made_engine<Clock>(
      files, owner, devices, spec, budgets, config, shared);
    runtime::first_failure failed;
    try {
        const auto began = co_await drive.lifecycle(engine.start(
          timer,
          timer.deadlines(),
          {},
          {heard.sink(),
           {},
           {},
           {},
           {},
           [&told](const sealed_places_pressure& pressure) noexcept {
               if (told.size() != told.capacity()) told.push_back(pressure);
           }},
          0));
        take(began.failure.outcome());
        auto& table = *engine->table();
        std::optional cutoff{
          take(co_await drive.lifecycle(engine->checkpoint()->hold_cutoff()))};
        const auto written =
          [&](std::uint64_t generation) -> seastar::future<> {
            shared_out<Clock>(*engine);
            const auto target = take(
              co_await drive.lifecycle(
                table.create(lifecycle::creation(spec, generation), work)));
            co_await lifecycle::append_one<Clock>(
              *engine->append(),
              target,
              100,
              generation,
              budgets.appends,
              work,
              drive,
              timer);
        };
        for (std::uint64_t generation = 1; generation <= places; ++generation) {
            co_await written(generation);
            take((co_await drive.lifecycle(
                    table.seal(appends::context(generation))))
                   .failure.outcome());
        }
        const auto past = std::uint64_t{places} + 1;
        co_await written(past);
        auto waiting = table.seal(appends::context(past));
        co_await lifecycle::pass<Clock>(drive, timer, 5);
        require(
          !waiting.available() && told.empty()
            && table.life(appends::context(past)) != segment_life::sealed,
          "a seal past the catalog did not wait for a place");
        cutoff.reset();
        take(co_await drive.lifecycle(engine->checkpoint()->request()));
        take((co_await drive.lifecycle(std::move(waiting))).failure.outcome());
        require(
          table.life(appends::context(past)) == segment_life::sealed,
          "a seal that waited for a place did not end once one was free");

        // Each seal takes a place that no checkpoint frees again.
        engine->checkpoint()->keep_cutoff();
        auto last = past;
        std::optional<decltype(table.seal(appends::context(last)))> refused;
        while (!refused) {
            require(
              last++ <= past + places, "a seal past the catalog did not wait");
            co_await written(last);
            auto sealing = table.seal(appends::context(last));
            co_await lifecycle::eventually<Clock>(drive, timer, [&] {
                return sealing.available() || !told.empty();
            });
            if (told.empty())
                take((co_await drive.lifecycle(std::move(sealing)))
                       .failure.outcome());
            else
                refused.emplace(std::move(sealing));
        }
        require(
          !refused->available() && last >= past + places && told.size() == 1
            && told[0].waiting == 1 && told[0].places == places,
          "a seal past the catalog was not told it waits for a place");
        take(
          co_await drive.lifecycle(
            table.close_segment(appends::context(last))));
        static_cast<void>(co_await drive.lifecycle(std::move(*refused)));
    } catch (...) {
        failed.observe(std::current_exception());
    }
    failed.observe(co_await drive.lifecycle(engine->stop()));
    take(failed.outcome());
}

// One row as the record reads it.
inline void print_scale_row(const scale_row& row) {
    std::printf(
      "fit %5" PRIu64 " MiB: F %" PRIu64 " M %" PRIu64 " A %" PRIu64
      " R %" PRIu64 " K %" PRIu64,
      row.total / 1_MiB,
      row.foreground,
      row.maintenance,
      row.appends,
      row.readers,
      row.cache);
    if (row.shortfall) {
        std::printf(
          " first %" PRIu32 " refused budget %d need %d unit %d needed %" PRIu64
          " held %" PRIu64 "\n",
          row.first,
          static_cast<int>(row.shortfall->budget),
          static_cast<int>(row.shortfall->need),
          static_cast<int>(row.shortfall->unit),
          row.shortfall->needed,
          row.shortfall->held);
        return;
    }
    const auto& made = *row.fitted;
    std::printf(
      " W %" PRIu32 " (first %" PRIu32 ") C %" PRIu32 " U %" PRIu64
      " (appends %" PRIu64 ", readers %" PRIu64 ") lease %" PRIu64
      " (%.0f%%) held at C %" PRIu64 " (%" PRIu64 " tasks, %" PRIu64
      " handles) metadata %" PRIu64 " (%" PRIu64 " tasks, %" PRIu64
      " handles) of %" PRIu64 " seals %" PRIu32 " observers %" PRIu32
      " wal %" PRIu64 "+%" PRIu64 " walk %" PRIu64 "+%" PRIu64
      " window %" PRIu64 " cursors %" PRIu32 " records %" PRIu32
      " tail %" PRIu64 " write %" PRIu64 " jobs %" PRIu32 "/%" PRIu32
      " decisions %" PRIu32 " obligations %" PRIu32 " seal wal %" PRIu64
      " seal walk %" PRIu64 " seal write %" PRIu64 "\n",
      made.table.maximum_writable,
      row.first,
      made.table.maximum_restart_catalog,
      row.start_appends + row.start_readers,
      row.start_appends,
      row.start_readers,
      row.lease,
      100.0 * static_cast<double>(row.lease)
        / static_cast<double>(row.foreground),
      row.held,
      row.held_tasks,
      row.held_handles,
      row.owned.bytes.value(),
      row.owned.tasks,
      row.owned.handles,
      row.metadata,
      made.table.maximum_seals,
      made.commit.maximum_observers,
      made.merge.wal.working_bytes.value(),
      made.merge.wal.decode_metadata_bytes.value(),
      made.merge.segment.working_bytes.value(),
      made.merge.segment.decode_metadata_bytes.value(),
      made.merge.wal.reader.window_bytes.value(),
      made.merge.cursors,
      made.merge.records,
      made.merge.tail_window.value(),
      made.merge.write_bytes.value(),
      made.inventory_jobs,
      made.publications.jobs,
      made.decisions.decisions,
      made.merge.obligations,
      made.table.wal_scan.working_bytes.value(),
      made.table.scan.working_bytes.value(),
      made.table.seal_write_bytes.value());
}

} // namespace kwaque::storage::testing::local_engine_contract
