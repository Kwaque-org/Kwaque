#pragma once

#include "src/base/units.h"
#include "src/codec/cooperative.h"
#include "src/codec/digest.h"
#include "src/codec/envelope.h"
#include "src/codec/limits.h"
#include "src/runtime/file_error.h"
#include "src/runtime/first_failure.h"
#include "src/runtime/time.h"
#include "src/storage/checkpoint.h"
#include "src/storage/device_placement.h"
#include "src/storage/fragment_table.h"
#include "src/storage/local_control.h"
#include "src/storage/local_engine.h"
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
#include "src/storage/tests/local_append_contract.h"
#include "src/storage/tests/local_append_test_access.h"
#include "src/storage/tests/local_installation_contract.h"
#include "src/storage/tests/local_store_contract.h"
#include "src/storage/tests/recovery_contract.h"
#include "src/storage/tests/recovery_successor_contract.h"
#include "src/storage/tests/segment_lifecycle_contract.h"
#include "src/storage/tests/segment_table_test_access.h"
#include "src/storage/tests/segment_test_support.h"
#include "src/storage/tests/segment_writer_contract.h"
#include "src/storage/tests/wal_writer_contract.h"
#include "src/storage/workload_budget.h"

#include <seastar/core/abort_source.hh>
#include <seastar/core/future.hh>
#include <seastar/core/memory.hh>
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
#include <limits>
#include <memory>
#include <new>
#include <optional>
#include <span>
#include <stdexcept>
#include <string>
#include <type_traits>
#include <utility>
#include <vector>

namespace kwaque::storage {
// What an engine is told when a checkpoint becomes durable, for the cases
// that measure it.
class local_engine_test_access final {
public:
    template<typename Engine>
    static void
    checkpointed(Engine& engine, const checkpoint_mark& told) noexcept {
        engine.checkpointed(told);
    }
    // The log of the shard's seal decisions, once a start made it: what it
    // holds is what its bound counts.
    template<typename Engine>
    static auto* decisions(const Engine& engine) noexcept {
        return engine.decisions_.get();
    }
    // The shard's WAL writer, once a start made it.
    template<typename Engine>
    static auto* wal(const Engine& engine) noexcept {
        return engine.writer_.get();
    }
};
} // namespace kwaque::storage

namespace kwaque::storage::testing::local_engine_contract {
using store_contract::require;
using store_contract::take;
namespace appends = local_append_contract;
namespace lifecycle = segment_lifecycle_contract;
namespace segments = segment_writer_contract;

// An engine's limits under the tests' allocation profile, for two writable
// segments.
inline local_engine_config configuration() {
    local_engine_config config{.wal = wal_writer_contract::configuration()};
    config.commit.outstanding_groups = 2;
    config.commit.maximum_wait = runtime::monotonic_duration{0};
    config.checkpoint = {.pins = {}, .metadata = store_contract::limits()};
    config.table = lifecycle::configuration();
    config.table.maximum_writable = 2;
    // The bounds these contracts were written for, every portion placed in
    // its segment among them.
    config.append.maximum_segments = 64;
    config.append.maximum_requests = 64;
    config.append.segment_placement_bytes = byte_count{0};
    config.table.maximum_creations = 1;
    config.cache = {.capacity = byte_count{2_MiB}};
    config.writer = segments::configuration();
    config.writer.admission.working_bytes = byte_count{1_MiB};
    config.metadata = store_contract::limits();
    config.decisions = {store_contract::limits(), 16};
    config.merge = recovery_successor_contract::merge_limits();
    config.id_block = 4;
    config.reserved_append_handles = 4;
    return config;
}
// An engine's limits for the cases that need the WAL to grow: small groups
// are placed in the WAL, as by default, and reach their segment later.
inline local_engine_config wal_placed() {
    auto config = configuration();
    config.append.segment_placement_bytes = byte_count{256_KiB};
    return config;
}
// The sampler's part: every pool's share for the shard, `bytes` each, as of
// now.
template<runtime::monotonic_clock Clock, typename Engine>
void shared_out(Engine& engine, byte_count bytes = byte_count{1_GiB}) {
    std::vector<device_pool_share> shares(
      engine.placement()->pools(), device_pool_share{true, false, bytes});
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

// One catalog entry as a segment's owner of segments lists it.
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
// Each table of them is a fragment_table, whose fragments stay one
// allocation under every charge model by its own definition.
static_assert(sizeof(engine_entry_outcome) == 120);
static_assert(sizeof(engine_found_sealed) == 488);

// One shard's storage through three lives of its process. A store that was
// never used starts ready and takes a segment and an append; stopped, it
// closes that segment unsealed. Started again with the segment in its
// owner's catalog, it restarts: the segment is told as recovered and takes
// no append, a new one does, and the recovered one is removed as what it is,
// not sealed, which the durable checkpoint has to let go of first. A third
// segment is sealed there, and the stop takes the checkpoint that lets go
// of it. Started a third time with the
// removed segment listed as expiring and the sealed one not listed at all,
// the first is reported gone and the unsealed one is recovered: a start
// does not fail on a segment that was sealed before a clean stop.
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
  workload_budget& budget,
  workload_budget& reserve,
  Driver drive,
  Timer& timer) {
    using engine_type = local_engine<Backend, Owner, Clock>;
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    co_await installation_contract::bootstrap(
      files, owner, spec, budget, work, drive);
    const std::array devices{spec};
    const auto a = appends::context(1);
    const auto b = appends::context(2);
    const auto make = [&] {
        return take(
          engine_type::make(
            {files, owner, devices, spec, 0, budget, budget, reserve, budget},
            configuration()));
    };
    // The sampler's part: the shard may promise this much of its one pool.
    const auto begin = [&](
                         engine_type& engine,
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
            const auto began = co_await begin(*engine, heard, {});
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
              *engine->append(), target, 100, 1, budget, work, drive, timer);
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
            const auto began = co_await begin(*engine, heard, catalog);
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
            // A new segment takes appends on the recovered store.
            shared_out<Clock>(*engine);
            const auto next = take(
              co_await drive.lifecycle(
                engine->table()->create(lifecycle::creation(spec, 2), work)));
            co_await lifecycle::append_one<Clock>(
              *engine->append(), next, 100, 2, budget, work, drive, timer);
            // The recovered one goes as what it is. The durable checkpoint
            // pins its last footer: the removal has it let go first.
            const auto gone = co_await drive.lifecycle(
              engine->table()->remove({a, std::nullopt}));
            take(gone.failure.outcome());
            require(
              gone.verdict == authorization_verdict::authorized && gone.gone
                && !gone.settling && gone.removed >= 3
                && !engine->table()->life(a),
              "a recovered segment was not removed as not sealed");
            // A third segment is sealed; its seal answers with what it is
            // opened against. The stop below takes the checkpoint that lets
            // go of it, so the next catalog need not list the segment.
            const auto c = appends::context(3);
            shared_out<Clock>(*engine);
            const auto third = take(
              co_await drive.lifecycle(
                engine->table()->create(lifecycle::creation(spec, 3), work)));
            co_await lifecycle::append_one<Clock>(
              *engine->append(), third, 100, 3, budget, work, drive, timer);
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
            const auto began = co_await begin(*engine, heard, catalog);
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

// A stop asked while a start runs ends the start: the start stops at its
// next step, closes what it opened and leaves the shard stopped with what
// it was stopped by, changing no more of the store than a crash there would
// have, and the stop answers once the start has returned. The next start
// reads the store and is ready. `step` advances the start one event at a
// time, so that the stop comes while the start reads the store.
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
  workload_budget& budget,
  workload_budget& reserve,
  Driver drive,
  Timer& timer,
  Step step) {
    using engine_type = local_engine<Backend, Owner, Clock>;
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    co_await installation_contract::bootstrap(
      files, owner, spec, budget, work, drive);
    const std::array devices{spec};
    const auto make = [&] {
        return take(
          engine_type::make(
            {files, owner, devices, spec, 0, budget, budget, reserve, budget},
            configuration()));
    };
    const std::array catalog{listed(1)};
    {
        lifecycle::told heard;
        auto engine = make();
        runtime::first_failure failed;
        try {
            const auto began = co_await drive.lifecycle(engine->start(
              timer, timer.deadlines(), {}, {heard.sink(), {}, {}}, 0));
            take(began.failure.outcome());
            shared_out<Clock>(*engine);
            const auto target = take(
              co_await drive.lifecycle(
                engine->table()->create(lifecycle::creation(spec, 1), work)));
            co_await lifecycle::append_one<Clock>(
              *engine->append(), target, 100, 1, budget, work, drive, timer);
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
            auto starting = engine->start(
              timer, timer.deadlines(), catalog, {heard.sink(), {}, {}}, 0);
            // Into the restart's reading of the store.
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
        require(
          budget.snapshot().tasks == 0 && budget.snapshot().bytes == 0,
          "a start a stop ended still held a charge");
    }
    lifecycle::told heard;
    auto engine = make();
    runtime::first_failure failed;
    try {
        const auto began = co_await drive.lifecycle(engine->start(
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

// A control record older than its store is refused before anything is
// written. The record a store was made with, put back after a start made
// the first WAL file, says the store was never used, beside a WAL file it
// never handed out and with no segment listed. The start is refused and the
// record is as it was put back; the newer record put back again restarts
// the store as it was.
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
  workload_budget& budget,
  workload_budget& reserve,
  Driver drive,
  Timer& timer) {
    using engine_type = local_engine<Backend, Owner, Clock>;
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    co_await installation_contract::bootstrap(
      files, owner, spec, budget, work, drive);
    const std::array devices{spec};
    const auto make = [&] {
        return take(
          engine_type::make(
            {files, owner, devices, spec, 0, budget, budget, reserve, budget},
            configuration()));
    };
    const auto control = take(take(local_paths::make(spec.root)).control(0));
    const auto made = co_await store_contract::read_all_bytes(
      files, control, drive);
    // Started on what the record says, and refused on it.
    const auto life = [&]() -> seastar::future<engine_start> {
        lifecycle::told heard;
        auto engine = make();
        runtime::first_failure failed;
        engine_start began;
        try {
            began = co_await drive.lifecycle(engine->start(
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

    co_await store_contract::write_bytes(files, control, made, drive);
    const auto refused = co_await life();
    require(
      refused.failure.failed() && refused.state == engine_state::stopped
        && !refused.restarted,
      "a store with a WAL its record never handed out was taken as unused");
    const auto kept = refused.failure.outcome();
    require(
      !kept && kept.error().code() == errc::wrong_context,
      "a record older than its store was refused for another reason");
    require(
      co_await store_contract::read_all_bytes(files, control, drive) == made,
      "a refused start wrote over the record");

    co_await store_contract::write_bytes(files, control, used, drive);
    const auto again = co_await life();
    take(again.failure.outcome());
    require(
      again.state == engine_state::ready && again.restarted,
      "the store a refused start was given did not restart");
}

// A spare is no WAL file a control record hands out: the check that refuses
// a record older than its store passes it over. The record a store was made
// with, put back once the first WAL file the start made lies among the
// WAL's spares under its incarnation, which the record never handed out,
// starts the store as never used, and the spare is left as it was. Restart's
// inspection takes the store with its spares.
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
  workload_budget& budget,
  workload_budget& reserve,
  Driver drive,
  Timer& timer) {
    using engine_type = local_engine<Backend, Owner, Clock>;
    using control_type = local_control_owner<Backend, Owner>;
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    co_await installation_contract::bootstrap(
      files, owner, spec, budget, work, drive);
    const std::array devices{spec};
    const auto paths = take(local_paths::make(spec.root));
    const auto control = take(paths.control(0));
    const auto made = co_await store_contract::read_all_bytes(
      files, control, drive);
    const auto life = [&]() -> seastar::future<engine_start> {
        lifecycle::told heard;
        auto engine = take(
          engine_type::make(
            {files, owner, devices, spec, 0, budget, budget, reserve, budget},
            configuration()));
        runtime::first_failure failed;
        engine_start began;
        try {
            began = co_await drive.lifecycle(engine->start(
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
              budget,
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
    // Restart's inspection takes a store that keeps spares as it is.
    const auto inspected = take(
      co_await drive.lifecycle(inspect_local_recovery(
        files, owner, devices, budget, store_contract::limits(), work)));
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
      {intent, false},
      budget,
      store_contract::limits(),
      work));
}

// What interrupted publications left is removed by the store step, before
// anything a start publishes. Every attempt of the control record's next
// generation is left as a temporary, so that the first publication of the
// first start would find none free; beside them a temporary of each other
// kind of file the inspection knows on a store's one device (the store
// record's, a segment's three files', an object's, and each sequence's),
// and a WAL file's. The store step removes all but the WAL file's, writes and
// publishes nothing itself, and the start then publishes; the WAL file's is
// left until a restart's WAL takes it in.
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
  workload_budget& budget,
  workload_budget& reserve,
  Driver drive,
  Timer& timer) {
    using engine_type = local_engine<Backend, Owner, Clock>;
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    co_await installation_contract::bootstrap(
      files, owner, spec, budget, work, drive);
    const std::array devices{spec};
    const auto paths = take(local_paths::make(spec.root));
    const auto life = [&]() -> seastar::future<engine_start> {
        lifecycle::told heard;
        auto engine = take(
          engine_type::make(
            {files, owner, devices, spec, 0, budget, budget, reserve, budget},
            configuration()));
        runtime::first_failure failed;
        engine_start began;
        try {
            began = co_await drive.lifecycle(engine->start(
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
    // An object is published only beside a segment's three files, which
    // the inspection checks are there and reads nothing of.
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
    // The store record's temporary of its first generation holds the
    // store's identity, as an interrupted bootstrap's does: the inspection
    // reads it as a witness of that identity.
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
      files, owner, devices, budget, work, drive);
    take(made.failure.outcome());
    // What the store step left, before the start's first publication.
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
    // The WAL takes in what its directory holds only at a restart.
    take((co_await store_step(files, owner, devices, budget, work, drive))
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
  workload_budget& budget,
  workload_budget&,
  Driver drive,
  Timer&) {
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    co_await installation_contract::bootstrap(
      files, owner, spec, budget, work, drive);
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
      files, owner, devices, budget, work, drive);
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
      files, owner, devices, budget, work, drive);
    take(second.failure.outcome());
    require(
      second.temporaries_removed == left - maximum_start_temporaries
        && second.temporaries_beyond == 0 && co_await count() == 0,
      "the next start did not remove what the first left");
}

// A store not yet made keeps what its bootstrap resumes from: the
// temporary of its identity is its witness, kept by a start that finds the
// store incomplete and by the bootstrap that completes it. Once the store
// exists it is a temporary like any other. A name the inspection does not
// know fails the store step, as it did, and is left with every temporary.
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
  workload_budget& budget,
  workload_budget&,
  Driver drive,
  Timer&) {
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    co_await installation_contract::bootstrap(
      files, owner, spec, budget, work, drive);
    const std::array devices{spec};
    const auto paths = take(local_paths::make(spec.root));
    const auto identity = take(paths.store());
    const auto witness = recovery_contract::temporary_of(identity, 1, 0);
    // The identity's publication cut before its rename.
    take(
      co_await drive.lifecycle(files.rename(
        identity, witness, runtime::file_rename_policy::no_replace)));
    const auto refused = co_await store_step(
      files, owner, devices, budget, work, drive);
    require(
      refused.failure.failed() && refused.temporaries_removed == 0
        && co_await there(files, witness, drive),
      "a store whose identity is not published lost its witness, or "
      "started");
    const auto resumed = co_await store_step(
      files,
      owner,
      devices,
      budget,
      work,
      drive,
      local_store_intent::create_or_resume);
    take(resumed.failure.outcome());
    require(
      resumed.temporaries_removed == 0 && co_await there(files, witness, drive)
        && co_await there(files, identity, drive),
      "the bootstrap that resumed from a witness removed it, or did not "
      "publish the identity");
    const auto existing = co_await store_step(
      files, owner, devices, budget, work, drive);
    take(existing.failure.outcome());
    require(
      existing.temporaries_removed == 1
        && !co_await there(files, witness, drive),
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
      files, owner, devices, budget, work, drive);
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

// A WAL that zero-writes its files whole holds retained_files of them on
// its device from the store's first start: after it, after a restart, after
// a restart that finds one of its spares gone, as a crash between a spare's
// two directory syncs leaves it (the restart makes it again), and after
// restarts with fewer and more files configured (each start makes or
// removes spares to match). No file of another size is kept. Beside them
// each start holds the control reserve, zero-written whole: made by the
// first, found by the rest. A start configured to keep none is refused
// before it writes anything. Where `fill` can fill the device: a restart
// that finds a spare and the reserve gone on a device with no room for a
// whole file is still ready, one file short and with no reserve, which it
// reports and leaves no part of on the device; once there is room, the next
// start makes both.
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
  workload_budget& budget,
  workload_budget& reserve,
  Driver drive,
  Timer& timer,
  Fill fill = {}) {
    using engine_type = local_engine<Backend, Owner, Clock>;
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    co_await installation_contract::bootstrap(
      files, owner, spec, budget, work, drive);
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
        auto engine = take(
          engine_type::make(
            {files, owner, devices, spec, 0, budget, budget, reserve, budget},
            configured));
        runtime::first_failure failed;
        engine_start began;
        try {
            began = co_await drive.lifecycle(engine->start(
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
    // Its chain the recovered head and the successor made of a spare,
    // beside the rest as spares.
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

    // A spare lost again, its loss durable so that its bytes are free, on a
    // device with room for less than a whole file but what a start writes
    // besides.
    const auto relisted = take(
      co_await drive.lifecycle(files.list(directory, {})));
    require(!relisted.entries().empty(), "the WAL kept no spare to lose");
    take(
      co_await drive.lifecycle(files.remove_file(
        take(local_child_path(directory, relisted.entries()[0].name)))));
    take(co_await drive.lifecycle(files.sync_directory(directory)));
    // And the reserve, its loss durable too.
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

// A shard whose WAL holds its files keeps the control reserve beside them.
// With not a byte free on the device, the rotation that follows a full head
// publishes the control record in what the reserve held, which is given up
// for it and not made again while the shard runs. With not a byte free
// again, the next rotation is refused for want of space with nothing failed
// and nothing changed: the request that needed it is not written, and the
// WAL stays at its head. Room given back at once, it is not asked again
// for one sample period, so a request made meanwhile is not written
// either; once the period has passed, the rotation publishes and requests
// are durable again. Or, with `stopped_while_full`, the shard is stopped
// while the device stays full and the rotation stays refused: the stop
// answers, with no failure that fails the device, and leaves no temporary
// of a publication behind; with room back, the next start is ready on the
// store it left. Where `fill` cannot fill the device, nothing is run.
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
  workload_budget& budget,
  workload_budget& reserve,
  Driver drive,
  Timer& timer,
  space_refusal_end end,
  Fill fill) {
    using engine_type = local_engine<Backend, Owner, Clock>;
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    co_await installation_contract::bootstrap(
      files, owner, spec, budget, work, drive);
    const std::array devices{spec};
    const auto paths = take(local_paths::make(spec.root));
    const auto reserved = take(paths.reserve(0));
    auto config = wal_placed();
    config.wal = wal_writer_contract::with_defaults();
    config.wal.capacity_bytes = byte_count{64_KiB};
    config.wal.prepare_ahead = false;
    config.wal.retained_files = 4;
    lifecycle::told heard;
    auto engine = take(
      engine_type::make(
        {files, owner, devices, spec, 0, budget, budget, reserve, budget},
        config));
    runtime::first_failure failed;
    try {
        const auto began = co_await drive.lifecycle(engine->start(
          timer, timer.deadlines(), {}, {heard.sink(), {}, {}}, 0));
        take(began.failure.outcome());
        const bool made = take(
          co_await drive.lifecycle(files.exists(reserved)));
        require(
          began.control_reserve && made,
          "a start whose WAL holds its files did not make the control "
          "reserve");
        shared_out<Clock>(*engine);
        auto& append = *engine->append();
        // Its segment's writes land in a window zero-written before the
        // device fills, so that only the control device's publications meet
        // the full device.
        auto creation = lifecycle::creation(spec, 1);
        creation.writer.preallocation_bytes = byte_count{1_MiB};
        creation.writer.preallocation_extension_bytes = {};
        const auto target = take(
          co_await drive.lifecycle(engine->table()->create(creation, work)));
        if (!co_await fill(files, drive, std::optional<std::uint64_t>{0})) {
            failed.observe(co_await drive.lifecycle(engine->stop()));
            take(failed.outcome());
            co_return;
        }
        const auto file_of = [&] {
            return take(append.wal_end()).incarnation();
        };
        std::uint64_t logical = 100;
        // A request at the next offset, refused at its acceptance or not:
        // its outcome. Only a durable one moves the offset on, as a client
        // asks again at the offset of one not written.
        const auto attempt = [&]() -> seastar::future<local_append_outcome> {
            auto stages = append.append(
              target,
              co_await appends::request(
                appends::child_wire(logical, 1), budget, work),
              work);
            static_cast<void>(
              co_await drive.lifecycle(std::move(stages.accepted)));
            auto outcome = co_await drive.lifecycle(std::move(stages.result));
            if (outcome.status == local_append_status::durable) ++logical;
            co_return outcome;
        };
        // Requests until the head is full and the WAL rotates, every one
        // durable.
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
        // Not a byte free again: the next rotation is refused for want of
        // space, and nothing fails.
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
              files, owner, devices, budget, work, drive);
            take(made.failure.outcome());
            require(
              made.temporaries_removed == 0 && made.temporaries_unremoved == 0
                && made.temporaries_beyond == 0,
              "a stop on a full device left a publication's temporary");
            lifecycle::told after;
            auto next = take(
              engine_type::make(
                {files,
                 owner,
                 devices,
                 spec,
                 0,
                 budget,
                 budget,
                 reserve,
                 budget},
                config));
            const std::array catalog{listed(1)};
            runtime::first_failure again;
            try {
                const auto restarted = co_await drive.lifecycle(next->start(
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
        // Room back at once: within one sample period the rotation is not
        // asked again. lifecycle::pass() takes steps of 10 ms.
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
        // After it, the rotation publishes, and requests are durable again.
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

// A checkpoint whose bundle is refused for want of space with nothing of it
// visible gives up the control reserve and publishes the same bundle once
// more at once: with not a byte free on the device, a checkpoint asked for
// publishes, in what the reserve held, and the reserve is gone. Where `fill`
// cannot fill the device, nothing is run.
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
  workload_budget& budget,
  workload_budget& reserve,
  Driver drive,
  Timer& timer,
  Fill fill) {
    using engine_type = local_engine<Backend, Owner, Clock>;
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    co_await installation_contract::bootstrap(
      files, owner, spec, budget, work, drive);
    const std::array devices{spec};
    const auto paths = take(local_paths::make(spec.root));
    const auto reserved = take(paths.reserve(0));
    auto config = wal_placed();
    config.wal = wal_writer_contract::with_defaults();
    config.wal.retained_files = 4;
    lifecycle::told heard;
    auto engine = take(
      engine_type::make(
        {files, owner, devices, spec, 0, budget, budget, reserve, budget},
        config));
    runtime::first_failure failed;
    try {
        const auto began = co_await drive.lifecycle(engine->start(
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
        // Something for the checkpoint to carry: one durable request, its
        // segment synced.
        co_await lifecycle::append_one<Clock>(
          append, target, 100, 1, budget, work, drive, timer);
        if (!co_await fill(files, drive, std::optional<std::uint64_t>{0})) {
            failed.observe(co_await drive.lifecycle(engine->stop()));
            take(failed.outcome());
            co_return;
        }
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

// A failure seal whose decision is refused for want of space on the
// device that holds the control record, with nothing of it visible there,
// fences neither the decision log nor the control record, and fails
// nothing of the shard: it answers that it wants room. Asked again once the
// device has room, the same seal decides and seals. Where `fill` cannot
// fill the device, nothing is run.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer,
  typename Fill = no_fill>
seastar::future<> failure_seal_wants_room_for_decision(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  workload_budget& budget,
  workload_budget& reserve,
  Driver drive,
  Timer& timer,
  Fill fill = {}) {
    using engine_type = local_engine<Backend, Owner, Clock>;
    using access = local_engine_test_access;
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    co_await installation_contract::bootstrap(
      files, owner, spec, budget, work, drive);
    const std::array devices{spec};
    const auto a = appends::context(1);
    lifecycle::told heard;
    failures_heard failures;
    auto engine = take(
      engine_type::make(
        {files, owner, devices, spec, 0, budget, budget, reserve, budget},
        configuration()));
    runtime::first_failure failed;
    try {
        const auto began = co_await drive.lifecycle(engine->start(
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
              budget,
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
        if (!co_await fill(files, drive, std::optional<std::uint64_t>{0})) {
            failed.observe(co_await drive.lifecycle(engine->stop()));
            take(failed.outcome());
            co_return;
        }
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

// A body a WAL abandons whole is kept among its spares and made a later
// file of, and what is acknowledged in that file survives a crash. A start
// that finds every spare lost but the one its successor is made of, on a
// device with room for less than a whole file but what it writes besides,
// makes none (counted); with room back,
// the first rotation makes its successor in place, and the next successor
// is made ahead of a fresh file, zeros written whole: no spare is left. Its
// one flush is refused for want of space, as `found` arms it for the file's
// path (`found` answers that path when it arms), under a device that
// forgets what a failed flush covered: the body is abandoned whole, kept as
// a spare, and a later rotation makes its file of it, spares being taken
// oldest first, with its zeros never made durable. The batches acknowledged in
// it are written through its synchronized handle. The device crashes (`crash`
// stops the shard as the crash leaves it), and the next start finds every
// acknowledged batch: its recovered boundary covers the last. When `found`
// does not arm, the body made ahead is taken by the rotation, and only the
// end is asserted. Where `fill` cannot fill the device, nothing is run.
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
  workload_budget& budget,
  workload_budget& reserve,
  Driver drive,
  Timer& timer,
  Fill fill,
  Found found,
  Same same,
  Crash crash) {
    using engine_type = local_engine<Backend, Owner, Clock>;
    using access = local_engine_test_access;
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    co_await installation_contract::bootstrap(
      files, owner, spec, budget, work, drive);
    const std::array devices{spec};
    const auto paths = take(local_paths::make(spec.root));
    const auto a = appends::context(1);
    auto config = wal_placed();
    config.wal = wal_writer_contract::with_defaults();
    config.wal.capacity_bytes = byte_count{64_KiB};
    config.wal.prepare_ahead = true;
    config.wal.retained_files = 4;
    const auto make = [&] {
        return take(
          engine_type::make(
            {files, owner, devices, spec, 0, budget, budget, reserve, budget},
            config));
    };
    {
        lifecycle::told heard;
        auto engine = make();
        runtime::first_failure failed;
        try {
            take((co_await drive.lifecycle(engine->start(
                    timer, timer.deadlines(), {}, {heard.sink(), {}, {}}, 0)))
                   .failure.outcome());
        } catch (...) {
            failed.observe(std::current_exception());
        }
        failed.observe(co_await drive.lifecycle(engine->stop()));
        take(failed.outcome());
    }
    // Every spare but the one the next start's successor is made of lost,
    // its loss durable.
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
            const auto began = co_await drive.lifecycle(engine->start(
              timer, timer.deadlines(), {}, {heard.sink(), {}, {}}, 0));
            take(began.failure.outcome());
            require(
              began.restarted && began.wal_spares_unmade != 0,
              "a start with no room for the spares it lost made one");
            const bool emptied = co_await fill(files, drive, std::nullopt);
            require(emptied, "the device's filler was not given back");
            shared_out<Clock>(*engine);
            auto creation = lifecycle::creation(spec, 1);
            creation.writer.preallocation_bytes = byte_count{1_MiB};
            creation.writer.preallocation_extension_bytes = {};
            const auto target = take(
              co_await drive.lifecycle(
                engine->table()->create(creation, work)));
            auto& append = *engine->append();
            auto* wal = access::wal(*engine);
            const auto file_of = [&] {
                return take(append.wal_end()).incarnation();
            };
            // Durable requests until the WAL rotates.
            const auto rotated = [&]() -> seastar::future<> {
                const auto head = file_of();
                while (file_of() == head && logical != 4100)
                    co_await lifecycle::append_one<Clock>(
                      append, target, logical++, 1, budget, work, drive, timer);
                require(file_of() != head, "the WAL did not rotate");
            };
            co_await rotated();
            // The next successor, made ahead of a fresh file.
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
                // Spares are taken oldest first, each under a new name:
                // rotations until the head is the file made of it.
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
            // Acknowledged in the file made of it.
            for (int i = 0; i != 4; ++i)
                co_await lifecycle::append_one<Clock>(
                  append, target, logical++, 1, budget, work, drive, timer);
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
        const auto began = co_await drive.lifecycle(engine->start(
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

// A WAL that holds its files makes each successor of a spare, inline. When
// making one of a spare fails for a reason that is not its device's, here
// its open refused for want of descriptors (the caller's environment refuses
// each spare's next open), the spare goes back among the spares whole: the
// rotation is refused as pressure and asked again, which takes a spare, and
// never makes a fresh file beside the spares it kept. With the cutoff held,
// so that nothing is reclaimed meanwhile, the shard then holds exactly its
// limit of WAL files on its device. `found` is asked with the spares' paths
// before the rotation; it says whether the run refuses their next opens.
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
  workload_budget& budget,
  workload_budget& reserve,
  Driver drive,
  Timer& timer,
  Found found) {
    using engine_type = local_engine<Backend, Owner, Clock>;
    using access = local_engine_test_access;
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    co_await installation_contract::bootstrap(
      files, owner, spec, budget, work, drive);
    const std::array devices{spec};
    const auto paths = take(local_paths::make(spec.root));
    auto config = wal_placed();
    config.wal = wal_writer_contract::with_defaults();
    config.wal.capacity_bytes = byte_count{64_KiB};
    config.wal.prepare_ahead = false;
    config.wal.retained_files = 4;
    lifecycle::told heard;
    auto engine = take(
      engine_type::make(
        {files, owner, devices, spec, 0, budget, budget, reserve, budget},
        config));
    runtime::first_failure failed;
    try {
        take((co_await drive.lifecycle(engine->start(
                timer, timer.deadlines(), {}, {heard.sink(), {}, {}}, 0)))
               .failure.outcome());
        shared_out<Clock>(*engine);
        auto creation = lifecycle::creation(spec, 1);
        creation.writer.preallocation_bytes = byte_count{1_MiB};
        creation.writer.preallocation_extension_bytes = {};
        const auto target = take(
          co_await drive.lifecycle(engine->table()->create(creation, work)));
        auto& append = *engine->append();
        auto* wal = access::wal(*engine);
        const auto spares = take(paths.spares(0, local_spare_kind::wal));
        // The WAL's files on its device: its chain and every body in its
        // buckets, and its spares.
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
        // A request the refused rotation left unwritten is asked again at
        // its offset, as a client asks again.
        std::uint64_t logical = 100;
        for (std::uint32_t refused = 0;
             take(append.wal_end()).incarnation() == head && logical != 4100;) {
            const auto outcome = co_await appends::settle(
              append.append(
                target,
                co_await appends::request(
                  appends::child_wire(logical, 1), budget, work),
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

// A segment prepared and never activated is listed with no origin. A
// restart takes it in as prepared, and it is activated at the origin its
// owner then gives and takes appends. Listed so again once it was written,
// as though its activation record was lost, it is a conflict: the shard
// stays recovering and nothing is changed.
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
  workload_budget& budget,
  workload_budget& reserve,
  Driver drive,
  Timer& timer) {
    using engine_type = local_engine<Backend, Owner, Clock>;
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    co_await installation_contract::bootstrap(
      files, owner, spec, budget, work, drive);
    const std::array devices{spec};
    const auto a = appends::context(1);
    auto prepared = listed(1);
    prepared.logical_origin.reset();
    const std::array catalog{prepared};
    // One life of the shard: started on `catalogued`, then `body`, then
    // stopped.
    const auto life = [&](
                        std::span<const recovery_catalog_entry> catalogued,
                        auto body) -> seastar::future<> {
        lifecycle::told heard;
        auto engine = take(
          engine_type::make(
            {files, owner, devices, spec, 0, budget, budget, reserve, budget},
            configuration()));
        runtime::first_failure failed;
        try {
            const auto began = co_await drive.lifecycle(engine->start(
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
            *engine.append(), target, 100, 1, budget, work, drive, timer);
      });
    co_await life(
      catalog,
      [&](engine_type&, const engine_start& began) -> seastar::future<> {
          require(
            began.state == engine_state::recovering && began.prepared == 1
              && began.conflicts == 1,
            "a segment listed as never activated that was written was taken "
            "in as prepared");
          co_return;
      });
}

// A shard whose appends' budget holds fewer writable segments than it is
// configured for takes as many as the budget holds, and reports that many:
// each of them can be made, and one more waits as over the bound until a
// seal closes a writer.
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
  workload_budget& budget,
  workload_budget& reserve,
  Driver drive,
  Timer& timer) {
    using engine_type = local_engine<Backend, Owner, Clock>;
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    co_await installation_contract::bootstrap(
      files, owner, spec, budget, work, drive);
    const std::array devices{spec};
    auto config = configuration();
    {
        // Pins sized out of reach: twice the streams and the cache's load
        // slots, and eight more; the streams the readers' budget holds the
        // pins of when none are configured. A shard that would pass the most
        // a root may be given is refused before anything is opened.
        auto streams = config;
        streams.cache.load_slots = maximum_cache_load_slots;
        streams.consume_streams = 1'000;
        const auto derived = take(engine_type::reader_pins(budget, streams));
        const auto held = budget.limits();
        const auto unset = take(engine_type::reader_pins(budget, config));
        const auto budgeted = std::min<std::uint64_t>(
          held.bytes.value() / 2'048, held.tasks / 4);
        streams.consume_streams = maximum_consume_streams;
        const auto most = take(engine_type::reader_pins(budget, streams));
        streams.consume_streams = maximum_consume_streams + 1;
        const auto over = engine_type::reader_pins(budget, streams);
        const std::array devices{spec};
        auto refused = engine_type::make(
          {files, owner, devices, spec, 0, budget, budget, reserve, budget},
          streams);
        require(
          derived == 2 * (1'000 + maximum_cache_load_slots) + 8
            && unset == 2 * (budgeted + config.cache.load_slots) + 8
            && most == maximum_reader_pins && !over
            && over.error().code() == errc::invalid_argument && !refused
            && refused.error().code() == errc::invalid_argument,
          "a shard's pin bound was not derived from its streams and its "
          "cache, or one past the most was not refused");
    }
    config.table.maximum_writable = 64;
    // The handle credits left after the WAL's, every seal slot's and each
    // creation's, at an idle segment's for each.
    const auto credits
      = (budget.limits().handles - config.reserved_append_handles
         - config.table.maximum_seals * segment_seal_handles
         - config.table.maximum_creations * segment_creation_handles)
        / segment_writer_handles(config.writer);
    lifecycle::told heard;
    auto engine = take(
      engine_type::make(
        {files, owner, devices, spec, 0, budget, budget, reserve, budget},
        config));
    runtime::first_failure failed;
    try {
        const auto began = co_await drive.lifecycle(engine->start(
          timer, timer.deadlines(), {}, {heard.sink(), {}, {}}, 0));
        take(began.failure.outcome());
        require(
          began.state == engine_state::ready && began.segments != 0
            && began.segments <= credits && began.segments < 64,
          "a shard did not take the writable segments its budget holds");
        // A share is trusted for a few seconds, and a native device can
        // take longer than that for these creations when the host is busy:
        // it is handed before each, as the process's sampler keeps it fresh,
        // and before the seal whose writer's close lets the last one in.
        for (std::uint32_t generation = 1; generation <= began.segments;
             ++generation) {
            shared_out<Clock>(*engine);
            static_cast<void>(take(
              co_await drive.lifecycle(engine->table()->create(
                lifecycle::creation(spec, generation), work))));
        }
        // Work of its own, beside the seal's.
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

// A shard at its default width. It takes the 1,024 writable segments it is
// configured for, makes them and 1,024 more prepared, appends to each and
// stops cleanly, its checkpoint pinning every one. Started again on a
// catalog that lists them all, it takes each in as recovered or prepared.
// A catalog one longer than a restart reads is refused before anything is
// read.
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
  workload_budget& budget,
  workload_budget& reserve,
  Driver drive,
  Timer& timer) {
    using engine_type = local_engine<Backend, Owner, Clock>;
    constexpr std::uint32_t width = 1024;
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    co_await installation_contract::bootstrap(
      files, owner, spec, budget, work, drive);
    const std::array devices{spec};
    auto config = configuration();
    config.table.maximum_writable = width;
    config.table.maximum_prepared = width;
    config.append.maximum_segments = width;
    // Room on the device for every segment's whole bound. A share is
    // trusted for a few seconds, and making 2,048 segments takes longer:
    // it is handed before each creation, as the process's sampler keeps it
    // fresh.
    // One life of the shard: started on `catalogued`, then `body`, which
    // judges the start, then stopped.
    const auto life = [&](
                        std::span<const recovery_catalog_entry> catalogued,
                        auto body) -> seastar::future<> {
        lifecycle::told heard;
        auto engine = take(
          engine_type::make(
            {files, owner, devices, spec, 0, budget, budget, reserve, budget},
            config));
        runtime::first_failure failed;
        try {
            const auto began = co_await drive.lifecycle(engine->start(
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
                  lifecycle::creation(spec, generation), work)));
              co_await lifecycle::append_one<Clock>(
                *engine.append(),
                target,
                100,
                generation,
                budget,
                work,
                drive,
                timer);
          }
          for (std::uint32_t generation = width + 1; generation <= 2 * width;
               ++generation) {
              shared_out<Clock>(engine, byte_count{std::uint64_t{1} << 50U});
              take(
                co_await drive.lifecycle(engine.table()->prepare(
                  lifecycle::creation(spec, generation), work)));
          }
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

// One data device failing under a shard at its default width. Each of its
// 1,024 writable segments, written once, fails for its device, and its
// seal while the shard runs only decides: every decision is made, none
// refused for the log's room, though more than one 128 KiB array of them.
// Started again on a catalog that lists them all, with the device as it
// was, the shard discovers every decision, carries out and retires each,
// reports each segment found sealed, and is ready.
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
  workload_budget& budget,
  workload_budget& reserve,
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
      files, owner, spec, budget, work, drive);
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
        auto engine = take(
          engine_type::make(
            {files, owner, devices, spec, 0, budget, budget, reserve, budget},
            config));
        runtime::first_failure failed;
        try {
            const auto began = co_await drive.lifecycle(engine->start(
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
                  lifecycle::creation(spec, generation), work)));
              co_await lifecycle::append_one<Clock>(
                *engine.append(),
                target,
                100,
                generation,
                budget,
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

// At the appends budget's floor a shard keeps a quarter of the budget for
// its idle writable segments: about 257 at 128 MiB. Every one of them takes
// a request holding admission units, a group's worth at once, each
// preparing in its own segment's order; none is refused for a budget, since
// no preparation, segment group or WAL group takes a decode allowance, and
// each becomes durable. The segments' writers keep the default 8 MiB decode
// allowance, which a group's worth of preparations could not all hold.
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
  workload_budget& budget,
  workload_budget& reserve,
  Driver drive,
  Timer& timer) {
    using engine_type = local_engine<Backend, Owner, Clock>;
    constexpr std::uint32_t wave = 64;
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    co_await installation_contract::bootstrap(
      files, owner, spec, budget, work, drive);
    const std::array devices{spec};
    auto config = configuration();
    config.table.maximum_writable = 1024;
    config.append.maximum_segments = 1024;
    config.append.maximum_requests = wave;
    config.append.admission_bytes = byte_count{16_MiB};
    config.writer.admission.working_bytes = byte_count{8_MiB};
    config.append.writers = config.writer.admission;
    auto engine = take(
      engine_type::make(
        {files, owner, devices, spec, 0, budget, budget, reserve, budget},
        config));
    runtime::first_failure failed;
    try {
        lifecycle::told heard;
        const auto began = co_await drive.lifecycle(engine->start(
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
        auto& append = *engine->append();
        for (std::size_t first = 0; first < targets.size(); first += wave) {
            const auto last = std::min(targets.size(), first + wave);
            // One account per request in flight.
            std::deque<codec::cooperative_work> accounts;
            std::vector<local_append_stages> offered;
            offered.reserve(last - first);
            for (std::size_t i = first; i != last; ++i) {
                auto& account = accounts.emplace_back(
                  codec::limits::defaults(), abort);
                auto request = co_await appends::request(
                  appends::child_wire(100, i + 1), budget, account);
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
}

// The append owner's own placement, as a shard runs it. A small request's
// portion is placed in the WAL and held in its segment's run: its WAL
// barrier publishes it while the segment holds nothing of it, and a session
// is given it all the same. A clean stop syncs the run, and its checkpoint
// passes the run's PREPAREs, so the next start finds every reported block
// where its receipt said, and writes nothing, not even again.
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
  workload_budget& budget,
  workload_budget& reserve,
  Driver drive,
  Timer& timer) {
    using engine_type = local_engine<Backend, Owner, Clock>;
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    co_await installation_contract::bootstrap(
      files, owner, spec, budget, work, drive);
    const std::array devices{spec};
    const auto a = appends::context(1);
    auto config = configuration();
    const local_append_config product;
    config.append.segment_placement_bytes = product.segment_placement_bytes;
    config.append.held_run_bytes = product.held_run_bytes;
    const auto make = [&] {
        return take(
          engine_type::make(
            {files, owner, devices, spec, 0, budget, budget, reserve, budget},
            config));
    };
    std::vector<std::string> wires;
    std::vector<local_append_receipt> receipts;
    {
        lifecycle::told heard;
        auto engine = make();
        runtime::first_failure failed;
        try {
            const auto began = co_await drive.lifecycle(engine->start(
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
                    co_await appends::request(wires.back(), budget, work),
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
                a, lifecycle::sight(1U << 20U), budget, work)));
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
        const auto began = co_await drive.lifecycle(engine->start(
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

// Small requests are placed in the WAL and held in their segment's run,
// each reported durable by its WAL barrier, so each later group's PREPARE
// stamps the WAL as certified past the earlier ones. `crash` crashes the
// device and stops the shard as the crash leaves it: the WAL keeps the
// PREPAREs and the run is lost. Damage the later stamps prove certified is
// corruption: the start reads everything, changes nothing and stays
// recovering. Damage after the newest PREPARE is a tail no stamp certifies:
// the start writes every reported request into its segment from the WAL
// and flushes it before it serves, is ready and takes appends, and the
// start after that finds nothing more to write. The WAL's unit is
// `wal_alignment`, which need not be its segments'.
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
  workload_budget& budget,
  workload_budget& reserve,
  Driver drive,
  Timer& timer,
  head_damage damage,
  storage_alignment wal_alignment,
  Crash crash) {
    using engine_type = local_engine<Backend, Owner, Clock>;
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    co_await installation_contract::bootstrap(
      files, owner, spec, budget, work, drive);
    const std::array devices{spec};
    auto config = configuration();
    config.wal.alignment = wal_alignment;
    config.append.segment_placement_bytes = byte_count{
      std::numeric_limits<std::uint64_t>::max()};
    config.append.held_run_bytes = byte_count{128_KiB};
    const auto make = [&] {
        return take(
          engine_type::make(
            {files, owner, devices, spec, 0, budget, budget, reserve, budget},
            config));
    };
    std::vector<std::string> wires;
    std::vector<local_append_receipt> receipts;
    std::optional<runtime::file_path> head;
    {
        lifecycle::told heard;
        auto engine = make();
        runtime::first_failure failed;
        bool crashed = false;
        try {
            const auto began = co_await drive.lifecycle(engine->start(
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
                    co_await appends::request(wires.back(), budget, work),
                    work),
                  drive);
                receipts.push_back(appends::durable(outcome));
                require(
                  receipts.back().wal && !receipts.back().segment,
                  "a request was not reported by its WAL barrier alone");
            }
            head = take(
              take(local_paths::make(spec.root))
                .wal(0, take(engine->append()->wal_end()).incarnation()));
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
    // One life on what the last left: started with the segments listed,
    // then `body`, then stopped.
    const auto life = [&](
                        std::span<const recovery_catalog_entry> catalog,
                        auto body) -> seastar::future<> {
        lifecycle::told heard;
        auto engine = make();
        runtime::first_failure failed;
        try {
            const auto began = co_await drive.lifecycle(engine->start(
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
            *engine.append(), target, 100, 2, budget, work, drive, timer);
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

// Which block of a segment is damaged before the start after a crash.
enum class block_damage : std::uint8_t {
    // None: the start writes what only the WAL held.
    none,
    // The first block, placed in the WAL: its PREPARE writes it again.
    wal_placed,
    // The second, placed in its segment alone: nothing else holds it.
    segment_placed,
};

// One segment takes a small request, a large one and a small one, each
// reported before the next is offered: S1 is placed in the WAL and held,
// L2 in the segment alone, which writes S1's run before it and makes both
// durable there, and S3 in the WAL again, its PREPARE stamping the segment
// certified past L2. `crash` crashes the device and stops the shard as the
// crash leaves it, so S3's run is lost. Undamaged, the start writes S3 from
// its PREPARE, and S1, found intact, again from its own, with the footer
// that closes S1's run; never L2 or its footer, which only the segment
// holds. With S1 damaged, it writes S1 again from its PREPARE: a repair.
// With L2 damaged, S3's stamp proves the damage certified and no copy is
// left to write: the start reads everything, changes nothing and stays
// recovering.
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
  workload_budget& budget,
  workload_budget& reserve,
  Driver drive,
  Timer& timer,
  block_damage damage,
  Crash crash) {
    using engine_type = local_engine<Backend, Owner, Clock>;
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    co_await installation_contract::bootstrap(
      files, owner, spec, budget, work, drive);
    const std::array devices{spec};
    auto config = configuration();
    config.append.segment_placement_bytes = appends::middle_placement;
    config.append.held_run_bytes = byte_count{128_KiB};
    const auto make = [&] {
        return take(
          engine_type::make(
            {files, owner, devices, spec, 0, budget, budget, reserve, budget},
            config));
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
            const auto began = co_await drive.lifecycle(engine->start(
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
                      wire, budget, work, appends::large_width),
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
    if (damage != block_damage::none) {
        const auto& block
          = receipts[damage == block_damage::wal_placed ? 0 : 1].block;
        // A byte of the child, inside the block's checksummed body.
        const auto at = block.records.bytes().begin().value()
                        + codec::envelope_prefix_bytes
                        + segment_block_fixed_bytes.value() + 8;
        require(at < stored.size(), "the damaged block was never written");
        stored[at] = static_cast<char>(stored[at] ^ 1);
        co_await store_contract::write_bytes(files, data, stored, drive);
    }
    lifecycle::told heard;
    auto engine = make();
    runtime::first_failure failed;
    try {
        const std::array catalog{listed(1)};
        const auto began = co_await drive.lifecycle(engine->start(
          timer, timer.deadlines(), catalog, {heard.sink(), {}, {}}, 0));
        if (damage == block_damage::segment_placed) {
            require(
              began.state == engine_state::recovering
                && (co_await store_contract::read_all_bytes(files, data, drive))
                     == stored,
              "a start went past certified damage nothing could repair, or "
              "changed the segment");
            // The stop carries its segment, in its report and its row.
            require(
              began.stopped == recovery_plan_reason::corruption
                && began.stopped_segment == appends::context(1)
                && began.entries.size() == 1
                && began.entries[0].verdict == recovery_plan_action::stop
                && began.entries[0].reason == recovery_plan_reason::corruption,
              "a start stopped by corruption did not name its segment");
        } else {
            take(began.failure.outcome());
            require(
              began.state == engine_state::ready && began.recovered == 1
                && began.materialized != 0
                && began.repaired
                     == (damage == block_damage::wal_placed ? 1U : 0U)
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

// What a start's row says follows a segment's recovered boundary R. One
// segment, its file zero-written past its writes as by default, takes a
// small request and then a large one, each reported before the next is
// offered: S1 is placed in the WAL and held, L2 in the segment alone, which
// writes S1's run and a footer for it before it and makes both durable
// there. Nothing after L2 stamps it certified. The device crashes and the shard
// stops as the crash leaves it. Undamaged, the start's walk ends at the zeros
// after L2; with a byte of L2's body flipped, at L2, whose damage nothing
// proves certified, so R lies below L2, which was reported durable. The start
// is ready either way, counting one uncertified tail either way, and changes
// nothing at or after R. Only the row's stop tells the two apart: unwritten
// space after R, or a write after R that did not verify, for whoever owns the
// segment to treat R as a lower bound.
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
  workload_budget& budget,
  workload_budget& reserve,
  Driver drive,
  Timer& timer,
  bool damaged,
  Crash crash) {
    using engine_type = local_engine<Backend, Owner, Clock>;
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    co_await installation_contract::bootstrap(
      files, owner, spec, budget, work, drive);
    const std::array devices{spec};
    auto config = configuration();
    config.append.segment_placement_bytes = appends::middle_placement;
    config.append.held_run_bytes = byte_count{128_KiB};
    const auto make = [&] {
        return take(
          engine_type::make(
            {files, owner, devices, spec, 0, budget, budget, reserve, budget},
            config));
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
            const auto began = co_await drive.lifecycle(engine->start(
              timer, timer.deadlines(), {}, {heard.sink(), {}, {}}, 0));
            take(began.failure.outcome());
            shared_out<Clock>(*engine);
            // Zero-written past its header once, in a window that holds every
            // write of the case.
            auto created = lifecycle::creation(spec, 1);
            created.writer.preallocation_bytes = byte_count{256_KiB};
            created.writer.preallocation_extension_bytes = {};
            const auto target = take(
              co_await drive.lifecycle(engine->table()->create(created, work)));
            for (const auto& wire : wires) {
                const auto outcome = co_await appends::settle(
                  engine->append()->append(
                    target,
                    co_await appends::request(
                      wire, budget, work, appends::large_width),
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
        // A byte of the child, inside the block's checksummed body.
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
        const auto began = co_await drive.lifecycle(engine->start(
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

// Whether the durable checkpoint the control record names carries an entry
// for `segment`: a start resolves each of its entries against its segment.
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

// One crash history of a removal. A store takes a segment, seals it and lets
// its owner go; the segment's removal is then cut after `cut` scheduler
// events and the device crashes with the removal wherever it stood: before,
// inside or after the rename, its sync, the checkpoint that lets go of the
// segment, each unlink, the directory's removal and the last sync. step(
// pending) advances one event and says whether it did.
//
// Then the store is started twice more, a crash before each, with the
// segment in its owner's catalog as expiring. Before each start the device
// holds the segment under its own name with every file, or under its
// deleting name, or under neither, and never under both; a removal that had
// returned before the crash is under neither. Each start is ready: it goes
// on with the removal it finds, or reports the segment gone, and leaves no
// name behind; a segment reported gone has no PREPARE left that a restart
// would ask about. Returns whether the removal finished before the cut,
// which ends a sweep over cuts.
//
// What the crashed shard runs after the crash, the removal it joins and its
// stop, changes nothing on the device: changes() counts the operations the
// device has applied that may have changed it.
//
// With `named`, the requests are placed in the WAL, and a checkpoint is
// published once their segment holds them, before the seal: the durable
// table pins the segment, and its seal leaves that entry on the device
// until a later checkpoint is adopted. So the removal must keep the
// segment's directory while that checkpoint may still send a start to it,
// and lets it go first. Before each start, the device holds the segment's
// directory under one of its names, with its data as the seal left it while
// under its own, or the durable checkpoint names it no more. `named` counts
// the cuts at which the pending removal keeps the directory for a durable
// checkpoint that names the segment.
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
  workload_budget& budget,
  workload_budget& reserve,
  Driver drive,
  Timer& timer,
  std::uint32_t cut,
  Step step,
  Changes changes,
  std::uint32_t* named = nullptr) {
    using engine_type = local_engine<Backend, Owner, Clock>;
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    co_await installation_contract::bootstrap(
      files, owner, spec, budget, work, drive);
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
        return take(
          engine_type::make(
            {files, owner, devices, spec, 0, budget, budget, reserve, budget},
            named ? wal_placed() : configuration()));
    };
    const auto begin = [&](
                         engine_type& engine,
                         lifecycle::told& heard,
                         std::span<const recovery_catalog_entry> catalog) {
        return drive.lifecycle(engine.start(
          timer, timer.deadlines(), catalog, {heard.sink(), {}, {}}, 0));
    };
    const auto data = take(
      paths.segment_file(0, name, local_segment_file::data));

    std::optional<segment_immutable_expectation> extent;
    // The segment's data file as its seal left it.
    std::string sealed_bytes;
    bool finished = false, returned = false;
    // The device's count of changes when the crash returned.
    std::optional<std::uint64_t> left;
    {
        lifecycle::told heard;
        auto engine = make();
        runtime::first_failure failed;
        try {
            const auto began = co_await begin(*engine, heard, {});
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
                  budget,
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
                // Joined before anything closes. Only one that had returned
                // before the crash told anyone anything.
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
        // The first time round the device stayed down from the first crash
        // while the life before was joined and stopped, so this crash
        // changes nothing more and the start sees what the first one left.
        // The second time it crashes restart 0's life, a clean start and
        // stop on a powered device: whatever that life left unsynced is
        // lost, so what is checked below is what its removal made durable.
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
                  files, owner, spec, budget, a, drive);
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
            const auto began = co_await begin(*engine, heard, catalog);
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

// One life of the shard `make` makes: started on `catalogued`, then `body`,
// which answers whether it crashed the device; then stopped, while a crashed
// device is still down, and the device powered on for the next life. A stop
// after no crash fails nothing.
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
        const auto began = co_await drive.lifecycle(engine->start(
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

// What no later start reads is retired. A store takes two segments; each
// fails on its own and is sealed while the shard runs, and its decision is
// retired with no directory sync once its sealed publication is durable.
// The second decision's publication synced the directory after the first
// one's unlink, so a crash brings back only the second. A record naming a
// segment the catalog does not list is put beside it. The start that
// follows, once its plan lets it change the store, retires both: one names
// a segment sealed at its decided end, the other no catalog segment. Its
// unlinks have no directory sync either: a crash right after it brings both
// back, and the next start retires them again. A start after a clean stop
// retires nothing: the directory sync its discovery begins with made the
// last unlinks durable. Every start is ready, with nothing sealing.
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
  workload_budget& budget,
  workload_budget& reserve,
  Driver drive,
  Timer& timer) {
    using engine_type = local_engine<Backend, Owner, Clock>;
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    co_await installation_contract::bootstrap(
      files, owner, spec, budget, work, drive);
    const std::array devices{spec};
    const auto there = [&](const runtime::file_path& path) {
        return drive.lifecycle(files.exists(path));
    };
    const auto make = [&] {
        return take(
          engine_type::make(
            {files, owner, devices, spec, 0, budget, budget, reserve, budget},
            configuration()));
    };
    const auto paths = take(local_paths::make(spec.root));
    const auto record = [&](const recovery_decision_pin& pin) {
        return take(paths.sequence_file(
          0, local_sequence_file::decision, pin.sequence.value()));
    };
    // One life: started on `catalogued`, then `body`, which judges the
    // start, then stopped; after a crash, a stop that fails is no failure,
    // and the device is powered on for the next life once the shard has
    // stopped.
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
                budget,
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

// A decision a start could not unlink stays held. As above, two segments
// fail on their own and are sealed while the shard runs, and a crash brings
// back the second one's decision, of a segment now sealed. The start after
// it finds the decision retired, and its unlink fails (`found` says whether
// the run sets it to fail; the run that finds the file sets nothing). The
// file stays, and the next start's discovery counts it against the bound on
// decisions as it counts every record of a catalog segment: so the log this
// start makes holds it again, among those the start kept. A start after it
// retires the file.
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
  workload_budget& budget,
  workload_budget& reserve,
  Driver drive,
  Timer& timer,
  Found found) {
    using engine_type = local_engine<Backend, Owner, Clock>;
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    co_await installation_contract::bootstrap(
      files, owner, spec, budget, work, drive);
    const std::array devices{spec};
    const auto there = [&](const runtime::file_path& path) {
        return drive.lifecycle(files.exists(path));
    };
    const auto make = [&] {
        return take(
          engine_type::make(
            {files, owner, devices, spec, 0, budget, budget, reserve, budget},
            configuration()));
    };
    const auto paths = take(local_paths::make(spec.root));
    // One life: started on `catalogued`, then `body`, which judges the
    // start, then stopped; after a crash, a stop that fails is no failure,
    // and the device is powered on for the next life once the shard has
    // stopped.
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
                budget,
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
// A restart that must make one spare to hold the WAL's files meets the
// failure `how` names in making it. `found` is asked once the start has
// returned, with the spare it made, if any, and says whether the run set it
// to fail: the run that finds the spare sets nothing.
// - A failure of the device fails the start with that failure, as a failed
//   sync of the spares' directory does, and no part of the spare is left;
//   the start after it, with nothing failing, holds every file. A refusal
//   for want of permission is one. So does any failure that is no
//   shortfall of space, quota or admission: descriptors exhausted fail it
//   with that failure, never counted as space.
// - Space that ran out leaves the start ready, the spare counted unmade;
//   one whose unlink failed as well is counted left in the spares'
//   directory, and the next start takes it in.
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
  workload_budget& budget,
  workload_budget& reserve,
  Driver drive,
  Timer& timer,
  spare_failure how,
  Found found) {
    using engine_type = local_engine<Backend, Owner, Clock>;
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    co_await installation_contract::bootstrap(
      files, owner, spec, budget, work, drive);
    const std::array devices{spec};
    const auto paths = take(local_paths::make(spec.root));
    auto config = configuration();
    config.wal = wal_writer_contract::with_defaults();
    config.wal.capacity_bytes = byte_count{64_KiB};
    config.wal.prepare_ahead = false;
    config.wal.retained_files = 4;
    // A start's outcome; its stop's only when `checked`, as a start that
    // failed may leave its failure to the stop as well.
    const auto life = [&](bool checked) -> seastar::future<engine_start> {
        lifecycle::told heard;
        auto engine = take(
          engine_type::make(
            {files, owner, devices, spec, 0, budget, budget, reserve, budget},
            config));
        runtime::first_failure failed;
        engine_start began;
        try {
            began = co_await drive.lifecycle(engine->start(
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
    // A spare lost, its loss durable, so that the next start makes one.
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

// The next file's body, made ahead of the rotation that takes it, is a fresh
// file, since the WAL holds no spare, and the flush of its zeros fails for
// its device. `found` is asked with the body's file, as a run with nothing
// failing made it, and says whether the run set it to fail. The WAL fails
// with that failure, as it does when a fresh successor fails, and the shard
// makes no new segment: the creation is refused as closed, or with that
// failure where a control record update it needs meets it first.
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
  workload_budget& budget,
  workload_budget& reserve,
  Driver drive,
  Timer& timer,
  Found found) {
    using engine_type = local_engine<Backend, Owner, Clock>;
    using access = local_engine_test_access;
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    co_await installation_contract::bootstrap(
      files, owner, spec, budget, work, drive);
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
    auto engine = take(
      engine_type::make(
        {files, owner, devices, spec, 0, budget, budget, reserve, budget},
        config));
    runtime::first_failure failed;
    bool armed = false;
    try {
        const auto began = co_await drive.lifecycle(engine->start(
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
            // Nothing new is made durable on the shard.
            shared_out<Clock>(*engine);
            const auto made = co_await drive.lifecycle(
              engine->table()->create(lifecycle::creation(spec, 1), work));
            // Refused by whichever step meets the failure first: the append
            // owner's attach, closed, or before it the control record's
            // update for the segment's ids, with the device's failure kept
            // in its latch (local_control_owner::share_device_latch()).
            require(
              !made
                && (made.error().code() == errc::closed || fails_device(made.error())),
              "a shard whose WAL failed made a new segment");
        }
    } catch (...) {
        failed.observe(std::current_exception());
    }
    // In the run with nothing set to fail, the stop fails nothing.
    auto stopped = co_await drive.lifecycle(engine->stop());
    if (!armed) failed.observe(std::move(stopped));
    take(failed.outcome());
}

// A segment a crash left unsealed is sealed while the shard runs, at the
// boundary R its restart published. The start's row for it carries R, as
// the table answers it, with the times R's footer carries, and the start
// reports the cut floor it was given and its WAL head start. The seal's
// decision names the empty plan, so nothing is read from the WAL and no
// cutoff is held: a checkpoint asked while it seals moves the cutoff past
// the restart's head. Its outcome carries a restart mark, its publication
// names the index its one walk built, and its decision is retired. Every
// batch the first life reported reads back after it, through its
// expectation encoded and decoded again, each with the append time it was
// read with in the first life, and that cold open walks nothing.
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
  workload_budget& budget,
  workload_budget& reserve,
  Driver drive,
  Timer& timer) {
    using engine_type = local_engine<Backend, Owner, Clock>;
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    co_await installation_contract::bootstrap(
      files, owner, spec, budget, work, drive);
    const std::array devices{spec};
    const auto make = [&] {
        return take(
          engine_type::make(
            {files, owner, devices, spec, 0, budget, budget, reserve, budget},
            wal_placed()));
    };
    const auto a = appends::context(1);
    constexpr std::uint64_t floor = 40;
    // The broker time each request is stamped with: its own for each.
    const auto stamp = [](std::uint64_t logical) {
        return runtime::wall_time{
          static_cast<runtime::wall_time::rep>(1'000 + 10 * logical)};
    };
    // Each batch's append time as a session read it in the first life.
    std::vector<runtime::wall_time> first_read;
    {
        lifecycle::told heard;
        auto engine = make();
        runtime::first_failure failed;
        try {
            const auto began = co_await drive.lifecycle(engine->start(
              timer, timer.deadlines(), {}, {heard.sink(), {}, {}}, 0));
            take(began.failure.outcome());
            shared_out<Clock>(*engine);
            // Fed from its first group: the first life reads what its
            // writer fed, and only reads after the seal read the device.
            auto fed = lifecycle::creation(spec, 1);
            fed.readers = 1;
            const auto target = take(
              co_await drive.lifecycle(engine->table()->create(fed, work)));
            for (std::uint64_t logical = 100; logical != 103; ++logical) {
                auto request = co_await appends::request(
                  appends::child_wire(logical, 1), budget, work);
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
                a, lifecycle::sight(200), budget, work)));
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
        const auto began = co_await drive.lifecycle(engine->start(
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
        // What its recovered seal will walk counts among the shard's
        // unsealed bytes from its adoption, as told: it takes no appends.
        const auto recovered_bytes = segment_table_test_access::unsealed_total(
          table);
        require(
          recovered_bytes != 0 && recovered_bytes <= boundary->file_end.value()
            && segment_table_test_access::unsealed_untold(table) == 0,
          "a recovered segment's bytes were not counted at its adoption, or "
          "were counted as untold");
        // A group of another segment above the restart's head.
        shared_out<Clock>(*engine);
        const auto next = take(
          co_await drive.lifecycle(
            table.create(lifecycle::creation(spec, 2), work)));
        co_await lifecycle::append_one<Clock>(
          *engine->append(), next, 100, 2, budget, work, drive, timer);
        require(
          segment_table_test_access::unsealed_total(table)
            == recovered_bytes
                 + segment_table_test_access::unsealed_untold(table),
          "a segment that takes appends counted a recovered segment's bytes "
          "as its own");
        const auto walks = segment_table_test_access::extent_walks(table);
        auto sealing = table.seal_recovered(a, boundary->file_end, 7);
        // The seal runs its ready work first, as far as its first wait on
        // the device, where a seal that held the cutoff would hold it
        // already; every hold it takes on the way is seen. Only then is the
        // checkpoint asked for, so its cut races nothing of the seal's.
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
                a, lifecycle::sight(200), budget, work, &decoded)));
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

// A recovered segment's seal while the shard runs meets the sync of the
// decisions' directory failing for its device, after its decision was
// renamed into place: the decision may exist, so the log is fenced, and a
// fenced log is told once, as a failure of the control record's device,
// which the engine keeps. A later seal is refused, and nothing more is
// told. `found` is asked with the decisions' directory before the seal and
// says whether the run sets that sync to fail: the run that finds it sets
// nothing.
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
  workload_budget& budget,
  workload_budget& reserve,
  Driver drive,
  Timer& timer,
  Found found) {
    using engine_type = local_engine<Backend, Owner, Clock>;
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    co_await installation_contract::bootstrap(
      files, owner, spec, budget, work, drive);
    const std::array devices{spec};
    const auto make = [&] {
        return take(
          engine_type::make(
            {files, owner, devices, spec, 0, budget, budget, reserve, budget},
            wal_placed()));
    };
    const auto a = appends::context(1);
    {
        lifecycle::told heard;
        auto engine = make();
        runtime::first_failure failed;
        try {
            const auto began = co_await drive.lifecycle(engine->start(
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
                  budget,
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
        const auto began = co_await drive.lifecycle(engine->start(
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
    // In the run with nothing set to fail, the stop fails nothing.
    auto stopped = co_await drive.lifecycle(engine->stop());
    if (!armed) failed.observe(std::move(stopped));
    take(failed.outcome());
}

// One device holds the WAL, the control record and the data. A segment's
// barrier flush there fails for the device, with `detail`: the device the
// shard makes everything durable on failed, so the engine keeps that
// failure, as for the WAL's, beside the segment's own failure, which is
// told with the device. `found` is asked with the segment's data file
// before the request whose barrier fails, and says whether the run sets
// that flush to fail.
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
  workload_budget& budget,
  workload_budget& reserve,
  Driver drive,
  Timer& timer,
  Found found,
  runtime::file_failure_detail detail) {
    using engine_type = local_engine<Backend, Owner, Clock>;
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    co_await installation_contract::bootstrap(
      files, owner, spec, budget, work, drive);
    const std::array devices{spec};
    lifecycle::told heard;
    failures_heard failures;
    auto engine = take(
      engine_type::make(
        {files, owner, devices, spec, 0, budget, budget, reserve, budget},
        configuration()));
    runtime::first_failure failed;
    bool armed = false;
    try {
        const auto began = co_await drive.lifecycle(engine->start(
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
          *engine->append(), target, 100, 1, budget, work, drive, timer);
        armed = found(appends::segment_path(spec, 1));
        if (armed) {
            auto stages = engine->append()->append(
              target,
              co_await appends::request(
                appends::child_wire(101, 1), budget, work),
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

// One device holds the WAL, the control record and the data, and a flush
// that fails there loses every write the device had not made durable
// (forgotten, as the caller's environment models it). A request placed in
// the WAL is written to its segment at once, as held runs are off, and the
// WAL's barrier flush fails for the device. A later barrier of the segment
// on the same device proves nothing of what the failed flush lost, so it
// must not stand in for the WAL's: once the device crashes and the shard
// starts again, every batch that was acknowledged reads back. `found` is asked
// with the WAL's head before that request, and says whether the run sets its
// flush to fail; `crash` crashes the device and stops the shard as the crash
// leaves it.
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
  workload_budget& budget,
  workload_budget& reserve,
  Driver drive,
  Timer& timer,
  Found found,
  Crash crash) {
    using engine_type = local_engine<Backend, Owner, Clock>;
    using access = local_engine_test_access;
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    co_await installation_contract::bootstrap(
      files, owner, spec, budget, work, drive);
    const std::array devices{spec};
    auto config = wal_placed();
    config.append.held_run_bytes = byte_count{};
    const auto make = [&] {
        return take(
          engine_type::make(
            {files, owner, devices, spec, 0, budget, budget, reserve, budget},
            config));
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
            const auto began = co_await drive.lifecycle(engine->start(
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
              *engine->append(), target, 100, 1, budget, work, drive, timer);
            acknowledged = 101;
            const auto head = access::wal(*engine)->prepared_head();
            require(head.has_value(), "the WAL has no head");
            finding = !found(appends::wal_path(spec, head->incarnation));
            if (!finding) {
                auto stages = engine->append()->append(
                  target,
                  co_await appends::request(
                    appends::child_wire(101, 1), budget, work),
                  work);
                static_cast<void>(
                  co_await drive.lifecycle(std::move(stages.accepted)));
                const auto outcome = co_await drive.lifecycle(
                  std::move(stages.result));
                co_await appends::covered<Clock>(
                  *engine->append(), drive, timer);
                if (outcome.status == local_append_status::durable)
                    acknowledged = 102;
                require(
                  failures.count(local_storage_path::wal) == 1,
                  "the WAL's failure was not told once");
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
        const auto began = co_await drive.lifecycle(engine->start(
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

// One device holds the WAL, the control record and the data. A segment's
// creation meets the flush of its data file's zero-written window failing
// for the device: the creation fails, and the writer the table made for it,
// never attached, kept that failure in its device's latch, which the append
// owner shares with the WAL there, so that no receipt follows it there.
// `found` is asked with the segment's data file after its creation, and
// says whether the run set that flush, the file's latest, to fail.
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
  workload_budget& budget,
  workload_budget& reserve,
  Driver drive,
  Timer& timer,
  Found found) {
    using engine_type = local_engine<Backend, Owner, Clock>;
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    co_await installation_contract::bootstrap(
      files, owner, spec, budget, work, drive);
    const std::array devices{spec};
    lifecycle::told heard;
    auto engine = take(
      engine_type::make(
        {files, owner, devices, spec, 0, budget, budget, reserve, budget},
        configuration()));
    runtime::first_failure failed;
    bool armed = false;
    try {
        const auto began = co_await drive.lifecycle(engine->start(
          timer, timer.deadlines(), {}, {heard.sink(), {}, {}}, 0));
        take(began.failure.outcome());
        shared_out<Clock>(*engine);
        // Its data file is zero-written ahead and flushed once when made.
        auto request = lifecycle::creation(spec, 1);
        request.writer.preallocation_bytes = byte_count{64_KiB};
        const auto created = co_await drive.lifecycle(
          engine->table()->create(std::move(request), work));
        armed = found(appends::segment_path(spec, 1));
        if (armed) {
            require(
              !created
                && runtime::file_detail(created.error())
                     == runtime::file_failure_detail::device_io,
              "a creation whose window flush failed for its device "
              "succeeded");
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

// What a start that follows a withheld failure seal finds: the seal its
// durable decision asked for is carried out there, from the file and the
// WAL, and the segment is sealed, its batches read back.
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
        const auto began = co_await drive.lifecycle(engine->start(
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

// What a start that follows a withheld live seal finds: the segment
// unsealed, as published before the seal, and taken in at the boundary R
// its restart publishes; its recovered seal while the shard runs derives it
// from the file, and its batches read back.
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
        const auto began = co_await drive.lifecycle(engine->start(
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
        const std::array pools{
          device_pool_share{true, false, byte_count{1_GiB}}};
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

// One device holds the WAL, the control record and the data, and its latch
// holds a failure, kept there as another owner's device failure keeps it,
// when the table seals a segment that took two requests placed in the WAL.
// The seal gives no sealed outcome and no publication: it fails with the
// device's cause, as the segment's own, and is told so; on the device that
// holds the control record that fails the engine (one failure domain). A
// failure seal asked for it then is refused at once and decides nothing: a
// segment failed by its own seal is the next start's, as after any live
// seal that failed (segment_table::maybe_sealed()). No checkpoint has run
// since the start, so its PREPAREs stay claims the WAL holds from the
// start's cutoff: after a crash the next start reads them, takes the segment
// in unsealed, and its recovered seal derives it.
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
  workload_budget& budget,
  workload_budget& reserve,
  Driver drive,
  Timer& timer) {
    using engine_type = local_engine<Backend, Owner, Clock>;
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    co_await installation_contract::bootstrap(
      files, owner, spec, budget, work, drive);
    const std::array devices{spec};
    const auto make = [&] {
        return take(
          engine_type::make(
            {files, owner, devices, spec, 0, budget, budget, reserve, budget},
            wal_placed()));
    };
    const auto a = appends::context(1);
    {
        lifecycle::told heard;
        failures_heard failures;
        auto engine = make();
        runtime::first_failure failed;
        try {
            const auto began = co_await drive.lifecycle(engine->start(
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
                  budget,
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
    co_await withheld_live_seal_derived<Clock>(budget, drive, timer, 1, make);
}

// The directory of a store's checkpoint bundles.
inline runtime::file_path checkpoint_bundles(const local_device_spec& spec) {
    const auto first = take(
      take(local_paths::make(spec.root))
        .sequence_file(0, local_sequence_file::checkpoint, 1));
    return recovery_contract::parent_of(first);
}

// A segment failed for want of space, on the device that holds the WAL, the
// control record and the data or, with `data`, on that data device beside
// it, whose latch then holds a failure kept there as another owner's device
// failure keeps it; its failure seal, carried out at once for that cause,
// runs after it. It gives no proof from the device: no retry bundle and no
// sealed publication, and it ends as a failure with the device's cause. On
// the device that holds the control record its decision is refused as well
// (recovery_decision_log::share_device_latch()); on a data device it is made
// durable on the control record's. Either way the cutoff its plan was
// classified from stays held, so the requests' PREPAREs stay claims that
// hold the WAL. After a crash the next start derives the segment from the
// file and the WAL: it carries the durable decision out, or, with none,
// takes the segment in unsealed for its recovered seal, which seals it.
// Its batches read back.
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
  workload_budget& budget,
  workload_budget& reserve,
  Driver drive,
  Timer& timer,
  const local_device_spec* data = nullptr) {
    using engine_type = local_engine<Backend, Owner, Clock>;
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
          {local_store_intent::create_or_resume, false},
          budget,
          store_contract::limits(),
          work));
        take(initialized.failure.outcome());
    } else {
        co_await installation_contract::bootstrap(
          files, owner, spec, budget, work, drive);
    }
    const auto make = [&] {
        return take(
          engine_type::make(
            {files,
             owner,
             std::span<const local_device_spec>{devices},
             spec,
             0,
             budget,
             budget,
             reserve,
             budget},
            wal_placed()));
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
            const auto began = co_await drive.lifecycle(engine->start(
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
                  budget,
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
            // The cutoff its decision was classified from stays held by its
            // owner, as a failure seal's that may be carried out again: no
            // checkpoint passes its PREPAREs.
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
          budget, drive, timer, 1, make);
    else
        co_await withheld_live_seal_derived<Clock>(
          budget, drive, timer, 1, make);
}

// One device holds the WAL, the control record and the data, and its latch
// holds a failure, kept there as another owner's device failure keeps it,
// when a checkpoint is asked for after two requests placed in the WAL: the
// run publishes no bundle and fails with the device's cause, and the head
// stays where it was, so nothing below it in the WAL is let go. A device
// that failed an I/O is trusted for no later proof, the control record's
// among them (local_control_owner::share_device_latch()).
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
  workload_budget& budget,
  workload_budget& reserve,
  Driver drive,
  Timer& timer) {
    using engine_type = local_engine<Backend, Owner, Clock>;
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    co_await installation_contract::bootstrap(
      files, owner, spec, budget, work, drive);
    const std::array devices{spec};
    auto engine = take(
      engine_type::make(
        {files, owner, devices, spec, 0, budget, budget, reserve, budget},
        wal_placed()));
    const auto bundles = checkpoint_bundles(spec);
    lifecycle::told heard;
    runtime::first_failure failed;
    try {
        const auto began = co_await drive.lifecycle(engine->start(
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
              budget,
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

// One device holds the WAL, the control record and the data. A checkpoint
// run that releases marks meets, with its bundle, a sync of the directory of
// checkpoint bundles that fails for the device (the caller's environment
// fails it), and the device's latch keeps that failure: the run asked for
// after it publishes nothing and fails with it, the head where it was, and
// a request placed in the WAL after them gets no receipt there and fails
// with the device's cause. `found` is asked with that directory before the
// runs and says whether the run sets its next sync to fail.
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
  workload_budget& budget,
  workload_budget& reserve,
  Driver drive,
  Timer& timer,
  Found found) {
    using engine_type = local_engine<Backend, Owner, Clock>;
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    co_await installation_contract::bootstrap(
      files, owner, spec, budget, work, drive);
    const std::array devices{spec};
    auto engine = take(
      engine_type::make(
        {files, owner, devices, spec, 0, budget, budget, reserve, budget},
        wal_placed()));
    lifecycle::told heard;
    runtime::first_failure failed;
    bool failing = false;
    try {
        const auto began = co_await drive.lifecycle(engine->start(
          timer, timer.deadlines(), {}, {heard.sink(), {}, {}}, 0));
        take(began.failure.outcome());
        shared_out<Clock>(*engine);
        auto& checkpoint = *engine->checkpoint();
        const auto target = take(
          co_await drive.lifecycle(
            engine->table()->create(lifecycle::creation(spec, 1), work)));
        co_await lifecycle::append_one<Clock>(
          *engine->append(), target, 100, 1, budget, work, drive, timer);
        failing = found(checkpoint_bundles(spec));
        const auto before = checkpoint.end();
        // The run it starts meets the sync; the one asked for follows it.
        checkpoint.release_marks();
        const auto run = co_await drive.lifecycle(checkpoint.request());
        if (!failing) {
            take(run);
            co_await lifecycle::append_one<Clock>(
              *engine->append(), target, 101, 1, budget, work, drive, timer);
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
                  appends::child_wire(101, 1), budget, work),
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
    // After a failure the WAL's close on the device reports it.
    const auto stopped = co_await drive.lifecycle(engine->stop());
    if (!failing) failed.observe(stopped);
    take(failed.outcome());
}

// What fails a sealed segment's removal in live_seal_withheld_on_data_device:
// the rename of its directory, or the sync of the shard's directory as the
// spare directory its data file is kept in is made there.
enum class removal_failure : std::uint8_t { rename, spare_directory };

// The store's device holds the control record and the WAL; the segments are
// placed on a data device beside it. A sealed segment there is removed, and
// a step of its removal fails for that device (`which`; the caller's
// environment fails it): the removal is not gone (a failed rename leaves it
// owed), and its failure, a removal's, is told to no one, so the segment
// beside it stays writable; the device's latch keeps the failure, whichever
// step met it. That segment's seal then gives no sealed outcome
// and no publication: it fails with the device's cause, as its own, and is
// told so with its device, which the device table sets aside; the engine
// goes on, since the device holds no control record. A failure seal asked
// for it then is refused at once and decides nothing, and a checkpoint
// after it goes on naming it, so its PREPAREs stay claims that hold the
// WAL. `found` is asked with the removed segment's directory
// before its removal, and says whether the run fails its next rename.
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
  workload_budget& budget,
  workload_budget& reserve,
  Driver drive,
  Timer& timer,
  Found found,
  removal_failure which) {
    using engine_type = local_engine<Backend, Owner, Clock>;
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    const std::array devices{spec, data};
    {
        auto initialized = co_await drive.lifecycle(initialize_local_stores(
          files,
          owner,
          devices,
          {local_store_intent::create_or_resume, false},
          budget,
          store_contract::limits(),
          work));
        take(initialized.failure.outcome());
    }
    lifecycle::told heard;
    failures_heard failures;
    auto engine = take(
      engine_type::make(
        {files, owner, devices, spec, 0, budget, budget, reserve, budget},
        wal_placed()));
    const auto c = appends::context(1);
    const auto a = appends::context(2);
    runtime::first_failure failed;
    bool failing = false;
    try {
        const auto began = co_await drive.lifecycle(engine->start(
          timer,
          timer.deadlines(),
          {},
          {heard.sink(), failures.sink(), {}},
          0));
        take(began.failure.outcome());
        const std::array pools{
          device_pool_share{true, false, byte_count{1_GiB}}};
        engine->placement()->sampled(pools, Clock::now());
        auto& table = *engine->table();
        const auto removed = take(
          co_await drive.lifecycle(
            table.create(lifecycle::creation(data, 1), work)));
        co_await lifecycle::append_one<Clock>(
          *engine->append(), removed, 100, 1, budget, work, drive, timer);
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
          *engine->append(), target, 100, 2, budget, work, drive, timer);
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
            // Failed by its own seal, not by fail(): it has no failure seal
            // while the shard runs.
            const auto decided = co_await drive.lifecycle(
              table.seal_failed(a, runtime::file_position{}, 1));
            require(
              !table.failed_boundary(a) && !decided.decided && !decided.sealed
                && decided.failure.failed(),
              "a withheld seal's segment on a data device was decided while "
              "the shard ran");
            // A checkpoint taken after it goes on naming it: nothing covered
            // it, so its PREPAREs stay claims that hold the WAL.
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

// The store's device holds the control record and the WAL; two segments
// are written on a data device beside it. The next write of the first one's
// data file is refused with `detail`, a failure of the device (the caller's
// environment refuses it). The request is not acknowledged; the failure is
// told once, as the segment's on that device; the device table holds the
// device failed, so that no new segment is placed there; and the segment
// beside it there is failed with it, so that no later barrier of it is
// trusted: its next request is not acknowledged either. The engine goes on,
// since the device holds no control record. `found` is asked with the first
// segment's data file before its next request, and says whether the run
// sets that write to fail.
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
  workload_budget& budget,
  workload_budget& reserve,
  Driver drive,
  Timer& timer,
  Found found,
  runtime::file_failure_detail detail) {
    using engine_type = local_engine<Backend, Owner, Clock>;
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    const std::array devices{spec, data};
    {
        auto initialized = co_await drive.lifecycle(initialize_local_stores(
          files,
          owner,
          devices,
          {local_store_intent::create_or_resume, false},
          budget,
          store_contract::limits(),
          work));
        take(initialized.failure.outcome());
    }
    lifecycle::told heard;
    failures_heard failures;
    auto engine = take(
      engine_type::make(
        {files, owner, devices, spec, 0, budget, budget, reserve, budget},
        configuration()));
    const auto a = appends::context(1);
    const auto b = appends::context(2);
    runtime::first_failure failed;
    bool armed = false;
    try {
        const auto began = co_await drive.lifecycle(engine->start(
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
          *engine->append(), on_a, 100, 1, budget, work, drive, timer);
        co_await lifecycle::append_one<Clock>(
          *engine->append(), on_b, 100, 2, budget, work, drive, timer);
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
                appends::child_wire(101, generation), budget, work),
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

// One device holds the WAL, the control record and the data. A sealed
// segment there is closed, and another owner on the device then keeps a
// failure of the device in its latch, as the WAL's flush that failed there
// keeps one. The removal of the sealed segment gives no proof from the
// device: it is refused with the latched failure, its directory left under
// its own name for the next start, and asked again it is refused the same
// way.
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
  workload_budget& budget,
  workload_budget& reserve,
  Driver drive,
  Timer& timer) {
    using engine_type = local_engine<Backend, Owner, Clock>;
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    co_await installation_contract::bootstrap(
      files, owner, spec, budget, work, drive);
    const std::array devices{spec};
    lifecycle::told heard;
    auto engine = take(
      engine_type::make(
        {files, owner, devices, spec, 0, budget, budget, reserve, budget},
        configuration()));
    const auto c = appends::context(1);
    runtime::first_failure failed;
    try {
        const auto began = co_await drive.lifecycle(engine->start(
          timer, timer.deadlines(), {}, {heard.sink(), {}, {}}, 0));
        take(began.failure.outcome());
        shared_out<Clock>(*engine);
        auto& table = *engine->table();
        const auto target = take(
          co_await drive.lifecycle(
            table.create(lifecycle::creation(spec, 1), work)));
        co_await lifecycle::append_one<Clock>(
          *engine->append(), target, 100, 1, budget, work, drive, timer);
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
    // The stop meets the latched failure too.
    static_cast<void>(co_await drive.lifecycle(engine->stop()));
    take(failed.outcome());
}

// A retirement whose unlink throws an exception of no family an operation
// expects: the decision log answers false, as for any unlink that failed,
// and keeps the exception. It tells it once, as itself, takes no decision
// from then on, and answers it at its close as an internal failure.
// Retirements go on: one that throws again tells nothing more, and one that
// does not unlinks the file. `files` is a backend whose removals throw what
// `throwing` was last given, if anything.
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
              // Reserved, so that nothing here throws.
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
// before its proving pass until its publication: a checkpoint asked while
// it runs publishes, but leaves the cutoff where it was, and the seal
// completes. Without the hold that checkpoint would pass the segment's
// PREPAREs, which its plan was classified over. Every checkpoint told
// between the seal's start, with no run in flight, and its publication is
// checked: one asked while the seal runs may be cut after the seal is
// published, when the cutoff may move.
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
  workload_budget& budget,
  workload_budget& reserve,
  Driver drive,
  Timer& timer) {
    using engine_type = local_engine<Backend, Owner, Clock>;
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    co_await installation_contract::bootstrap(
      files, owner, spec, budget, work, drive);
    const std::array devices{spec};
    lifecycle::told heard;
    auto engine = take(
      engine_type::make(
        {files, owner, devices, spec, 0, budget, budget, reserve, budget},
        wal_placed()));
    const auto a = appends::context(1);
    // Where the cutoff stood when the seal began; and whether a checkpoint
    // told before the seal's publication moved it.
    std::optional<local_wal_cursor> before;
    bool moved = false;
    runtime::first_failure failed;
    try {
        const auto began = co_await drive.lifecycle(engine->start(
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
              budget,
              work,
              drive,
              timer);
        require(
          table.fail(a, lifecycle::failure_of(errc::resource_exhausted))
            .has_value(),
          "a segment did not fail");
        co_await lifecycle::left_append_owner<Clock>(table, a, drive, timer);
        // Where the footer closing what it held ends: past bytes only the
        // WAL holds.
        const auto end = *table.failed_boundary(a)->sealable;
        require(
          co_await lifecycle::eventually<Clock>(
            drive, timer, [&] { return !checkpoint.running(); }),
          "a checkpoint run did not end");
        // With no run in flight nothing moves the cutoff before the seal
        // holds it. What the seal does before its hold is ready work (its
        // place, slot and turn are free), so it holds before any of its
        // reads completes, and keeps the hold through them; the checkpoint
        // is asked for only once the hold is seen, so its cut is taken
        // under it whatever order the tasks run in.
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

// A device-failure seal decision that reads the WAL keeps the cutoff where
// its plan was classified for the rest of its process: ten checkpoints
// after it leave the cutoff there. After a crash, the next start, with the
// device healthy, carries the decision out before its merge, at the decided
// end, reports the segment sealed and covered and, since its owner holds it
// unsealed, found sealed with what its device holds, and retires the
// decision; the shard is ready. Without the kept cutoff the checkpoints
// pass the segment's PREPAREs and the start's execution refuses the
// decision as another plan.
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
  workload_budget& budget,
  workload_budget& reserve,
  Driver drive,
  Timer& timer) {
    using engine_type = local_engine<Backend, Owner, Clock>;
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    co_await installation_contract::bootstrap(
      files, owner, spec, budget, work, drive);
    const std::array devices{spec};
    const auto make = [&] {
        return take(
          engine_type::make(
            {files, owner, devices, spec, 0, budget, budget, reserve, budget},
            wal_placed()));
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
            const auto began = co_await drive.lifecycle(engine->start(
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
            // A first checkpoint, below every PREPARE the segment will have.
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
                  budget,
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
            // Where the kept cutoff stays.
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
            // Each run that moved nothing was published and told all the
            // same, so restart marks are still passed.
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
        const auto began = co_await drive.lifecycle(engine->start(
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
            a, lifecycle::sight(200), budget, work, &*found)));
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

// A device that holds the control record is never set aside: what fails
// there fails the start. A store on one device, which holds the WAL, the
// control record and the data, takes a segment, written in the WAL, and the
// device crashes; with `deciding`, the segment fails for its device first
// and its seal decision is made. The start after it meets a flush of the
// segment's data file failing for its device (`found` says whether the run
// sets it to fail; the run that finds the file sets nothing): the flush of
// the seal it carries out, or the fresh flush before the segment's
// recovering publication. The start fails with that flush's failure, its
// detail kept, and a decision it could not carry out stays. What the first
// life ran after its crash changed nothing: the start finds the durable
// cutoff where the checkpoint asked for before the segment left it, and
// reads the segment's PREPAREs from the WAL. The next start, with nothing
// failing, carries the decision out or takes the segment in. Given `crash`, it
// crashes the device after the first life; and once the start with nothing
// failing has returned, the device crashes again, and both batches read
// back after the start that follows: what the failed flush covered, which
// it may have left readable but never durable, is no part of what the
// later start made durable unless it wrote it again. `crash` stops the
// shard as the crash leaves it.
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
  workload_budget& budget,
  workload_budget& reserve,
  Driver drive,
  Timer& timer,
  bool deciding,
  Found found,
  Crash crash = nullptr) {
    using engine_type = local_engine<Backend, Owner, Clock>;
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    co_await installation_contract::bootstrap(
      files, owner, spec, budget, work, drive);
    const std::array devices{spec};
    const auto make = [&] {
        return take(
          engine_type::make(
            {files, owner, devices, spec, 0, budget, budget, reserve, budget},
            wal_placed()));
    };
    const auto a = appends::context(1);
    const std::array catalog{listed(1)};
    std::optional<recovery_decision_record> decision;
    // Where the checkpoint asked for before the segment's PREPAREs ends.
    std::optional<local_wal_cursor> requested;
    {
        lifecycle::told heard;
        auto engine = make();
        runtime::first_failure failed;
        bool crashed = false;
        try {
            const auto began = co_await drive.lifecycle(engine->start(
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
                  budget,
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
        // What the crashed shard ran after the crash, its stop among it,
        // moved no cutoff: the start reads the segment's PREPAREs from the
        // WAL, above the cutoff the request left.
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
            const auto began = co_await drive.lifecycle(engine->start(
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
        // What a stop answers after a start that failed is not the
        // start's.
        static_cast<void>(co_await drive.lifecycle(engine->stop()));
        take(failed.outcome());
    }
    {
        lifecycle::told heard;
        auto engine = make();
        runtime::first_failure failed;
        bool crashed = false;
        try {
            const auto began = co_await drive.lifecycle(engine->start(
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
            const auto began = co_await drive.lifecycle(engine->start(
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
                    a, lifecycle::sight(200), budget, work, &*found_sealed)));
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

// A recovered segment whose last batch only the WAL holds: a store on one
// device takes three batches, the third reported by its WAL barrier alone,
// and the device crashes. The start after it writes that batch into the
// segment from the WAL and meets the fresh flush that would make it
// durable failing for the device (`found` is asked with the segment's data
// file first and says whether the run sets it to fail), which forgets what
// it covered, or reverts it, when the caller's environment says so: the
// start fails. The start after it, with nothing failing and no crash
// between, writes every batch from the WAL again, the third whether it
// finds it intact, where the failed flush left it readable, or not, takes
// the segment in at R, and passes the batch's PREPARE with its first
// checkpoint: the segment's copy is the only one left. The device crashes
// again, and the start after that still recovers all three batches: what the
// failed flush covered, though readable when the second start read the segment,
// was durable only because it was written again. `crash` stops the shard as the
// crash leaves it.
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
  workload_budget& budget,
  workload_budget& reserve,
  Driver drive,
  Timer& timer,
  Found found,
  Crash crash) {
    using engine_type = local_engine<Backend, Owner, Clock>;
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    co_await installation_contract::bootstrap(
      files, owner, spec, budget, work, drive);
    const std::array devices{spec};
    const auto make = [&] {
        return take(
          engine_type::make(
            {files, owner, devices, spec, 0, budget, budget, reserve, budget},
            wal_placed()));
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
            const auto began = co_await drive.lifecycle(engine->start(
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
                  budget,
                  work,
                  drive,
                  timer);
            // Reported by its WAL barrier, and held unwritten in its run.
            const auto last = co_await appends::settle(
              engine->append()->append(
                target,
                co_await appends::request(
                  appends::child_wire(102, 1), budget, work),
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
            const auto began = co_await drive.lifecycle(engine->start(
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
        // What a stop answers after a start that failed is not the
        // start's.
        static_cast<void>(co_await drive.lifecycle(engine->stop()));
        take(failed.outcome());
    }
    {
        lifecycle::told heard;
        auto engine = make();
        runtime::first_failure failed;
        bool crashed = false;
        try {
            const auto began = co_await drive.lifecycle(engine->start(
              timer, timer.deadlines(), catalog, {heard.sink(), {}, {}}, 0));
            take(began.failure.outcome());
            require(
              began.state == engine_state::ready && began.recovered == 1,
              "a start with nothing failing did not take the segment in");
            // No checkpoint pinned the segment, so the WAL holds all three:
            // the first two, which their barriers made durable, are found
            // and written again; the third is found, where the failed
            // flush left it readable, or filled where it reverted.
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
        const auto began = co_await drive.lifecycle(engine->start(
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

// A segment writer whose own barrier fails: a store on one device takes a
// batch its segment makes durable, then one its WAL barrier alone reports,
// held in its run. A sync asked of the segment writes the run, and the
// barrier's flush fails for want of space (`found` is asked with the
// segment's data file first and says whether the run sets it to fail),
// doing to what it covered what the caller's environment says. The segment
// fails, and later work there gives no receipt: a request for it is refused
// once its owner has let it go, and a checkpoint asked for then keeps the
// reported batch's PREPARE in the WAL. With `crashes`, the device crashes
// then. Otherwise the shard
// stops, the start after it, with nothing failing and no crash between,
// writes the batch from the WAL again, whether it finds it intact or not,
// and the device crashes after that start. Either way the start after the
// crash takes the segment in with both batches, and both read back. `crash`
// stops the shard as the crash leaves it.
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
  workload_budget& budget,
  workload_budget& reserve,
  Driver drive,
  Timer& timer,
  Found found,
  bool crashes,
  Crash crash) {
    using engine_type = local_engine<Backend, Owner, Clock>;
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    co_await installation_contract::bootstrap(
      files, owner, spec, budget, work, drive);
    const std::array devices{spec};
    const auto make = [&] {
        return take(
          engine_type::make(
            {files, owner, devices, spec, 0, budget, budget, reserve, budget},
            wal_placed()));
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
            const auto began = co_await drive.lifecycle(engine->start(
              timer, timer.deadlines(), {}, {heard.sink(), {}, {}}, 0));
            take(began.failure.outcome());
            shared_out<Clock>(*engine);
            auto& table = *engine->table();
            auto& append = *engine->append();
            const auto target = take(
              co_await drive.lifecycle(
                table.create(lifecycle::creation(spec, 1), work)));
            co_await lifecycle::append_one<Clock>(
              append, target, 100, 1, budget, work, drive, timer);
            // Reported by its WAL barrier, and held unwritten in its run.
            const auto held = co_await appends::settle(
              append.append(
                target,
                co_await appends::request(
                  appends::child_wire(101, 1), budget, work),
                work),
              drive);
            const auto& receipt = appends::durable(held);
            require(
              receipt.wal && !receipt.segment,
              "the second batch was not reported by the WAL alone");
            armed = found(data);
            // The run is written, and the segment's barrier flushes it.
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
                  append, target, 102, 1, budget, work, drive));
                // A checkpoint asked for now keeps the reported batch's
                // PREPARE, its obligation pinned by the failed barrier: the
                // restart below reads the batch back.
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
            const auto began = co_await drive.lifecycle(engine->start(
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
        const auto began = co_await drive.lifecycle(engine->start(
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
            a, lifecycle::sight(200), budget, work, &*sealed.expected)));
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

// A group with one copy whose own barrier fails: a store on one device puts
// every group in its segment, takes a batch its segment makes durable, then
// a second whose barrier flush fails for want of space (`found` is asked with
// the segment's data file first and says whether the run sets it to fail),
// doing to what it covered what the caller's environment says: the second
// is never acknowledged. The shard stops and starts again with nothing
// failing and no crash between, which writes nothing again (no PREPARE
// names the group), then the device crashes and the shard starts once more.
// Where the device keeps the flush contract (`keeps`: what the failed flush
// covered stays pending, or reverts at once), that start is ready. Where
// the failed flush left the group readable and never durable, the start
// between took it as found, and the crash lost it under the boundary that
// start published: the last start may refuse the store as corrupt instead.
// Whenever it is ready, it serves the first batch, and whatever it serves
// is what was written. `crash` stops the shard as the crash leaves it.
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
  workload_budget& budget,
  workload_budget& reserve,
  Driver drive,
  Timer& timer,
  Found found,
  bool keeps,
  Crash crash) {
    using engine_type = local_engine<Backend, Owner, Clock>;
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    co_await installation_contract::bootstrap(
      files, owner, spec, budget, work, drive);
    const std::array devices{spec};
    const auto make = [&] {
        return take(
          engine_type::make(
            {files, owner, devices, spec, 0, budget, budget, reserve, budget},
            configuration()));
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
            const auto began = co_await drive.lifecycle(engine->start(
              timer, timer.deadlines(), {}, {heard.sink(), {}, {}}, 0));
            take(began.failure.outcome());
            shared_out<Clock>(*engine);
            auto& table = *engine->table();
            auto& append = *engine->append();
            const auto target = take(
              co_await drive.lifecycle(
                table.create(lifecycle::creation(spec, 1), work)));
            co_await lifecycle::append_one<Clock>(
              append, target, 100, 1, budget, work, drive, timer);
            armed = found(data);
            auto stages = append.append(
              target, co_await appends::request(wires[1], budget, work), work);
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
        // The segment's failure is what a stop after it reports.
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
            const auto began = co_await drive.lifecycle(engine->start(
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
        const auto began = co_await drive.lifecycle(engine->start(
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
                a, lifecycle::sight(200), budget, work, &*sealed.expected)));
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

// A failure seal after a segment's own barrier failed for want of space: a
// store on one device takes a batch its segment makes durable, then one its
// WAL barrier alone reports, held in its run. A sync asked of the segment
// writes the run, and the barrier's flush fails (`found` is asked with the
// segment's data file first and says whether the run sets it to fail),
// doing to what it covered what the caller's environment says. The segment
// fails, for its space, and is let go; its failure seal, asked with room,
// reads the WAL from the cutoff it holds and seals the segment at the end
// its writer reported, which takes in the second batch. Its sealed
// publication lets that batch's PREPARE go. The device crashes then
// (`crash` stops the shard as the crash leaves it), and the next start
// finds the segment sealed, with both batches reading back: whatever the
// failed flush left readable was written again by the seal before its one
// flush, as the WAL still held it. So the seal writes again every byte the
// failed barrier wrote: `watch(path)` starts recording the writes made to
// `path` and returns what answers them, (position, length) each, or nothing
// where the backend cannot tell. `held` says where the second batch's block
// ends (failed_barrier_block): with one that fills its unit to the end and a
// third batch held in the same run from that boundary, the seal counts the
// second batch's block, which it finds there, as written again, and writes
// it again all the same; with one that fills its unit and ends the run, the
// reported prefix ends on a unit boundary that no footer ends, and the seal
// closes the run with the footer its writer would have written.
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
  workload_budget& budget,
  workload_budget& reserve,
  Driver drive,
  Timer& timer,
  Found found,
  Crash crash,
  Watch watch,
  failed_barrier_block held) {
    using engine_type = local_engine<Backend, Owner, Clock>;
    const bool unit_end = held != failed_barrier_block::inside_its_unit;
    const bool third_batch = held == failed_barrier_block::filling_its_unit;
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    co_await installation_contract::bootstrap(
      files, owner, spec, budget, work, drive);
    const std::array devices{spec};
    const auto make = [&] {
        return take(
          engine_type::make(
            {files, owner, devices, spec, 0, budget, budget, reserve, budget},
            wal_placed()));
    };
    const auto a = appends::context(1);
    const auto paths = take(local_paths::make(spec.root));
    const auto data = take(paths.segment_file(
      0, {a.segment(), a.generation()}, local_segment_file::data));
    // The second batch's wire. Past its unit's inside, one whose block (its
    // envelope's prefix, its fixed part and its child) fills a unit, which
    // the run's blocks begin on.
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
            const auto began = co_await drive.lifecycle(engine->start(
              timer, timer.deadlines(), {}, {heard.sink(), {}, {}}, 0));
            take(began.failure.outcome());
            shared_out<Clock>(*engine);
            auto& table = *engine->table();
            auto& append = *engine->append();
            const auto target = take(
              co_await drive.lifecycle(
                table.create(lifecycle::creation(spec, 1), work)));
            co_await lifecycle::append_one<Clock>(
              append, target, 100, 1, budget, work, drive, timer);
            // Reported by its WAL barrier, and held unwritten in its run.
            const auto held = co_await appends::settle(
              append.append(
                target,
                co_await (
                  unit_end ? appends::request(second, budget, work, 4096)
                           : appends::request(second, budget, work)),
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
                      appends::child_wire(102, 1), budget, work),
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
            // The run is written, and the segment's barrier flushes it.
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
                // The run's one write begins where the second batch's
                // block does, on a unit boundary.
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
                // The publication pins no footer of the segment: the first
                // batch's run is found and written again, and the held
                // run's blocks and footer are filled or found: each is
                // counted as written by the seal.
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
        const auto began = co_await drive.lifecycle(engine->start(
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
            a, lifecycle::sight(200), budget, work, &*found_sealed)));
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
// Starts `engine` over `catalog`, advancing it with `step` until it is done,
// and returns its report. Where `most` is given, it is set to the most
// `budget` held after any step, above what it holds once the start is done:
// the start's need of it.
template<typename Engine, typename Timer, typename Step, typename Driver>
seastar::future<engine_start> stepped_start(
  Engine& engine,
  Timer& timer,
  std::span<const recovery_catalog_entry> catalog,
  lifecycle::told& heard,
  const workload_budget& budget,
  Step& step,
  std::uint64_t* most,
  Driver drive) {
    auto starting = engine.start(
      timer, timer.deadlines(), catalog, {heard.sink(), {}, {}}, 0);
    std::uint64_t peak = 0;
    while (co_await step(starting))
        peak = std::max(peak, budget.snapshot().bytes);
    auto began = co_await drive.lifecycle(std::move(starting));
    const auto after = budget.snapshot().bytes;
    if (most) *most = peak > after ? peak - after : 0;
    co_return began;
}

// A store on one device whose groups are WAL-placed and held in one run as
// long as a segment may hold, with `blocks` batches of `block_bytes` each
// appended in waves, each accepted before the next is asked, and every one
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

// A start whose tail after its recovered boundary is one held run longer
// than one write: a store takes `blocks` batches of `block_bytes` in one
// held run (held_run_appended()), and the device crashes, losing the run.
// The next start, whose recovery runs under `restart` and joins at most
// `write_bytes` into one write, 32 KiB unless given, fills every batch from
// the WAL and writes the run in writes of at most that size, holding no
// more of it than the tail passes' window of its PREPAREs and one write: it
// is ready within a budget that holding the run whole would exceed. `crash`
// stops the shard as the crash leaves it. Where `most` is given, `step`
// advances that start one event at a time and `most` is its need of
// `restart` (stepped_start()).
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
  workload_budget& budget,
  workload_budget& reserve,
  workload_budget& restart,
  Driver drive,
  Timer& timer,
  std::uint32_t blocks,
  std::size_t block_bytes,
  Crash crash,
  byte_count write_bytes = maximum_segment_alignment_bytes,
  Step step = {},
  std::uint64_t* most = nullptr) {
    using engine_type = local_engine<Backend, Owner, Clock>;
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    co_await installation_contract::bootstrap(
      files, owner, spec, budget, work, drive);
    const std::array devices{spec};
    auto config = held_run_configuration();
    config.merge.write_bytes = write_bytes;
    const auto a = appends::context(1);
    const std::array catalog{listed(1)};
    {
        lifecycle::told heard;
        auto engine = take(
          engine_type::make(
            {files, owner, devices, spec, 0, budget, budget, reserve, budget},
            config));
        runtime::first_failure failed;
        bool crashed = false;
        try {
            const auto began = co_await drive.lifecycle(engine->start(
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
              budget,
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
    auto engine = take(
      engine_type::make(
        {files, owner, devices, spec, 0, budget, budget, reserve, restart},
        config));
    runtime::first_failure failed;
    try {
        const auto began = co_await stepped_start(
          *engine, timer, catalog, heard, restart, step, most, drive);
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
    require(
      restart.snapshot().tasks == 0 && restart.snapshot().bytes == 0,
      "a start left its restart budget charged");
}

// What a restart's establishment of its recovered state did, and the order
// its writes reached the backend in, where the backend can tell.
struct successor_order_outcome final {
    // Why it failed, if it did; and, after it returned, whether the WAL
    // writer had prepared a successor and activated it.
    std::optional<runtime::operation_error> failure;
    bool prepared{false}, activated{false}, complete{false};
    // Whether the successor file's first write came after the last write
    // of the recovering publication.
    std::optional<bool> successor_after_publications;
};
// A store on one device takes one held run of `blocks` batches of
// `block_bytes` in one segment (held_run_appended()), and the device
// crashes, losing the run. The restart's steps are then run here by hand,
// so that its WAL writer can be read once it has established its state:
// inspection, the control, durable decisions, the inventory, one merge; a
// successor for the head, and a recovering publication for the segment,
// which writes its run from the WAL. It establishes that state with its WAL
// writer on `writing`, its control and ids on `reserve`, and every read and
// the publication on `publishing`, as a start passes them (local_engine.h).
// Where it departs from a start, no write it orders changes: the merge is
// given no durable cutoff, so it reads the WAL from its oldest file; its
// visitor plans and folds the obligation rows (restart_view in the
// successor contract) and nothing else; and no WAL file below the head is
// removed before the successor. `crash` stops the shard as the crash leaves
// it.
// `writes(path)` gives the indices of the first and the last write the
// backend applied to the file at `path`, or nothing where it cannot tell.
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
  workload_budget& budget,
  workload_budget& reserve,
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
      files, owner, spec, budget, work, drive);
    const std::array devices{spec};
    // A run held up to a quarter of a MiB, which the batches stay within.
    auto config = held_run_configuration();
    config.append.held_run_bytes = byte_count{256_KiB};
    const std::array catalog{listed(1)};
    {
        lifecycle::told heard;
        auto engine = take(
          engine_type::make(
            {files, owner, devices, spec, 0, budget, budget, reserve, budget},
            config));
        runtime::first_failure failed;
        bool crashed = false;
        try {
            const auto began = co_await drive.lifecycle(engine->start(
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
              budget,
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
          publishing,
          config.metadata,
          work)))
          .verdict
        == recovery_store_verdict::ready,
      "the crashed store was not ready to recover");
    auto control = take(
      co_await drive.lifecycle(
        control_type::open(
          files, owner, spec, 0, true, reserve, config.metadata, work)));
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
        ids = take(allocator_type::make(*control, reserve, config.id_block));
        writer = take(
          wal_type::make(
            *control,
            *ids,
            writing,
            config.wal,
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
        // The order of writes: the publication's last, the successor's
        // first.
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
    // Why the inventory failed, if it did; nothing after it then ran.
    std::optional<runtime::operation_error> failure;
    // The inventory's sealed targets, those found with their sealed extent
    // and times, and its finds made again.
    std::size_t sealed{0}, with_extent{0}, finds_again{0};
    // Each recovered generation's publication failure, in catalog order
    // (nothing where it was published); the publications made again; and
    // whether every one is durable.
    std::vector<std::optional<runtime::operation_error>> publications;
    std::size_t publications_again{0};
    bool complete{false};
    // Every generation whose publication failed keeps its publication file
    // as it was before the publications.
    bool failed_as_before{true};
};
// A store takes `sealed` generations, each failed on its own and sealed
// while the shard runs, then `unsealed` more, each written with one request
// and left writable, and the shard stops. A restart is then read by hand as
// a start reads it: inspection, the control, durable decisions, the
// inventory on `finding` with every generation found at once, one merge and
// its plan; then, once `before(paths)` has been called, the recovering
// publications of the unsealed generations on `publishing`, all at once. As
// in successor_order(), the merge is given no durable cutoff and its visitor
// only plans and folds the obligation rows; the pools it measures are the
// inventory's and the publications', which a start runs as here.
// The restart's reads are driven by `reader`, which may let several of the
// backend's completions in at once, so that what jobs run at once meet each
// other between their steps.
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
  workload_budget& budget,
  workload_budget& reserve,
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
      files, owner, spec, budget, work, drive);
    const std::array devices{spec};
    auto config = configuration();
    config.table.maximum_writable = std::max<std::uint32_t>(2, unsealed + 1);
    {
        lifecycle::told heard;
        auto engine = take(
          engine_type::make(
            {files, owner, devices, spec, 0, budget, budget, reserve, budget},
            config));
        runtime::first_failure failed;
        try {
            const auto began = co_await drive.lifecycle(engine->start(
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
                  budget,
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
                  budget,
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
          budget,
          config.metadata,
          work)))
          .verdict
        == recovery_store_verdict::ready,
      "the stopped store was not ready to recover");
    auto control = take(
      co_await reader.lifecycle(
        control_type::open(
          files, owner, spec, 0, true, reserve, config.metadata, work)));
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
            budget,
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
            auto planner = take(recovery_planner::make(found->targets, budget));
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
                budget,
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
              allocator_type::make(*control, reserve, config.id_block));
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

// A failure seal over one held run longer than one write: a store takes
// `blocks` batches of `block_bytes` in one held run (held_run_appended()),
// after a first checkpoint below them, and the segment then fails for its
// space before any barrier made the run durable. Its failure seal, at the
// end its writer reported, writes every batch of the run again, from the
// WAL where it finds none and from the bytes it verified where it finds
// them, with the footer that closes the run, in writes of at most one
// restart write, holding no more of the run than that, before its one
// flush: it seals within a budget that holding the run whole would exceed.
// The sealed segment serves its first batch. The seal runs under the
// budget the shard's table writes with, which the held run's own reservation
// also draws on while the run is held, so the seal's need is read instead:
// `step` advances the seal one event at a time, and the most the budget
// holds after any of them, above what it holds once the seal is done, is
// `most`.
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
  workload_budget& budget,
  workload_budget& reserve,
  Driver drive,
  Timer& timer,
  std::uint32_t blocks,
  std::size_t block_bytes,
  Step step,
  std::uint64_t& most) {
    using engine_type = local_engine<Backend, Owner, Clock>;
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    co_await installation_contract::bootstrap(
      files, owner, spec, budget, work, drive);
    const std::array devices{spec};
    const auto a = appends::context(1);
    lifecycle::told heard;
    auto engine = take(
      engine_type::make(
        {files, owner, devices, spec, 0, budget, budget, reserve, budget},
        held_run_configuration()));
    runtime::first_failure failed;
    try {
        const auto began = co_await drive.lifecycle(engine->start(
          timer, timer.deadlines(), {}, {heard.sink(), {}, {}}, 0));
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
        co_await held_run_appended(
          *engine->append(), target, blocks, block_bytes, budget, work, drive);
        require(
          table.fail(
            a,
            lifecycle::file_failure_of(runtime::file_failure_detail::no_space))
            == std::optional{segment_failure_kind::space},
          "a segment that met no space did not fail for its space");
        co_await lifecycle::left_append_owner<Clock>(table, a, drive, timer);
        const auto end = *table.failed_boundary(a)->sealable;
        auto sealing = table.seal_failed(a, end, 1);
        std::uint64_t peak = 0;
        while (co_await step(sealing))
            peak = std::max(peak, budget.snapshot().bytes);
        const auto sealed = co_await drive.lifecycle(std::move(sealing));
        // What the shard holds once the seal is done stays held throughout.
        const auto after = budget.snapshot().bytes;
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
            budget,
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

// A start over many small batches the WAL holds above an absent pin: a
// store on one device takes `batches` WAL-placed batches, in waves of as
// many as its append owner admits at once, so that they join held runs, and
// makes every one durable in its segment, with no checkpoint after the
// first; then the device crashes. The next start, whose recovery runs under
// `restart`, finds every batch intact under its run's footer, with its
// PREPARE in the WAL, and writes each again. What it holds for that grows
// with no PREPARE nor run: its tables, its pool of records and one working
// set for each walk it has open, so it is ready within a budget that
// keeping an entry for each PREPARE would exceed. `crash` stops the shard
// as the crash leaves it. Where `most` is given, `step` advances that start
// one event at a time and `most` is its need of `restart`
// (stepped_start()).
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
  workload_budget& budget,
  workload_budget& reserve,
  workload_budget& restart,
  Driver drive,
  Timer& timer,
  std::uint32_t batches,
  Crash crash,
  Step step = {},
  std::uint64_t* most = nullptr) {
    using engine_type = local_engine<Backend, Owner, Clock>;
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    co_await installation_contract::bootstrap(
      files, owner, spec, budget, work, drive);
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
        auto engine = take(
          engine_type::make(
            {files, owner, devices, spec, 0, budget, budget, reserve, budget},
            config));
        runtime::first_failure failed;
        bool crashed = false;
        try {
            const auto began = co_await drive.lifecycle(engine->start(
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
                        appends::child_wire(100 + done + i, 1), budget, work),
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
            // Every run written and its barrier durable.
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
    auto engine = take(
      engine_type::make(
        {files, owner, devices, spec, 0, budget, budget, reserve, restart},
        config));
    runtime::first_failure failed;
    try {
        const auto began = co_await stepped_start(
          *engine, timer, catalog, heard, restart, step, most, drive);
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
    require(
      restart.snapshot().tasks == 0 && restart.snapshot().bytes == 0,
      "a start left its restart budget charged");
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

// An engine's limits for the cases over long tails: every
// PREPARE in one WAL file, so that neither a checkpoint passes them nor
// anything syncs the segments' runs, and decode working sets that fit these
// batches, so that the walks' fixed charges leave room in a restart budget.
inline local_engine_config streamed_tail_configuration() {
    auto config = wal_placed();
    config.wal.capacity_bytes = byte_count{32_MiB};
    config.merge.wal.working_bytes = byte_count{1_MiB};
    config.merge.segment.working_bytes = byte_count{1_MiB};
    return config;
}
// The same for a store of `segments` segments: as many writable and
// attached at once, and a row for each segment's PREPAREs in the one WAL
// file.
inline local_engine_config streamed_tail_configuration(std::uint32_t segments) {
    auto config = streamed_tail_configuration();
    config.table.maximum_writable = std::max<std::uint32_t>(2, segments);
    config.append.maximum_segments = std::max(
      config.append.maximum_segments, segments);
    config.merge.obligations = std::max(config.merge.obligations, segments);
    return config;
}

// What the first life of those cases left: where the first segment's
// first block begins, and the WAL file every PREPARE lies in; where each
// segment's first block begins, and where the WAL's content ended once each
// segment's last batch was in it (in turn, all of them at once).
struct streamed_tail_stored final {
    std::uint64_t first{0};
    model::wal_incarnation_id wal;
    std::vector<std::uint64_t> firsts, ends;
};
// The first life of those cases: a store with its WAL on `control` takes
// `batches` WAL-placed batches in each of `segments` segments on `data`,
// generations 1 on, a wave's requests going to the segments in turn, in
// waves of as many as its append owner admits at once, so that they join
// held runs, written and not synced, with no checkpoint after the first.
// Without `in_turn`, every batch of a segment goes before the next
// segment's (`batches` a multiple of a wave). With `synced`, every run is
// then written and synced. Then `crash`.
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
  workload_budget& budget,
  workload_budget& reserve,
  Driver drive,
  Timer& timer,
  const local_engine_config& config,
  std::uint32_t segments,
  std::uint32_t batches,
  bool synced,
  Crash crash,
  bool in_turn = true) {
    using engine_type = local_engine<Backend, Owner, Clock>;
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    // As many requests as one formation's members can take while the
    // groups before them are in flight: they join one WAL group.
    constexpr std::uint32_t wave = 24;
    require(
      in_turn || batches % wave == 0,
      "a store's segments one after another take whole waves each");
    std::optional<std::uint64_t> first;
    std::optional<model::wal_incarnation_id> wal;
    std::vector<std::uint64_t> firsts(segments), ends;
    // The segment request `i` goes to, and its place among that
    // segment's.
    const auto segment_of = [&](std::uint32_t i) {
        return in_turn ? i % segments : i / batches;
    };
    const auto place_of = [&](std::uint32_t i) {
        return in_turn ? i / segments : i % batches;
    };
    lifecycle::told heard;
    auto engine = take(
      engine_type::make(
        {files, owner, devices, control, 0, budget, budget, reserve, budget},
        config));
    runtime::first_failure failed;
    bool crashed = false;
    try {
        const auto began = co_await drive.lifecycle(engine->start(
          timer, timer.deadlines(), {}, {heard.sink(), {}, {}}, 0));
        take(began.failure.outcome());
        // A share that places every segment's whole bound.
        shared_out<Clock>(
          *engine,
          byte_count{std::max<std::uint64_t>(1_GiB, segments * 128_MiB)});
        auto& append = *engine->append();
        std::vector<local_append_target> targets;
        targets.reserve(segments);
        for (std::uint32_t g = 1; g <= segments; ++g)
            targets.push_back(take(
              co_await drive.lifecycle(
                engine->table()->create(lifecycle::creation(data, g), work))));
        const auto total = segments * batches;
        std::vector<seastar::future<local_append_outcome>> pending;
        pending.reserve(wave);
        for (std::uint32_t done = 0; done != total;) {
            const auto count = std::min(total - done, wave);
            // Each is accepted before the next is asked, so that they join
            // forming groups in order.
            for (std::uint32_t i = done; i != done + count; ++i) {
                const auto segment = segment_of(i);
                auto stages = append.append(
                  targets[segment],
                  co_await appends::request(
                    appends::child_wire(100 + place_of(i), segment + 1),
                    budget,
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

// What a start over those segments wrote back: each segment's data file
// through its recovered boundary, in order, once it is ready with every
// batch of `batches` a segment, generations 1 to `segments`.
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

// A start whose tails after their segments' first damage hold `batches`
// PREPAREs each, in `segments` segments whose PREPAREs interleave in the
// WAL: the store's first life is streamed_tail_store()'s, its runs synced
// only for tail_damage::none, and the device crashes as `damage` says
// (first_granule_zeroed needs `crash` to keep every write). The next start,
// whose recovery runs under `restart`, fills from the WAL every slot the
// crash took, writes again every slot it finds intact, and is ready with
// every batch. A tail keeps the span of its PREPAREs only, and the tail
// passes read them again from the WAL, so the start is ready within a
// budget that keeping an entry for each would exceed. Returns what the
// start wrote back (streamed_tail_written()). `crash` stops the shard as
// the crash leaves it. Where `most` is given, `step` advances that start
// one event at a time and `most` is its need of `restart`
// (stepped_start()).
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
  workload_budget& budget,
  workload_budget& reserve,
  workload_budget& restart,
  Driver drive,
  Timer& timer,
  std::uint32_t segments,
  std::uint32_t batches,
  tail_damage damage,
  Crash crash,
  Step step = {},
  std::uint64_t* most = nullptr) {
    using engine_type = local_engine<Backend, Owner, Clock>;
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    co_await installation_contract::bootstrap(
      files, owner, spec, budget, work, drive);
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
                          budget,
                          reserve,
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
    auto engine = take(
      engine_type::make(
        {files, owner, devices, spec, 0, budget, budget, reserve, restart},
        config));
    std::string written;
    runtime::first_failure failed;
    try {
        const auto began = co_await stepped_start(
          *engine, timer, catalog, heard, restart, step, most, drive);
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
    require(
      restart.snapshot().tasks == 0 && restart.snapshot().bytes == 0,
      "a start left its restart budget charged");
    co_return written;
}

// What a start over tails read of the WAL file, from where it began until it
// was ready; that file's size; and where the WAL's content ends.
struct tails_read final {
    std::uint64_t bytes{0}, file_bytes{0}, content{0};
};
// A start over `segments` segments whose tails after their first damage hold
// `batches` PREPAREs each, interleaved in the WAL as
// wal_held_tail_streamed_within_budget() lays them out, every run lost by an
// ordinary crash: it fills every slot from the WAL and is ready with every
// batch. `count(path)` begins counting the bytes the backend reads of
// `path` and returns a callable that answers how many were read in [begin,
// end); `crash` stops the shard as the crash leaves it. Returns what the
// start read of the WAL file (tails_read).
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
  workload_budget& budget,
  workload_budget& reserve,
  workload_budget& restart,
  Driver drive,
  Timer& timer,
  std::uint32_t segments,
  std::uint32_t batches,
  Crash crash,
  Count count) {
    using engine_type = local_engine<Backend, Owner, Clock>;
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    co_await installation_contract::bootstrap(
      files, owner, spec, budget, work, drive);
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
      budget,
      reserve,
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
    auto engine = take(
      engine_type::make(
        {files, owner, devices, spec, 0, budget, budget, reserve, restart},
        config));
    runtime::first_failure failed;
    try {
        const auto reads = count(wal);
        const auto began = co_await drive.lifecycle(engine->start(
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
// Two tails far apart in the WAL, with what restart finds whole between
// them: segment 1 takes its `batches` batches, then segment 2 its, then
// segment 3 its, every run written and synced, every write kept by the
// crash. With `damaged`, the first 512 bytes of the first block of segments
// 1 and 3 are then zeroed: their walks stop there, before runs that follow
// intact, and each has a tail of every PREPARE naming it, while segment 2 is
// found whole. The start is ready with every batch. `count` is
// wal_read_by_tails()'s; `crash` stops the shard as the crash leaves it,
// keeping every write. Returns what the start read of the WAL between the
// end of segment 1's PREPAREs and the beginning of segment 3's, a read window
// in from each, and in all.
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
  workload_budget& budget,
  workload_budget& reserve,
  workload_budget& restart,
  Driver drive,
  Timer& timer,
  std::uint32_t batches,
  bool damaged,
  Crash crash,
  Count count) {
    using engine_type = local_engine<Backend, Owner, Clock>;
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    co_await installation_contract::bootstrap(
      files, owner, spec, budget, work, drive);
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
      budget,
      reserve,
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
    auto engine = take(
      engine_type::make(
        {files, owner, devices, spec, 0, budget, budget, reserve, restart},
        config));
    runtime::first_failure failed;
    try {
        const auto reads = count(wal);
        const auto began = co_await drive.lifecycle(engine->start(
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

// A start over tails of `batches` lost PREPAREs in each of `segments`
// segments, interleaved in the WAL, cut after its `cut`th write to any of
// their data files: the store's first life is streamed_tail_store()'s, its
// runs lost by an ordinary crash, and the next start, whose writing tail
// pass reads the tails again from the WAL over the union of their spans,
// holding at most `window` of their PREPAREs (the engine's by default),
// writes them back in writes of the smallest size a restart joins. The
// device crashes once the `cut`th of them is applied, keeping what its crash
// policy samples of what was written and not synced. A start with nothing
// cut is then ready with every batch, and what it wrote back
// (streamed_tail_written()) is set in `written`, the same whatever the cut;
// a start done before its cut filled every slot from the WAL. Returns
// whether the cut start was done before its cut, which ends a sweep.
// `crash` stops the shard as the crash leaves it; `count(paths)` begins
// counting the backend's writes to any of `paths` and returns a callable
// that answers how many it applied; `step` advances a start one event at a
// time.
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
  workload_budget& budget,
  workload_budget& reserve,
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
    using engine_type = local_engine<Backend, Owner, Clock>;
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    co_await installation_contract::bootstrap(
      files, owner, spec, budget, work, drive);
    const std::array devices{spec};
    auto config = streamed_tail_configuration(segments);
    config.merge.write_bytes = maximum_segment_alignment_bytes;
    if (window) config.merge.tail_window = *window;
    const auto make = [&] {
        return take(
          engine_type::make(
            {files, owner, devices, spec, 0, budget, budget, reserve, budget},
            config));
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
      budget,
      reserve,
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
        auto starting = engine->start(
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
                require(
                  began.state == engine_state::ready
                    && began.materialized == segments * batches,
                  "a start over lost tails was not ready, or did not fill "
                  "every slot from the WAL");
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
            // What closes after a crash may fail.
            static_cast<void>(co_await drive.lifecycle(engine->stop()));
            files.power_on();
        }
    }
    lifecycle::told heard;
    auto engine = make();
    runtime::first_failure failed;
    try {
        const auto began = co_await drive.lifecycle(engine->start(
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

// A start over held runs in `segments` segments whose PREPAREs interleave,
// every run synced, cut after its `cut`th write to any of their data files:
// the store's first life is streamed_tail_store()'s with `batches` batches a
// segment. The merge holds one walk open and serves a segment's queue
// every eight PREPAREs, so each segment's walk is suspended mid-run whenever
// another's queue runs, and writes what it assembled through its last whole
// unit before it is; and its writes are of the smallest size a restart
// joins. The device crashes once the `cut`th write is applied, keeping what
// its crash policy samples of what was written and not synced. A start with
// nothing cut is then ready with every batch, and what it wrote back
// (streamed_tail_written()) is set in `written`, the same whatever the cut;
// a start done before its cut found every run intact and wrote it again.
// Returns whether the cut start was done before its cut, which ends a
// sweep. `crash` stops the shard as the crash leaves it; `count(paths)`
// begins counting the backend's writes to any of `paths` and returns a
// callable that answers how many it applied; `step` advances a start one
// event at a time.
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
  workload_budget& budget,
  workload_budget& reserve,
  Driver drive,
  Timer& timer,
  std::uint32_t segments,
  std::uint32_t batches,
  std::uint32_t cut,
  Crash crash,
  Count count,
  Step step,
  std::string& written) {
    using engine_type = local_engine<Backend, Owner, Clock>;
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    co_await installation_contract::bootstrap(
      files, owner, spec, budget, work, drive);
    const std::array devices{spec};
    auto config = streamed_tail_configuration();
    config.table.maximum_writable = std::max<std::uint32_t>(2, segments);
    config.merge.obligations = std::max(config.merge.obligations, segments);
    config.merge.cursors = 1;
    config.merge.pending = 8;
    config.merge.write_bytes = maximum_segment_alignment_bytes;
    const auto make = [&] {
        return take(
          engine_type::make(
            {files, owner, devices, spec, 0, budget, budget, reserve, budget},
            config));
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
      budget,
      reserve,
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
        auto starting = engine->start(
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
                // Every run is intact, so each resumed walk finds it where
                // its suspension left off and writes it again: none is
                // left to a segment's tail.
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
            // A start the crash broke may end in a failure or an exception.
            try {
                static_cast<void>(
                  co_await drive.lifecycle(std::move(starting)));
            } catch (...) {
                static_cast<void>(std::current_exception());
            }
            // What closes after a crash may fail.
            static_cast<void>(co_await drive.lifecycle(engine->stop()));
            files.power_on();
        }
    }
    lifecycle::told heard;
    auto engine = make();
    runtime::first_failure failed;
    try {
        const auto began = co_await drive.lifecycle(engine->start(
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

// A segment whose pinned footer is damaged before a long tail: a store
// takes 24 WAL-placed batches, written and synced, and a
// checkpoint pins the footer closing them; then 100 more, never synced, which
// an ordinary crash loses; then the pinned footer's first bytes are zeroed.
// The start finds the segment's pin damaged, so the segment stops there and
// no walk runs after it: each of the 100 PREPAREs after it is reported a
// candidate, read again from the WAL by the proving tail pass, and the
// shard is not ready. `crash` stops the shard as the crash leaves it.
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
  workload_budget& budget,
  workload_budget& reserve,
  Driver drive,
  Timer& timer,
  Crash crash) {
    using engine_type = local_engine<Backend, Owner, Clock>;
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    co_await installation_contract::bootstrap(
      files, owner, spec, budget, work, drive);
    const std::array devices{spec};
    const auto config = streamed_tail_configuration();
    const auto make = [&] {
        return take(
          engine_type::make(
            {files, owner, devices, spec, 0, budget, budget, reserve, budget},
            config));
    };
    constexpr std::uint32_t pinned = 24, after = 100;
    // Where the pinned footer begins: after the last pinned batch's block.
    std::optional<std::uint64_t> footer;
    {
        lifecycle::told heard;
        auto engine = make();
        runtime::first_failure failed;
        bool crashed = false;
        try {
            const auto began = co_await drive.lifecycle(engine->start(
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
                      appends::child_wire(100 + i, 1), budget, work),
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
        const auto began = co_await drive.lifecycle(engine->start(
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

// A start over held runs in many segments at once: the store's first life
// is streamed_tail_store()'s with `batches` small batches in each of
// `segments` segments, so that every segment's held run is part-written at
// every point of the WAL, every run then written and synced; then the
// device crashes. The next start, whose recovery runs under `restart` on a
// record pool of `records` where given, finds every batch intact under its
// run's footer, with its PREPARE in the WAL, and writes each again. Returns
// what it wrote back (streamed_tail_written()). Where `most` is given,
// `step` advances that start one event at a time and `most` is its need of
// `restart` (stepped_start()).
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
  workload_budget& budget,
  workload_budget& reserve,
  workload_budget& restart,
  Driver drive,
  Timer& timer,
  std::uint32_t segments,
  std::uint32_t batches,
  std::optional<std::uint32_t> records,
  Crash crash,
  Step step = {},
  std::uint64_t* most = nullptr) {
    using engine_type = local_engine<Backend, Owner, Clock>;
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    co_await installation_contract::bootstrap(
      files, owner, spec, budget, work, drive);
    const std::array devices{spec};
    // The one WAL file holds every batch's PREPARE: a file that filled
    // would rotate, and the checkpoint a rotation runs would pass the
    // synced runs' PREPAREs.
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
      budget,
      reserve,
      drive,
      timer,
      config,
      segments,
      batches,
      true,
      crash));
    lifecycle::told heard;
    auto engine = take(
      engine_type::make(
        {files, owner, devices, spec, 0, budget, budget, reserve, restart},
        config));
    std::string written;
    runtime::first_failure failed;
    try {
        const auto began = co_await stepped_start(
          *engine, timer, catalog, heard, restart, step, most, drive);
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
    require(
      restart.snapshot().tasks == 0 && restart.snapshot().bytes == 0,
      "a start left its restart budget charged");
    co_return written;
}

// A crash after a seal's publication and before its owner records it: the
// next start finds the segment sealed while its owner's catalog holds it
// unsealed, and reports it with what its device holds, encoded, its times
// and the mark of a sealed segment found by a start; covered, as every
// sealed row on a healthy device. What it is opened against is the seal's
// own: a session opens from it and reads, and a removal authorized by its
// extent removes it. A start whose catalog holds it sealed at that
// generation reports nothing of it.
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
  workload_budget& budget,
  workload_budget& reserve,
  Driver drive,
  Timer& timer) {
    using engine_type = local_engine<Backend, Owner, Clock>;
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    co_await installation_contract::bootstrap(
      files, owner, spec, budget, work, drive);
    const std::array devices{spec};
    const auto make = [&] {
        return take(
          engine_type::make(
            {files, owner, devices, spec, 0, budget, budget, reserve, budget},
            configuration()));
    };
    const auto a = appends::context(1);
    std::optional<sealed_segment_expectation> own;
    std::optional<boundary_times> times;
    {
        lifecycle::told heard;
        auto engine = make();
        runtime::first_failure failed;
        try {
            const auto began = co_await drive.lifecycle(engine->start(
              timer, timer.deadlines(), {}, {heard.sink(), {}, {}}, 0));
            take(began.failure.outcome());
            shared_out<Clock>(*engine);
            auto& table = *engine->table();
            const auto target = take(
              co_await drive.lifecycle(
                table.create(lifecycle::creation(spec, 1), work)));
            co_await lifecycle::append_one<Clock>(
              *engine->append(), target, 100, 1, budget, work, drive, timer);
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
            const auto began = co_await drive.lifecycle(engine->start(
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
        const auto began = co_await drive.lifecycle(engine->start(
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
                a, lifecycle::sight(200), budget, work, &*own)));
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

// A recovered seal whose attempt fails after its decision is durable, before
// its sealed publication, leaves the segment recovering and the decision
// for the next start. After a crash that start carries the decision out
// before its merge: it reports the entry executed, sealed and covered, and
// found sealed with what its device holds, sealed at R; the decision is
// retired, and every reported batch reads back through that expectation.
// The decision names the empty plan, so carrying it out reads no WAL file:
// none is read from the start's first write, which is its execution's
// first, to the execution's first write of the segment's data file. `found`
// is told that data file just before the seal and answers whether its next
// write fails; when it does not, the run only finds the file, and the seal
// succeeds. `watched`, watching from `watched.watch(spec, data)`, answers
// `watched.reads()` with the WAL reads of that span, or none when it did not
// see the span whole, with a read of the data file in it.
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
  workload_budget& budget,
  workload_budget& reserve,
  Driver drive,
  Timer& timer,
  Found found,
  Watched& watched) {
    using engine_type = local_engine<Backend, Owner, Clock>;
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    co_await installation_contract::bootstrap(
      files, owner, spec, budget, work, drive);
    const std::array devices{spec};
    const auto make = [&] {
        return take(
          engine_type::make(
            {files, owner, devices, spec, 0, budget, budget, reserve, budget},
            wal_placed()));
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
            const auto began = co_await drive.lifecycle(engine->start(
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
                  budget,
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
            const auto began = co_await drive.lifecycle(engine->start(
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
        const auto began = co_await drive.lifecycle(engine->start(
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
            a, lifecycle::sight(200), budget, work, &*expected)));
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

// The owners a restart takes in as recovering number twice the writable
// bound, so two crashes in a row leave nothing a start cannot take in. With
// two writable segments, two are written and the device crashes; the next
// start takes both in as recovered, and two new segments are made writable
// beside them, each written, and the device crashes again. The third start
// takes all four in at once: none is kept for a place, and every row says
// recovered.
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
  workload_budget& budget,
  workload_budget& reserve,
  Driver drive,
  Timer& timer) {
    using engine_type = local_engine<Backend, Owner, Clock>;
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    co_await installation_contract::bootstrap(
      files, owner, spec, budget, work, drive);
    const std::array devices{spec};
    // One life: started on `catalogued`, `body` judges the start and writes,
    // then the device crashes and the shard stops.
    const auto life = [&](
                        std::span<const recovery_catalog_entry> catalogued,
                        auto body) -> seastar::future<> {
        lifecycle::told heard;
        auto engine = take(
          engine_type::make(
            {files, owner, devices, spec, 0, budget, budget, reserve, budget},
            configuration()));
        runtime::first_failure failed;
        try {
            const auto began = co_await drive.lifecycle(engine->start(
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
    // Segments of `first` and the next, made writable and written once.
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
              budget,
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
    auto engine = take(
      engine_type::make(
        {files, owner, devices, spec, 0, budget, budget, reserve, budget},
        configuration()));
    runtime::first_failure failed;
    try {
        const auto began = co_await drive.lifecycle(engine->start(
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

// A failure seal that reads the WAL holds the cutoff its decision was
// classified from for as long as the decision may still be carried out:
// from its proving pass, through an attempt that fails after the decision
// is durable, to its sealed publication. A segment that failed for want of
// space is sealed above its data start, and its attempt's first write meets
// no space. Its owner holds the cutoff after the attempt: a checkpoint
// forced then leaves the cutoff where it was, and the same
// seal asked again, with room, carries out the same decision at the decided
// end and lets the hold go. With `stopped`, the shard stops after the
// attempt instead: the cutoff is kept through the stop's own checkpoint,
// and the next start carries the decision out from it. `found` is told the
// segment's data file just before the seal and answers whether the
// operation its caller chose fails for want of space: the attempt's first
// write, or its one flush; when it does not, the run only finds the file,
// and the seal succeeds. Given `crash`, the device crashes once the seal
// asked again has succeeded (`crash` stops the shard as the crash leaves
// it), and every batch below the decided end reads back after the next
// start: what the failed attempt wrote, which a failed flush may have left
// readable but never durable, is no part of the seal unless written again.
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
  workload_budget& budget,
  workload_budget& reserve,
  Driver drive,
  Timer& timer,
  Found found,
  bool stopped,
  Crash crash = nullptr) {
    constexpr bool crashes = !std::is_same_v<Crash, std::nullptr_t>;
    using engine_type = local_engine<Backend, Owner, Clock>;
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    co_await installation_contract::bootstrap(
      files, owner, spec, budget, work, drive);
    const std::array devices{spec};
    const auto make = [&] {
        return take(
          engine_type::make(
            {files, owner, devices, spec, 0, budget, budget, reserve, budget},
            wal_placed()));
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
            const auto began = co_await drive.lifecycle(engine->start(
              timer, timer.deadlines(), {}, {heard.sink(), {}, {}}, 0));
            take(began.failure.outcome());
            shared_out<Clock>(*engine);
            auto& table = *engine->table();
            auto& checkpoint = *engine->checkpoint();
            // A first checkpoint, below every PREPARE the segment will have.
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
                  budget,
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
            const auto began = co_await drive.lifecycle(engine->start(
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
                a, lifecycle::sight(200), budget, work, &*found_sealed)));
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
        const auto began = co_await drive.lifecycle(engine->start(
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
            a, lifecycle::sight(200), budget, work, &*found_sealed)));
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

// A seal of a recovered segment takes a place among the open sealed owners
// as a live seal does: a try, never a wait. Two lives of two writable
// segments each, each stopped, leave four segments unsealed; a start whose
// bounds are one writable segment and one open sealed owner takes two in
// and keeps two for places. The first seal finds a place, and its owner
// stays open; the first kept segment is taken in once that seal leaves its
// place among the recovering. With a session of that owner in use, so that
// nothing can be let go, the second seal finds no place: its owner closes
// once it is sealed, and the second kept segment is taken in. Its
// expectation opens it cold once the session is let go, and the last two
// seal, each in the place of the one before. The table never holds more
// open sealed owners than its bound, but for one that found no place while
// the close it began as its seal answered runs.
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
  workload_budget& budget,
  workload_budget& reserve,
  Driver drive,
  Timer& timer) {
    using engine_type = local_engine<Backend, Owner, Clock>;
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    co_await installation_contract::bootstrap(
      files, owner, spec, budget, work, drive);
    const std::array devices{spec};
    const auto make = [&](local_engine_config config) {
        return take(
          engine_type::make(
            {files, owner, devices, spec, 0, budget, budget, reserve, budget},
            config));
    };
    // A life of two writable segments, `first` and the next, each made and
    // written once, on `catalogued`; then a stop.
    const auto written = [&](
                           std::span<const recovery_catalog_entry> catalogued,
                           std::uint64_t first) -> seastar::future<> {
        lifecycle::told heard;
        auto engine = make(configuration());
        runtime::first_failure failed;
        try {
            const auto began = co_await drive.lifecycle(engine->start(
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
                  budget,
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
        const auto began = co_await drive.lifecycle(engine->start(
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
        // What each seal answered it is opened against.
        std::vector<seastar::lw_shared_ptr<const sealed_segment_expectation>>
          expected(4);
        // A seal that finds a place has its owner among the open sealed
        // ones as it answers, any it let go already gone. One that finds
        // none begins its owner's close as it answers, and its owner is
        // counted once that close has let it go.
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
            // In use: opened, and not yet asked for a read.
            auto in_use = take(
              co_await drive.lifecycle(table.open_session(
                context(1), lifecycle::sight(200), budget, work)));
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
                budget,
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

// The checkpoint owner retires a discard decision through the shard's log
// once no durable checkpoint can carry it. A discard held for a segment
// whose sealed publication then covers it, before any cut could take it,
// waits for the owner's next run, which unlinks its file and lets it go. One
// a run's cut took is carried by the durable checkpoint, and is not retired
// when its segment's publication covers it: only once a cut taken after the
// cover is adopted.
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
  workload_budget& budget,
  workload_budget& reserve,
  Driver drive,
  Timer& timer) {
    using engine_type = local_engine<Backend, Owner, Clock>;
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    co_await installation_contract::bootstrap(
      files, owner, spec, budget, work, drive);
    const std::array devices{spec};
    lifecycle::told heard;
    auto engine = take(
      engine_type::make(
        {files, owner, devices, spec, 0, budget, budget, reserve, budget},
        configuration()));
    runtime::first_failure failed;
    try {
        const auto began = co_await drive.lifecycle(engine->start(
          timer, timer.deadlines(), {}, {heard.sink(), {}, {}}, 0));
        take(began.failure.outcome());
        shared_out<Clock>(*engine);
        // A failure seal takes the control's first block of decisions.
        runtime::first_failure memory;
        memory.observe(std::make_exception_ptr(std::bad_alloc{}));
        const auto sealed = co_await lifecycle::failure_sealed<Clock>(
          *engine->table(),
          *engine->append(),
          spec,
          budget,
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
        // A run the seal asked for ends first; then, in one step, no cut
        // is taken between the hold and the cover.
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

        // A discard a run's cut took, which the durable checkpoint then
        // carries: covered, it waits until a cut taken after the cover is
        // adopted, which the owner takes for the entry the cover let go of
        // though its cutoff stands still, and only then is its file gone.
        // Every group here is placed in its segment, so the cutoff stands
        // still: the discard's PREPARE is below it, and a run that releases
        // restart marks publishes the cut that takes it.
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

// A shard tells each checkpoint that becomes durable, once, with its cut and
// its cutoff, its start's own included, and numbers its cuts above the floor
// its start was given, so its tells follow every cut a start before it told.
// A sealed segment's restart mark names the first cut that no longer carries
// it, and the WAL position above its last PREPARE: the checkpoint that passes
// both is the first after which no start names it, the table says so, and
// the mark's place among those a restart names is let go. A segment sealed
// before any checkpoint pinned it, and let go of by the table, is released
// by the first checkpoint whose cutoff passes where the WAL ended for it,
// though no checkpoint ever carried an entry for it. Started again with both
// listed, the shard marks each above its floor and its own first checkpoint
// passes them. The tell itself allocates nothing, the allocator's injector
// armed to fail the first allocation.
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
  workload_budget& budget,
  workload_budget& reserve,
  Driver drive,
  Timer& timer) {
    using engine_type = local_engine<Backend, Owner, Clock>;
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    co_await installation_contract::bootstrap(
      files, owner, spec, budget, work, drive);
    const std::array devices{spec};
    const auto a = appends::context(1);
    const auto b = appends::context(2);
    const auto make = [&] {
        return take(
          engine_type::make(
            {files, owner, devices, spec, 0, budget, budget, reserve, budget},
            configuration()));
    };
    constexpr std::uint64_t floor = 6;
    std::uint64_t newest = 0;
    {
        lifecycle::told heard;
        checkpoints_told told;
        auto engine = make();
        runtime::first_failure failed;
        try {
            const auto began = co_await drive.lifecycle(engine->start(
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
              *engine->append(), first, 100, 1, budget, work, drive, timer);
            // A durable checkpoint pins its footer: one asked to release
            // marks is published though the cutoff stands still.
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
            // The checkpoint that lets go of it passes its mark.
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
            // Sealed before any checkpoint pinned it, then let go of.
            shared_out<Clock>(*engine);
            const auto second = take(
              co_await drive.lifecycle(
                table.create(lifecycle::creation(spec, 2), work)));
            co_await lifecycle::append_one<Clock>(
              *engine->append(), second, 100, 2, budget, work, drive, timer);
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
        // Started again with both listed: each is marked above the floor,
        // which the shard's own first checkpoint passes.
        lifecycle::told heard;
        checkpoints_told told;
        auto engine = make();
        runtime::first_failure failed;
        try {
            const std::array catalog{listed(1), listed(2)};
            const auto began = co_await drive.lifecycle(engine->start(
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
            // One more sealed segment, and a tell made here, armed.
            shared_out<Clock>(*engine);
            auto& table = *engine->table();
            const auto c = appends::context(3);
            const auto third = take(
              co_await drive.lifecycle(
                table.create(lifecycle::creation(spec, 3), work)));
            co_await lifecycle::append_one<Clock>(
              *engine->append(), third, 100, 3, budget, work, drive, timer);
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

// A shard whose restart catalog has room for four sealed segments beside
// what it lists unsealed asks for a checkpoint once a quarter of that room
// holds marks, published though its segment-placed appends move no cutoff:
// a run of more seals than the room, with no checkpoint asked for by anyone
// else, never finds the room full, so no seal waits for a place, and the
// marks it leaves are passed by the checkpoints it asked for. Where the
// backend's order is the scheduler's alone (`counted`), each seal's
// checkpoint is told before the next seal, so a run of `rolls` seals is told
// at least one checkpoint for each quarter of the room they filled.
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
  workload_budget& budget,
  workload_budget& reserve,
  Driver drive,
  Timer& timer,
  std::uint32_t rolls,
  bool counted) {
    using engine_type = local_engine<Backend, Owner, Clock>;
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    co_await installation_contract::bootstrap(
      files, owner, spec, budget, work, drive);
    const std::array devices{spec};
    auto config = configuration();
    config.table.maximum_prepared = config.table.maximum_writable;
    constexpr std::uint32_t room = 4;
    config.table.maximum_restart_catalog = static_cast<std::uint32_t>(
      config.table.listed_unsealed() + room);
    lifecycle::told heard;
    checkpoints_told told;
    auto engine = take(
      engine_type::make(
        {files, owner, devices, spec, 0, budget, budget, reserve, budget},
        config));
    runtime::first_failure failed;
    try {
        const auto began = co_await drive.lifecycle(engine->start(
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
              budget,
              work,
              drive,
              timer);
            const auto sealed = co_await drive.lifecycle(
              table.seal(appends::context(generation)));
            take(sealed.failure.outcome());
            peak = std::max(
              peak, segment_table_test_access::unpassed_marks(table));
            // Sealed owners the table keeps no more.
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

// A shard whose restart catalog has room for one sealed segment beside what
// it lists unsealed, its small groups placed in the WAL and held in their
// segments. An attached segment's held group keeps the WAL cutoff below the
// one sealed segment's mark, so the checkpoint a seal asks for passes
// nothing; the table then has the append owner sync the attached segments
// that hold the cutoff, the next checkpoint passes the mark, and the next
// seal is let in with no WAL pressure. Once the checkpoint owner keeps its
// cutoff, a seal waiting for a place no checkpoint can free is told once, and
// the end of its wait once.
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
  workload_budget& budget,
  workload_budget& reserve,
  Driver drive,
  Timer& timer) {
    using engine_type = local_engine<Backend, Owner, Clock>;
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    co_await installation_contract::bootstrap(
      files, owner, spec, budget, work, drive);
    const std::array devices{spec};
    auto config = configuration();
    config.table.maximum_prepared = config.table.maximum_writable;
    config.table.maximum_restart_catalog = static_cast<std::uint32_t>(
      config.table.listed_unsealed() + 1);
    // Small groups placed in the WAL and held in their segments, as the
    // append owner places them by default.
    config.append.segment_placement_bytes
      = local_append_config{}.segment_placement_bytes;
    config.append.held_run_bytes = local_append_config{}.held_run_bytes;
    lifecycle::told heard;
    checkpoints_told told;
    std::vector<sealed_places_pressure> places;
    places.reserve(8);
    auto engine = take(
      engine_type::make(
        {files, owner, devices, spec, 0, budget, budget, reserve, budget},
        config));
    runtime::first_failure failed;
    try {
        const auto began = co_await drive.lifecycle(engine->start(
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
        // Each segment takes one group, durable in the WAL and held in the
        // segment: nothing here syncs an attachment, so a group stays in
        // the WAL until its segment's seal, or a sync asked for it.
        const auto written =
          [&](std::uint64_t generation) -> seastar::future<> {
            // A sample of the device as fresh as a shard's sampler keeps it.
            shared_out<Clock>(*engine);
            const auto target = take(
              co_await drive.lifecycle(
                table.create(lifecycle::creation(spec, generation), work)));
            static_cast<void>(appends::durable(
              co_await appends::settle(
                append.append(
                  target,
                  co_await appends::request(
                    appends::child_wire(100, generation), budget, work),
                  work),
                drive)));
        };
        const auto sealed = [&](std::uint64_t generation) {
            return table.seal(appends::context(generation));
        };
        // The attached segment whose held group keeps the cutoff, and the
        // sealed one whose mark lies above that group.
        co_await written(1);
        co_await written(2);
        take((co_await drive.lifecycle(sealed(2))).failure.outcome());
        // Its mark is passed once the attached segment is synced, whether
        // the checkpoint its own mark asked for or the next seal's frees it.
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
        // A cutoff kept: the next mark is passed by no checkpoint, and a
        // seal after it waits for a place none can free.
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

// The same shard, its cutoff held, as a scan or a seal that reads the WAL
// holds it. A seal waiting for a place asks a release that passes nothing:
// the attached segments are synced once for it, not again at each
// checkpoint told while groups keep coming, which the held cutoff lets pass
// no mark. A failure seal of a segment listed among what a restart takes in
// takes no place: its device set aside, it decides in its own row and keeps
// the cutoff with that seal still waiting, which is told, and the end of
// that wait, which only its segment's close ends.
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
  workload_budget& budget,
  workload_budget& reserve,
  Driver drive,
  Timer& timer) {
    using engine_type = local_engine<Backend, Owner, Clock>;
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    co_await installation_contract::bootstrap(
      files, owner, spec, budget, work, drive);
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
    auto engine = take(
      engine_type::make(
        {files, owner, devices, spec, 0, budget, budget, reserve, budget},
        config));
    runtime::first_failure failed;
    try {
        const auto began = co_await drive.lifecycle(engine->start(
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
                    appends::child_wire(logical, generation), budget, work),
                  work),
                drive)));
        };
        const auto first = co_await created(1);
        // The segment that fails: its group synced in it, so that it pins
        // nothing in the WAL.
        const auto doomed = appends::context(2);
        const auto failing_target = co_await created(2);
        co_await lifecycle::append_one<Clock>(
          append, failing_target, 100, 2, budget, work, drive, timer);
        // A first checkpoint, so that a later one that moves no cutoff is
        // told as standing still.
        checkpoint.release_marks();
        static_cast<void>(take(co_await drive.lifecycle(checkpoint.request())));
        // It fails before the next is made: a failed segment counts among
        // the writable ones no more.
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
        // A group only the WAL holds, in the segment that stays attached.
        co_await held(first, 100, 1);
        // The one place, taken by a seal whose mark no checkpoint passes
        // while the hold stands.
        co_await held(co_await created(3), 100, 3);
        take((co_await drive.lifecycle(table.seal(appends::context(3))))
               .failure.outcome());
        // Its release, and the one after the attached segment's sync; a
        // seal of a fifth waits for a place meanwhile.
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
        // Each checkpoint told while the hold stands, a group held in the
        // attached segment since the last: one each, and nothing synced
        // for the release again.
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
        // The failure seal takes no place: listed among what a restart
        // takes in, it decides in its own row, and keeps the cutoff with
        // the seal still waiting.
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
        // Only its segment's close ends that wait.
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

// A segment that failed for want of space while two groups held in it, each
// only in the WAL, pins them: the release's write of the run it held is
// refused, so the barrier over them fails, and their PREPAREs keep the
// checkpoint cutoff below them until the segment's own publication. With one
// place among the sealed segments a restart names, a seal of another segment
// takes it, and its mark lies above those pins, so no checkpoint passes it
// while they stand. The failure seal is listed among what a restart takes in
// as recovering, and is sealed in that row: it waits for no place, and its
// publication releases the pins, after which a checkpoint passes both marks,
// the lent row first, and the row comes back. With `waiting`, a live seal of
// a third segment waits for the place meanwhile: the places sink is told
// that a seal waits while the pins hold the cutoff, and told the end of the
// wait once the failure seal has released them and that seal has its place.
// `found` is told the failing segment's data file before its failure and
// answers whether its next write fails for want of space; when it does not,
// nothing is pinned, and only the end is asserted.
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
  workload_budget& budget,
  workload_budget& reserve,
  Driver drive,
  Timer& timer,
  Found found,
  bool waiting) {
    using engine_type = local_engine<Backend, Owner, Clock>;
    using access = segment_table_test_access;
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    co_await installation_contract::bootstrap(
      files, owner, spec, budget, work, drive);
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
    auto engine = take(
      engine_type::make(
        {files, owner, devices, spec, 0, budget, budget, reserve, budget},
        config));
    const auto paths = take(local_paths::make(spec.root));
    runtime::first_failure failed;
    try {
        const auto began = co_await drive.lifecycle(engine->start(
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
        // A sample asked and read before each creation: one asked after the
        // failure for want of space returns the device.
        const auto created =
          [&](
            std::uint64_t generation) -> seastar::future<local_append_target> {
            engine->placement()->await_shares();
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
                    appends::child_wire(logical, generation), budget, work),
                  work),
                drive)));
        };
        const auto rows = [&] {
            return access::available(table, access::bound::adoptable);
        };
        static_cast<void>(co_await created(1));
        const auto doomed = appends::context(2);
        const auto failing_target = co_await created(2);
        // A first checkpoint, below every PREPARE the segment will have.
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
            // The release's write of the held run was refused: its groups
            // are pinned, and they hold the cutoff.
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
        // The one place, taken by a seal whose mark lies above the pins.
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
        // Its publication released the pins: a checkpoint passes both marks,
        // the row comes back, and the seal that waited has its place.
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

} // namespace kwaque::storage::testing::local_engine_contract
