#pragma once

#include "src/base/allocation.h"
#include "src/base/units.h"
#include "src/bytes/allocation_profile.h"
#include "src/storage/local_control.h"
#include "src/storage/local_namespace.h"
#include "src/storage/tests/local_metadata_fixture.h"
#include "src/storage/tests/local_publication_contract.h"
#include "src/storage/tests/local_store_walks.h"
#include "src/storage/tests/retry_test_support.h"
#include "src/storage/zero_fill.h"

#include <algorithm>
#include <array>
#include <optional>
#include <span>
#include <string>
#include <vector>

namespace kwaque::storage::testing::store_contract {
using publication_contract::identity;
using publication_contract::require;
using publication_contract::take;
inline local_store_io_limits limits() { return {.charge = bytes::charge}; }
// The read window every read-back path of this build reads, as the fitting
// caps it: the largest power of two from the contiguous ceiling whose served
// charge fits the ceiling (largest_chargeable()), 128 KiB natively and 64 KiB
// under the system allocator's charge.
inline byte_count chargeable_window() noexcept {
    auto window = maximum_contiguous_allocation_bytes;
    while (bytes::charge(byte_count{window}).value()
           > maximum_contiguous_allocation_bytes)
        window /= 2;
    return byte_count{window};
}
// Whether `refused` is a fixed bound of `limit`: the code and the kind a
// budget's own refusal has, with the bound named.
inline bool
refused_at(const runtime::operation_error& refused, std::uint64_t limit) {
    if (
      refused.code() != errc::resource_exhausted
      || refused.operation() != runtime::operation_kind::resource)
        return false;
    for (std::size_t i = 0; i != refused.context_size(); ++i)
        if (refused.context_at(i)->key == runtime::operation_context_key::limit)
            return refused.context_at(i)->value == limit;
    return false;
}
// `config`, a WAL's or a segment writer's, with zeros of `budget`'s as a shard
// lends them to its writers. One that writes none is left without.
template<typename Config>
Config zeros_lent(Config config, workload_budget& budget) {
    bool writes = config.preallocation_bytes.value() != 0;
    if constexpr (requires { config.control_reserve_bytes; })
        writes = writes || config.control_reserve_bytes.value() != 0;
    if (writes) config.zeros = take(zero_chunk::make(budget));
    return config;
}
inline local_device_spec specification(
  runtime::file_path root,
  local_directory_identity directory,
  std::uint8_t device = 0x33,
  local_device_role role = local_device_role::all,
  std::uint32_t shards = 2) {
    return {
      std::move(root),
      local_store_context::make(
        identity<model::cluster_id>(0x11),
        identity<model::broker_id>(0x22),
        identity<device_store_id>(device),
        local_store_shard)
        .value(),
      {1, storage_alignment::make(byte_count{4096}).value(), shards, role},
      directory,
      storage_alignment::make(byte_count{4096}).value()};
}
// Supplied ownership facts only. No fake host flock or synthetic mount probe.
struct ownership_input final {
    std::span<const local_device_spec> specs;
    bool active{true};
    seastar::future<runtime::result<void>>
    validate(const local_device_spec& spec) {
        if (
          !active || std::find(specs.begin(), specs.end(), spec) == specs.end())
            return seastar::make_ready_future<runtime::result<void>>(
              runtime::failure(detail::path_error(errc::wrong_context)));
        return seastar::make_ready_future<runtime::result<void>>(
          runtime::result<void>{});
    }
};
// How many bytes a backend has read from a file so far, as asked, where it
// can tell: a fake counts them, a native backend cannot.
struct uncounted_reads final {
    std::optional<std::uint64_t>
    operator()(const runtime::file_path&) const noexcept {
        return std::nullopt;
    }
};
// How many writes a backend has been asked for so far, where it can tell.
struct uncounted_writes final {
    std::optional<std::uint64_t> operator()() const noexcept {
        return std::nullopt;
    }
};
// How many operations that may change what a device holds a backend has
// applied so far, where it can tell: writes, flushes, truncations,
// creations, removals, renames and directory syncs, never opens or closes.
struct uncounted_mutations final {
    std::optional<std::uint64_t> operator()() const noexcept {
        return std::nullopt;
    }
};
// The writes to one file that reached past a size, from when watch() was
// asked, where a backend can tell.
struct unwatched_writes final {
    void watch(const runtime::file_path&, std::uint64_t) const noexcept {}
    std::optional<std::uint64_t> beyond() const noexcept {
        return std::nullopt;
    }
};
template<runtime::file_system_backend Backend, typename Driver>
seastar::future<std::string>
read_bytes(Backend& files, const runtime::file_path& path, Driver drive) {
    auto file = take(co_await drive.lifecycle(files.open(path, {})));
    runtime::first_failure failed;
    std::string result;
    try {
        auto read = take(
          co_await drive.lifecycle(
            file.read(runtime::file_position{}, byte_count{65536})));
        result = kwaque::storage::testing::flat(read.data());
    } catch (...) {
        failed.observe(std::current_exception());
    }
    try {
        failed.observe(co_await drive.lifecycle(file.close()));
    } catch (...) {
        failed.observe(std::current_exception());
    }
    take(failed.outcome());
    co_return result;
}
// Reads a whole file of any length in bounded requests; read_bytes returns
// at most its first 64 KiB.
template<runtime::file_system_backend Backend, typename Driver>
seastar::future<std::string>
read_all_bytes(Backend& files, const runtime::file_path& path, Driver drive) {
    auto file = take(co_await drive.lifecycle(files.open(path, {})));
    runtime::first_failure failed;
    std::string result;
    try {
        for (;;) {
            auto read = take(
              co_await drive.lifecycle(file.read(
                runtime::file_position{result.size()}, byte_count{65536})));
            const auto chunk = kwaque::storage::testing::flat(read.data());
            result += chunk;
            if (read.eof() || chunk.empty()) break;
        }
    } catch (...) {
        failed.observe(std::current_exception());
    }
    try {
        failed.observe(co_await drive.lifecycle(file.close()));
    } catch (...) {
        failed.observe(std::current_exception());
    }
    take(failed.outcome());
    co_return result;
}
template<runtime::file_system_backend Backend, typename Driver>
seastar::future<> write_bytes(
  Backend& files,
  const runtime::file_path& path,
  std::string bytes,
  Driver drive) {
    auto file = take(
      co_await drive.lifecycle(files.open(
        path,
        {.access = runtime::file_access::read_write,
         .create = true,
         .truncate = true})));
    runtime::first_failure failed;
    try {
        if (!bytes.empty()) {
            auto written = co_await drive.lifecycle(file.write(
              runtime::file_position{},
              kwaque::bytes::fragmented_buffer::copy_of(
                std::span<const char>{bytes})
                .value()));
            failed.observe(written);
            if (written)
                require(
                  written->value() == bytes.size(), "fixture short write");
        }
        if (!failed.failed())
            failed.observe(co_await drive.lifecycle(file.flush()));
    } catch (...) {
        failed.observe(std::current_exception());
    }
    try {
        failed.observe(co_await drive.lifecycle(file.close()));
    } catch (...) {
        failed.observe(std::current_exception());
    }
    take(failed.outcome());
    const auto split = path.value().rfind('/');
    take(
      co_await drive.lifecycle(files.sync_directory(take(
        runtime::file_path::make(
          split == 0 ? "/" : path.value().substr(0, split))))));
}

// What a start reads before it trusts any identity. lost+found and the
// broker's named entries leave a root pristine; a store.meta temporary, cut
// in its write or whole, is never read, so an initialization that wrote it is
// finished and the next open removes it; an identity is read as found only
// from a published store.meta, and one that does not decode, or declares more
// than a metadata file holds, is refused as malformed or corrupt. `spare` is a
// second empty root, outside `spec`'s.
template<
  runtime::file_system_backend Backend,
  local_directory_owner Owner,
  typename Driver>
seastar::future<> found_identity(
  Backend& files,
  Owner& ownership,
  const local_device_spec& spec,
  const runtime::file_path& spare,
  workload_budget& budget,
  Driver drive) {
    const std::array specs{spec};
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    const auto child = [](const runtime::file_path& root, std::string name) {
        return take(local_child_path(
          root, take(runtime::file_name::make(std::move(name)))));
    };
    const auto temporary =
      [](const runtime::file_path& root, std::uint8_t attempt) {
          const auto name = take(local_temporary_name(
            take(runtime::file_name::make("store.meta")),
            local_publication_generation::make(1).value(),
            attempt));
          return take(local_child_path(root, name));
      };
    const auto find = [&](const runtime::file_path& root) {
        return drive.lifecycle(
          find_local_identity(files, root, budget, limits(), work));
    };
    take(
      co_await drive.lifecycle(
        files.create_directories(child(spec.root, "lost+found"))));
    take(
      co_await drive.lifecycle(
        files.create_directories(child(spec.root, "crash_reports"))));
    co_await write_bytes(
      files,
      child(spec.root, ".kwaque-crash-loop"),
      std::string(64, 'c'),
      drive);
    co_await write_bytes(
      files, temporary(spec.root, 0), std::string(100, 'x'), drive);
    {
        const auto report = take(
          co_await drive.lifecycle(inspect_local_store(
            files, ownership, spec, budget, limits(), work)));
        require(
          report.state == local_store_state::pristine
            && report.bootstrap_compatible,
          "the broker's entries or a torn identity temporary left the root "
          "unpristine");
        const auto found = take(co_await find(spec.root));
        require(!found, "a torn identity temporary was read as an identity");
    }
    {
        auto initialized = co_await drive.lifecycle(initialize_local_stores(
          files,
          ownership,
          specs,
          {local_store_intent::create_or_resume},
          budget,
          limits(),
          work,
          storage::testing::local_walks_here{}));
        take(initialized.failure.outcome());
        const auto found = take(co_await find(spec.root));
        require(
          found && found->owner == spec.owner
            && found->identity == spec.identity,
          "the published identity was not read as found");
        auto opened = co_await drive.lifecycle(initialize_local_stores(
          files,
          ownership,
          specs,
          {local_store_intent::must_exist},
          budget,
          limits(),
          work,
          storage::testing::local_walks_here{}));
        take(opened.failure.outcome());
        require(
          opened.temporaries_removed == 1
            && !take(
              co_await drive.lifecycle(files.exists(temporary(spec.root, 0)))),
          "the open left the torn identity temporary");
        require(
          take(
            co_await drive.lifecycle(
              files.exists(child(spec.root, "lost+found"))))
            && take(
              co_await drive.lifecycle(
                files.exists(child(spec.root, ".kwaque-crash-loop")))),
          "the open touched the broker's entries");
    }
    // A refused open removes nothing: the store exists on `spec`, `spare`
    // beside it holds none.
    {
        co_await write_bytes(
          files, temporary(spec.root, 2), std::string(100, 'x'), drive);
        auto with_spare = spec;
        with_spare.root = spare;
        with_spare.directory = {
          spec.directory.device, spec.directory.inode + 1};
        with_spare.owner = local_store_context::make(
                             spec.owner.cluster(),
                             spec.owner.broker(),
                             identity<device_store_id>(0x7a),
                             local_store_shard)
                             .value();
        with_spare.identity.role = local_device_role::data;
        with_spare.broker_entries.clear();
        const std::array both{spec, with_spare};
        ownership_input pair{both};
        auto refused = co_await drive.lifecycle(initialize_local_stores(
          files,
          pair,
          both,
          {local_store_intent::must_exist},
          budget,
          limits(),
          work,
          storage::testing::local_walks_here{}));
        require(
          refused.failure.failed() && refused.temporaries_removed == 0
            && take(
              co_await drive.lifecycle(files.exists(temporary(spec.root, 2)))),
          "a refused open removed a temporary");
    }
    // A whole temporary names no store until the rename publishes it.
    co_await write_bytes(
      files, temporary(spare, 0), local_fixture::read("store"), drive);
    co_await write_bytes(
      files, temporary(spare, 1), std::string(4096, '\0'), drive);
    {
        const auto found = take(co_await find(spare));
        require(!found, "an unpublished identity temporary was read as found");
    }
    // A published identity that does not decode is refused, in its body
    // and in its envelope's declared sizes alike.
    for (const std::size_t at :
         {std::size_t{80}, std::size_t{11}, std::size_t{15}}) {
        auto flipped = local_fixture::read("store");
        flipped[at] = static_cast<char>(
          static_cast<unsigned char>(flipped[at]) ^ 0x80U);
        co_await write_bytes(files, child(spare, "store.meta"), flipped, drive);
        const auto found = co_await find(spare);
        require(
          !found
            && (found.error().code() == errc::corrupt_data || found.error().code() == errc::malformed_data),
          "a store.meta that does not decode was read as found");
    }
}

template<
  runtime::file_system_backend Backend,
  local_directory_owner Owner,
  typename Driver>
seastar::future<> exercise(
  Backend& files,
  Owner& ownership,
  const local_device_spec& spec,
  workload_budget& budget,
  Driver drive) {
    const std::array specs{spec};
    const auto paths = take(local_paths::make(spec.root));
    const auto marker = take(paths.store());
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    const local_store_open_options create{local_store_intent::create_or_resume};
    const local_store_open_options unopened{local_store_intent::must_exist};
    {
        const auto report = take(
          co_await drive.lifecycle(inspect_local_store(
            files, ownership, spec, budget, limits(), work)));
        require(
          report.state == local_store_state::pristine
            && report.bootstrap_compatible,
          "empty owned store was not pristine");
    }
    // The broker's probe file, which a crash left, changes no root's state:
    // it stays for the rest of the exercise.
    co_await write_bytes(
      files,
      take(local_child_path(
        spec.root,
        take(runtime::file_name::make(local_deployment_probe_name)))),
      std::string(4096, '\0'),
      drive);
    {
        const auto report = take(
          co_await drive.lifecycle(inspect_local_store(
            files, ownership, spec, budget, limits(), work)));
        require(
          report.state == local_store_state::pristine
            && report.bootstrap_compatible,
          "a root holding the broker's probe file was not pristine");
        auto refused = co_await drive.lifecycle(initialize_local_stores(
          files,
          ownership,
          specs,
          unopened,
          budget,
          limits(),
          work,
          storage::testing::local_walks_here{}));
        require(
          refused.failure.failed() && !refused.mutation_attempted,
          "must-exist initialized an empty store");
        require(
          !take(co_await drive.lifecycle(files.exists(marker))),
          "must-exist wrote identity");
    }
    const auto unexpected = take(local_child_path(
      spec.root, take(runtime::file_name::make(".unrecognized"))));
    co_await write_bytes(files, unexpected, std::string(4096, 'x'), drive);
    {
        auto blocked = co_await drive.lifecycle(initialize_local_stores(
          files,
          ownership,
          specs,
          create,
          budget,
          limits(),
          work,
          storage::testing::local_walks_here{}));
        require(
          blocked.failure.failed()
            && blocked.reports[0].state == local_store_state::unsupported
            && blocked.reports[0].place == unexpected
            && blocked.failed_on == std::size_t{0},
          "polluted directory accepted, or its entry not named");
        require(
          !take(co_await drive.lifecycle(files.exists(marker))),
          "pollution was hidden by new identity");
        require(
          (co_await read_bytes(files, unexpected, drive))
            == std::string(4096, 'x'),
          "pollution changed on rejection");
    }
    take(co_await drive.lifecycle(files.remove_file(unexpected)));
    // A known interrupted bootstrap prefix, independently specified bytes.
    co_await write_bytes(files, marker, local_fixture::read("store"), drive);
    {
        auto report = take(
          co_await drive.lifecycle(inspect_local_store(
            files, ownership, spec, budget, limits(), work)));
        require(
          report.state == local_store_state::incomplete
            && report.bootstrap_compatible,
          "matching identity prefix was not resumable");
        auto initialized = co_await drive.lifecycle(initialize_local_stores(
          files,
          ownership,
          specs,
          create,
          budget,
          limits(),
          work,
          storage::testing::local_walks_here{}));
        take(initialized.failure.outcome());
        require(
          initialized.stages[0] == local_bootstrap_stage::complete,
          "bootstrap did not finish");
    }
    require(
      (co_await read_bytes(files, marker, drive))
        == local_fixture::read("store"),
      "resume rewrote immutable identity bytes");
    const auto control_path = take(paths.control(0));
    require(
      (co_await read_bytes(files, control_path, drive))
        == local_fixture::read("control_empty"),
      "initial control differs from independent fixture");
    {
        auto report = take(
          co_await drive.lifecycle(inspect_local_store(
            files, ownership, spec, budget, limits(), work)));
        require(
          report.state == local_store_state::existing
            && report.controls == spec.identity.shard_count
            && report.headless_controls == spec.identity.shard_count,
          "unactivated store classification lost control state");
    }
    using control_type = local_control_owner<Backend, Owner>;
    auto control = take(
      co_await drive.lifecycle(
        control_type::open(
          files, ownership, spec, 0, false, budget, limits(), work)));
    runtime::first_failure failed;
    seastar::promise<runtime::result<void>> proceed;
    bool released = false;
    std::optional<seastar::future<local_publication_outcome>> pending;
    // Updates that wait their turn behind `pending`, and the order they ran.
    std::array<std::optional<seastar::future<local_publication_outcome>>, 2>
      queued;
    std::vector<int> order;
    order.reserve(2);
    try {
        auto before = take(control->snapshot());
        pending.emplace(control->update(
          [](local_shard_control& next) -> runtime::result<void> {
              next.object_high = local_object_high{16};
              return {};
          },
          [&proceed](const auto&, const auto&, auto&) {
              return proceed.get_future();
          },
          work));
        // Updates take turns in call order. Two wait behind the one in
        // flight without their edits running; one more is rejected with no
        // effect, as untouched admission pressure.
        queued[0].emplace(control->update(
          [&order](local_shard_control& next) -> runtime::result<void> {
              order.push_back(0);
              next.decision_high = local_decision_high{8};
              return {};
          },
          work));
        queued[1].emplace(control->update(
          [&order](local_shard_control& next) -> runtime::result<void> {
              order.push_back(1);
              // Each edit sees the fields current when its turn starts.
              if (
                next.object_high.value() != 16
                || next.decision_high.value() != 8)
                  return runtime::failure(
                    detail::path_error(errc::wrong_context));
              next.deletion_high = local_deletion_high{4};
              return {};
          },
          work));
        bool overlapped = false;
        auto excess = co_await drive.lifecycle(control->update(
          [&overlapped](local_shard_control&) -> runtime::result<void> {
              overlapped = true;
              return {};
          },
          work));
        require(
          excess.failure.error()
            && excess.failure.error()->code() == errc::queue_full
            && excess.admission_rejected && !overlapped && order.empty()
            && control->waiting() == maximum_control_waiters,
          "a control edit past the waiting bound was admitted, or one ran "
          "before its turn");
        require(
          take(control->snapshot()).generation == before.generation,
          "control installed before publication");
        released = true;
        proceed.set_value(runtime::result<void>{});
        {
            auto waiting = std::move(*pending);
            pending.reset();
            auto done = co_await drive.lifecycle(std::move(waiting));
            take(done.failure.outcome());
        }
        for (auto& waiting : queued) {
            auto turn = std::move(*waiting);
            waiting.reset();
            auto done = co_await drive.lifecycle(std::move(turn));
            take(done.failure.outcome());
        }
        require(
          order.size() == 2 && order[0] == 0 && order[1] == 1
            && control->waiting() == 0,
          "waiting control edits did not run in call order");
        const auto current = take(control->snapshot());
        require(
          current.fields.object_high.value() == 16
            && current.fields.decision_high.value() == 8
            && current.fields.deletion_high.value() == 4,
          "serialized update lost another field");
        require(
          current.generation.value() == before.generation.value() + 3,
          "control generation did not advance exactly");
        auto reset = co_await drive.lifecycle(control->update(
          [](local_shard_control& next) -> runtime::result<void> {
              next.object_high = local_object_high{};
              return {};
          },
          work));
        require(
          reset.failure.failed()
            && take(control->snapshot()).fields.object_high.value() == 16,
          "counter high mark reset");
    } catch (...) {
        failed.observe(std::current_exception());
    }
    if (!released)
        proceed.set_value(runtime::failure(detail::path_error(errc::aborted)));
    if (pending) {
        try {
            auto done = co_await drive.lifecycle(std::move(*pending));
            failed.observe(done.failure.outcome());
        } catch (...) {
            failed.observe(std::current_exception());
        }
        pending.reset();
    }
    for (auto& waiting : queued) {
        if (!waiting) continue;
        try {
            static_cast<void>(co_await drive.lifecycle(std::move(*waiting)));
        } catch (...) {
            failed.observe(std::current_exception());
        }
        waiting.reset();
    }
    take(co_await drive.lifecycle(control->close()));
    require(
      budget.snapshot().tasks == 1,
      "closed control refunded retained state early");
    control.reset();
    take(failed.outcome());
    control = take(
      co_await drive.lifecycle(
        control_type::open(
          files, ownership, spec, 0, false, budget, limits(), work)));
    const auto reopened = control->snapshot();
    take(co_await drive.lifecycle(control->close()));
    control.reset();
    require(
      reopened && reopened->fields.object_high.value() == 16
        && reopened->fields.decision_high.value() == 8,
      "reopen lost persisted control fields");
    const auto stable = co_await read_bytes(files, marker, drive);
    co_await write_bytes(
      files, marker, local_fixture::read("future_minimum"), drive);
    {
        auto report = take(
          co_await drive.lifecycle(inspect_local_store(
            files, ownership, spec, budget, limits(), work)));
        require(
          report.state == local_store_state::unsupported
            && report.place == marker,
          "future format was not reported with its file");
        auto refused = co_await drive.lifecycle(initialize_local_stores(
          files,
          ownership,
          specs,
          create,
          budget,
          limits(),
          work,
          storage::testing::local_walks_here{}));
        require(
          refused.failure.failed() && !refused.mutation_attempted,
          "unsupported store was changed");
        require(
          (co_await read_bytes(files, marker, drive))
            == local_fixture::read("future_minimum"),
          "unsupported bytes were rewritten");
    }
    for (auto name : {"reserved_common", "payload_length"}) {
        const auto corrupt = local_fixture::read(name);
        co_await write_bytes(files, marker, corrupt, drive);
        auto report = take(
          co_await drive.lifecycle(inspect_local_store(
            files, ownership, spec, budget, limits(), work)));
        require(
          report.state == local_store_state::corrupt && report.place == marker,
          "malformed store was not classified corrupt with its file");
        auto refused = co_await drive.lifecycle(initialize_local_stores(
          files,
          ownership,
          specs,
          create,
          budget,
          limits(),
          work,
          storage::testing::local_walks_here{}));
        require(
          refused.failure.failed() && !refused.mutation_attempted,
          "corrupt identity was rewritten");
        require(
          (co_await read_bytes(files, marker, drive)) == corrupt,
          "corrupt bytes changed on rejection");
    }
    co_await write_bytes(files, marker, stable, drive);
    // The record of a shard: damaged, cut short, and not there at all. Each is
    // told with its file, as a directory without its own entries is.
    const auto recorded = co_await read_bytes(files, control_path, drive);
    const auto inspected =
      [&](local_store_state state, const auto& place) -> seastar::future<> {
        const auto report = take(
          co_await drive.lifecycle(inspect_local_store(
            files, ownership, spec, budget, limits(), work)));
        require(
          report.state == state && report.place == place,
          "a store was not classified, or not by the file at fault");
    };
    // What the journal's directory holds is the journal's to judge: storage
    // makes it, and neither enters nor misses it.
    {
        const auto place = [&](const runtime::file_path& in, const char* name) {
            return take(
              local_child_path(in, take(runtime::file_name::make(name))));
        };
        const auto shard = take(
          runtime::file_path::make(
            control_path.value().substr(0, control_path.value().rfind('/'))));
        const auto journal = take(local_child_path(
          shard, take(runtime::file_name::make(local_journal_directory))));
        require(
          take(co_await drive.lifecycle(files.exists(journal))),
          "the initialization made no directory for the journal");
        for (const auto* name :
             {"journal-00",
              "snapshot-v0000-0000000000000006-000",
              "journal-01.tmp-0000000000000001-00",
              "planted"})
            co_await write_bytes(
              files, place(journal, name), std::string(4096, 'j'), drive);
        co_await inspected(local_store_state::existing, std::nullopt);
        unsigned entered = 0;
        auto visit = [&](const local_namespace_entry& entry) {
            if (entry.path.value().starts_with(journal.value() + "/"))
                ++entered;
            return seastar::make_ready_future<runtime::result<bool>>(true);
        };
        take(
          co_await drive.lifecycle(walk_local_namespace(
            files, ownership, spec, budget, limits(), work, visit)));
        require(entered == 0, "the walk entered the journal's directory");
        for (const auto* name :
             {"journal-00",
              "snapshot-v0000-0000000000000006-000",
              "journal-01.tmp-0000000000000001-00",
              "planted"})
            take(
              co_await drive.lifecycle(
                files.remove_file(place(journal, name))));
        take(co_await drive.lifecycle(files.remove_directory(journal)));
        co_await inspected(local_store_state::existing, std::nullopt);
        co_await write_bytes(files, journal, std::string(4096, 'j'), drive);
        co_await inspected(local_store_state::corrupt, journal);
        take(co_await drive.lifecycle(files.remove_file(journal)));
    }
    for (const std::size_t kept : {recorded.size(), std::size_t{16}}) {
        auto damaged = recorded.substr(0, kept);
        damaged.back() = static_cast<char>(damaged.back() ^ 1);
        co_await write_bytes(files, control_path, damaged, drive);
        co_await inspected(local_store_state::corrupt, control_path);
    }
    take(co_await drive.lifecycle(files.remove_file(control_path)));
    // Its directory is listed before the record is looked for, so the record
    // is the first found missing.
    co_await inspected(local_store_state::incomplete, control_path);
    {
        auto refused = co_await drive.lifecycle(initialize_local_stores(
          files,
          ownership,
          specs,
          unopened,
          budget,
          limits(),
          work,
          storage::testing::local_walks_here{}));
        require(
          refused.failure.failed() && !refused.mutation_attempted,
          "missing existing control was initialized empty");
        require(
          !take(co_await drive.lifecycle(files.exists(control_path))),
          "missing control was recreated");
    }
}
} // namespace kwaque::storage::testing::store_contract
