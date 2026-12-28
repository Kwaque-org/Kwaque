#include "src/base/error.h"
#include "src/base/invariant.h"
#include "src/base/logging.h"
#include "src/base/units.h"
#include "src/broker/application_internal.h"
#include "src/broker/crash_limiter.h"
#include "src/broker/crash_recorder.h"
#include "src/broker/damage_marker.h"
#include "src/broker/data_directory.h"
#include "src/broker/device_probe.h"
#include "src/broker/device_states.h"
#include "src/broker/directory_sync.h"
#include "src/broker/fatal_action.h"
#include "src/broker/identity_text.h"
#include "src/broker/start_verdict.h"
#include "src/broker/storage_actions.h"
#include "src/broker/storage_directories.h"
#include "src/broker/storage_plan.h"
#include "src/broker/store_judgement.h"
#include "src/codec/cooperative.h"
#include "src/codec/limits.h"
#include "src/model/identity_mint.h"
#include "src/resource/workload_class.h"
#include "src/runtime/error.h"
#include "src/runtime/file_error.h"
#include "src/runtime/file_error_internal.h"
#include "src/runtime/production/random.h"
#include "src/storage/device_placement.h"
#include "src/storage/format_context.h"
#include "src/storage/fragment_table.h"
#include "src/storage/local_metadata.h"
#include "src/storage/local_paths.h"
#include "src/storage/local_segment.h"
#include "src/storage/local_store_bootstrap.h"
#include "src/storage/local_store_config.h"
#include "src/storage/local_store_inspection.h"
#include "src/storage/workload_budget.h"

#include <seastar/core/abort_source.hh>
#include <seastar/core/coroutine.hh>
#include <seastar/core/file.hh>
#include <seastar/core/seastar.hh>
#include <seastar/core/smp.hh>

#include <fmt/format.h>

#include <algorithm>
#include <array>
#include <bitset>
#include <cerrno>
#include <cstddef>
#include <cstdint>
#include <exception>
#include <expected>
#include <filesystem>
#include <memory>
#include <new>
#include <optional>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <system_error>
#include <utility>
#include <vector>

namespace kwaque::broker::detail {

// One configured storage device through the store step.
struct store_step_device final {
    store_device judged;
    runtime::file_path root;
    // What the host checks read at the root, once it was read.
    storage::local_directory_identity directory{};
    // The block its kept probe file is written in; none where it kept none.
    std::optional<byte_count> probe_block;
    // What its segments align to: what the probe read, or the least, where a
    // developer's broker runs on a device that reported nothing it may use.
    storage::storage_alignment segment_alignment;
    // Its setting aside was logged.
    bool told{false};

    // Nothing failed it yet.
    [[nodiscard]] bool usable() const noexcept {
        return judged.found.has_value();
    }
    void failed(
      start_call at,
      const runtime::operation_error& error,
      std::optional<runtime::file_path> file = std::nullopt) {
        judged.found = runtime::failure(error);
        judged.at = at;
        judged.file = std::move(file);
    }
};

namespace {

storage::local_device_role device_role(config::device_role role) {
    switch (role) {
    case config::device_role::data:
        return storage::local_device_role::data;
    case config::device_role::wal_control:
        return storage::local_device_role::wal_control;
    case config::device_role::all:
        return storage::local_device_role::all;
    }
    return storage::local_device_role::all;
}

std::string joined(const std::vector<std::string>& reasons) {
    std::string text;
    for (const auto& reason : reasons) {
        if (!text.empty()) {
            text += "; ";
        }
        text += reason;
    }
    return text;
}

std::vector<store_device> judged(std::span<const store_step_device> devices) {
    std::vector<store_device> output;
    output.reserve(devices.size());
    for (const auto& device : devices) {
        output.push_back(device.judged);
    }
    return output;
}

// The broker's own entries in the data directory, which a store root there
// admits beside its PID file, its marker and the probe file.
std::vector<runtime::file_name>
data_directory_entries(const config::bootstrap_config& configuration) {
    std::vector<runtime::file_name> names;
    for (const auto name :
         {crash_report_directory_name,
          crash_loop_file_name,
          damage_marker_name,
          data_directory_probe_name}) {
        names.push_back(runtime::file_name::make(std::string{name}).value());
    }
    if (configuration.storage_strict_data_init) {
        names.push_back(
          runtime::file_name::make(std::string{data_directory_marker_name})
            .value());
    }
    return names;
}

runtime::file_path probe_path(const store_step_device& device) {
    return storage::local_child_path(
             device.root,
             runtime::file_name::make(
               std::string{storage::local_deployment_probe_name})
               .value())
      .value();
}

// One shard's walks of its own directory on every device during the store
// step: made on that shard before the first walk, let go of there by
// store_walks::close(). It holds of the shard's metadata budget what the
// step holds on shard 0 but the records it makes: its own state, the table of
// temporaries and one walk at a time.
struct store_shard_walk final {
    store_shard_walk(
      std::unique_ptr<storage::workload_budget> made,
      storage::workload_reservation own,
      storage::workload_reservation table,
      storage::fragment_table<storage::local_temporary> temporaries)
      : budget(std::move(made))
      , held(std::move(own))
      , kept_held(std::move(table))
      , kept(std::move(temporaries))
      , work(codec::limits::defaults(), abort) {}
    store_shard_walk(const store_shard_walk&) = delete;
    store_shard_walk& operator=(const store_shard_walk&) = delete;

    std::unique_ptr<storage::workload_budget> budget;
    storage::workload_reservation held, kept_held;
    storage::fragment_table<storage::local_temporary> kept;
    storage::local_temporary_sink sink{&kept};
    seastar::abort_source abort;
    codec::cooperative_work work;
    std::array<storage::local_shard_found, storage::maximum_local_devices>
      found{};
    std::uint32_t temporaries_removed{0}, temporaries_unremoved{0};
};

// What every shard's walk reads of shard 0's, and the table of walks in which
// each shard writes its own slot. Shard 0 changes none of it while a call runs.
struct store_walk_slots final {
    std::vector<std::unique_ptr<store_shard_walk>>* walks{nullptr};
    std::span<const storage::local_device_spec> specs;
    std::span<const storage::local_root_found> roots;
    std::bitset<storage::maximum_local_devices> existing;
    const storage_plan* plan{nullptr};
};

} // namespace
} // namespace kwaque::broker::detail

// The address of shard 0's table of walks, in which each shard writes its own
// slot, and views of what shard 0 holds still while the walks read it.
template<>
struct kwaque::runtime::enable_cross_shard_value<
  kwaque::broker::detail::store_walk_slots> : std::true_type {};

namespace kwaque::broker::detail {
namespace {

// The walks of every shard's directory for the store step's
// initialize_local_stores() (storage::local_shard_walks): shard 0's run with
// the step's own budget and work on shard 0, each other shard's on that
// shard, all at once, each taking the stop request.
class store_walks final {
public:
    store_walks(
      runtime::production::environment_owner& environments,
      const storage_plan& plan,
      seastar::abort_source& stop)
      : environments_(&environments)
      , plan_(&plan)
      , stop_(&stop)
      , walks_(
          std::make_unique<std::vector<std::unique_ptr<store_shard_walk>>>(
            seastar::this_smp_shard_count())) {}
    store_walks(store_walks&&) noexcept = default;
    store_walks& operator=(store_walks&&) = delete;
    store_walks(const store_walks&) = delete;
    store_walks& operator=(const store_walks&) = delete;
    ~store_walks() {
        KWAQUE_INVARIANT(
          invariant_id{"KQ-STORE-WALK-CLOSED"},
          !walks_
            || std::ranges::none_of(
              *walks_, [](const auto& walk) { return walk != nullptr; }),
          "a shard's store walk outlived its close");
    }

    seastar::future<runtime::result<void>> walk(
      runtime::production::environment::file_system_type& files,
      std::span<const storage::local_device_spec> specs,
      std::span<const storage::local_root_found> roots,
      std::span<storage::local_shard_found> found,
      storage::workload_budget& budget,
      storage::local_store_io_limits limits,
      codec::cooperative_work& work,
      storage::local_temporary_sink& sink) {
        for (const auto& spec : specs) {
            if (spec.identity.shard_count != walks_->size()) {
                co_return runtime::failure(
                  runtime::operation_error{
                    errc::invalid_argument, runtime::operation_kind::file});
            }
        }
        store_walk_slots slots{
          .walks = walks_.get(),
          .specs = specs,
          .roots = roots,
          .existing = {},
          .plan = plan_};
        // Every other shard makes its walk first, so that a stop reaches
        // each one that runs.
        const auto made = co_await environments_->invoke_on_all(
          make_walk, slots);
        for (const auto& one : made) {
            if (!one) co_return one;
        }
        stop_latch latch;
        latch.made = true;
        latch.watch(*stop_);
        auto forwarding = forward_stop(latch, *environments_, slots);
        std::exception_ptr thrown;
        std::optional<seastar::future<>> others;
        try {
            others.emplace(environments_->invoke_on_all(walk_own, slots));
            for (std::size_t i = 0; i != specs.size(); ++i) {
                if (roots[i].failure) continue;
                sink.device = static_cast<std::uint8_t>(i);
                co_await storage::inspect_local_shard(
                  files, specs[i], 0, budget, limits, work, found[i], &sink);
            }
        } catch (...) {
            thrown = std::current_exception();
        }
        if (others) {
            try {
                co_await std::move(*others);
            } catch (...) {
                if (!thrown) thrown = std::current_exception();
            }
        }
        latch.finish();
        co_await std::move(forwarding);
        if (thrown) std::rethrow_exception(thrown);
        // In shard order: a device's first failure is the lowest shard's.
        for (std::size_t shard = 1; shard < walks_->size(); ++shard) {
            const auto& walked = *(*walks_)[shard];
            for (std::size_t i = 0; i != specs.size(); ++i) {
                found[i].fold(walked.found[i]);
            }
            sink.beyond += walked.sink.beyond;
        }
        co_return runtime::result<void>{};
    }

    seastar::future<runtime::result<void>> remove(
      std::span<const storage::local_device_spec> specs,
      std::bitset<storage::maximum_local_devices> existing,
      storage::local_bootstrap_outcome& output) {
        const auto removed = co_await environments_->invoke_on_all(
          remove_own,
          store_walk_slots{
            .walks = walks_.get(),
            .specs = specs,
            .roots = {},
            .existing = existing,
            .plan = plan_});
        for (std::size_t shard = 1; shard < walks_->size(); ++shard) {
            const auto& walked = *(*walks_)[shard];
            output.temporaries_removed += walked.temporaries_removed;
            output.temporaries_unremoved += walked.temporaries_unremoved;
        }
        for (const auto& one : removed) {
            if (!one) co_return one;
        }
        co_return runtime::result<void>{};
    }

    seastar::future<> close() {
        co_await environments_->invoke_on_all(
          close_own, store_walk_slots{.walks = walks_.get()});
    }

private:
    static seastar::future<runtime::result<void>> make_walk(
      runtime::production::environment& environment, store_walk_slots slots) {
        const auto shard = seastar::this_shard_id();
        if (shard == 0) co_return runtime::result<void>{};
        auto budget = storage::cut_budget(
          environment.resource_manager().acquire_workload(
            resource::workload_class::metadata),
          slots.plan->limits.metadata);
        const auto& limits = slots.plan->configuration.metadata;
        auto own = budget->try_reserve(storage::local_walk_state_bytes(limits));
        if (!own) co_return runtime::failure(own.error());
        const auto charge
          = storage::fragment_table<storage::local_temporary>::charge(
            *budget, storage::maximum_start_temporaries);
        if (!charge) co_return runtime::failure(charge.error());
        auto table = budget->try_reserve(*charge);
        if (!table) co_return runtime::failure(table.error());
        try {
            (*slots.walks)[shard] = std::make_unique<store_shard_walk>(
              std::move(budget),
              std::move(*own),
              std::move(*table),
              storage::fragment_table<storage::local_temporary>::make(
                storage::maximum_start_temporaries));
        } catch (const std::bad_alloc&) {
            co_return runtime::failure(
              runtime::operation_error{
                errc::resource_exhausted, runtime::operation_kind::file});
        }
        co_return runtime::result<void>{};
    }
    static seastar::future<> walk_own(
      runtime::production::environment& environment, store_walk_slots slots) {
        const auto shard = seastar::this_shard_id();
        if (shard == 0) co_return;
        auto& mine = *(*slots.walks)[shard];
        for (std::size_t i = 0; i != slots.specs.size(); ++i) {
            if (slots.roots[i].failure) continue;
            mine.sink.device = static_cast<std::uint8_t>(i);
            co_await storage::inspect_local_shard(
              environment.file_system(),
              slots.specs[i],
              shard,
              *mine.budget,
              slots.plan->configuration.metadata,
              mine.work,
              mine.found[i],
              &mine.sink);
        }
    }
    static seastar::future<runtime::result<void>> remove_own(
      runtime::production::environment& environment, store_walk_slots slots) {
        const auto shard = seastar::this_shard_id();
        if (shard == 0) co_return runtime::result<void>{};
        auto& mine = *(*slots.walks)[shard];
        co_return co_await storage::detail::remove_local_temporaries(
          environment.file_system(),
          slots.specs,
          slots.existing,
          mine,
          mine.kept,
          mine.work);
    }
    static void
    close_own(runtime::production::environment&, store_walk_slots slots) {
        (*slots.walks)[seastar::this_shard_id()].reset();
    }
    static void
    abort_own(runtime::production::environment&, store_walk_slots slots) {
        if (const auto& mine = (*slots.walks)[seastar::this_shard_id()]) {
            mine->abort.request_abort();
        }
    }
    // Asks every shard's walk to end once a stop is requested before the
    // walks are done.
    static seastar::future<> forward_stop(
      stop_latch& latch,
      runtime::production::environment_owner& environments,
      store_walk_slots slots) {
        if (co_await latch.asked()) {
            co_await environments.invoke_on_all(abort_own, slots);
        }
    }

    runtime::production::environment_owner* environments_;
    const storage_plan* plan_;
    seastar::abort_source* stop_;
    // One slot a shard, each written on its own shard; on the heap, so that
    // moving the walks moves no slot.
    std::unique_ptr<std::vector<std::unique_ptr<store_shard_walk>>> walks_;
};

} // namespace

store_purpose application_state::purpose() const noexcept {
    return !mode_              ? store_purpose::start
           : mode_->add_device ? store_purpose::add_device
                               : store_purpose::initialize;
}

void application_state::resolve_storage_devices() {
    const auto& devices = configuration_->storage.devices;
    if (devices.empty()) {
        if (mode_) {
            throw configuration_error(
              "no storage device is configured: an operator command needs "
              "storage.devices");
        }
        return;
    }
    storage_roots_.clear();
    storage_roots_.reserve(devices.size());
    for (const auto& device : devices) {
        auto root = device_root(device.path);
        if (!root) {
            throw configuration_error(
              "a storage device path cannot be made absolute: "
              + device.path.native());
        }
        storage_roots_.push_back(std::move(*root));
    }
    if (const auto found = overlapping_roots(storage_roots_)) {
        throw configuration_error(
          devices[found->first].path.native() + " and "
          + devices[found->second].path.native()
          + ": one storage device's root is, or is inside, the other's: give "
            "each device a directory of its own");
    }
    if (mode_ && mode_->add_device) {
        const auto named = device_root(*mode_->add_device);
        const auto at = named ? std::ranges::find(storage_roots_, *named)
                              : storage_roots_.end();
        if (at == storage_roots_.end()) {
            throw configuration_error(
              "--add-device names no configured storage device: "
              + mode_->add_device->native());
        }
        added_device_ = static_cast<std::size_t>(at - storage_roots_.begin());
    }
}

seastar::future<> application_state::start_store() {
    stop_signal_->abort_source().check();
    if (configuration_->storage.devices.empty()) {
        log::broker().info("startup stage=store state=skipped devices=0");
        co_return;
    }
    co_await lifecycle_->start_step(
      "store",
      [this] { return open_store(); },
      [this] { return close_store(); });
    log::broker().info(
      "startup stage=store state=ready devices={}", store_devices_.size());
}

seastar::future<> application_state::close_store() {
    // The probe files go before the locks that cover them.
    for (const auto& path : kept_probes_) {
        try {
            co_await seastar::remove_file(path.value());
        } catch (...) {
            // Best effort: the next start's probe replaces it.
        }
    }
    kept_probes_.clear();
    // The data directory's PID lock it borrows is released after.
    storage_directories_.reset();
    store_devices_.clear();
    store_unread_.clear();
}

seastar::future<> application_state::open_store() {
    auto& abort = stop_signal_->abort_source();
    // What failed so far, judged before the next call is made on any device.
    const auto settle = [&](std::span<store_step_device> devices) {
        abort.check();
        settle_store(judge_store_failures(judged(devices), purpose()), devices);
    };
    auto devices = co_await find_store_devices();
    settle(devices);
    co_await lock_store_devices(devices);
    settle(devices);
    co_await probe_store_devices(devices);
    settle(devices);

    const auto budget = storage::cut_budget(
      environments_->local().resource_manager().acquire_workload(
        resource::workload_class::metadata),
      storage_plan_->limits.metadata);
    codec::cooperative_work work{codec::limits::defaults(), abort};
    co_await read_store_identities(devices, *budget, work);
    // A read a stop request ended is the request's, never a device's.
    abort.check();
    auto judgement = judge_found_store(
      judged(devices),
      seastar::this_smp_shard_count(),
      configuration_->storage.metadata_alignment_bytes,
      purpose(),
      mode_ ? mode_->cluster_id : std::nullopt,
      added_device_);
    settle_store(judgement, devices);
    co_await open_store_devices(devices, std::move(judgement), *budget, work);
    // The store is open: every lock file this start made stays, the data
    // directory's among them, so that a start can lock a device with no room
    // to make one again.
    storage_directories_->keep_files();
    pid_file_->keep();
}

// Each device's root as the host checks read it. Only an initialization makes
// a missing root, and only where no marker must show it is mounted.
seastar::future<std::vector<store_step_device>>
application_state::find_store_devices() {
    const auto& configured = configuration_->storage.devices;
    std::vector<store_step_device> devices;
    devices.reserve(configured.size());
    for (std::size_t index = 0; index < configured.size(); ++index) {
        auto& device = devices.emplace_back(store_step_device{
          .judged
          = {.path = configured[index].path, .role = device_role(configured[index].role), .mount_marker = configured[index].mount_marker, .found = std::nullopt},
          .root = storage_roots_.at(index),
          .segment_alignment
          = storage::storage_alignment::make(
              storage::minimum_device_segment_alignment_bytes)
              .value()});
        auto observed = device_roots_.at(index);
        if (
          !observed && observed.error() == std::errc::no_such_file_or_directory
          && mode_ && !device.judged.mount_marker) {
            // What fails here is the root's, as the host checks' read is.
            try {
                co_await make_directories(
                  std::filesystem::path{device.root.value()},
                  made_directories_);
                const auto status = co_await seastar::file_stat(
                  device.root.value(), seastar::follow_symlink::no);
                observed = device_root_identity{
                  .device = status.device_id, .inode = status.inode_number};
                log::broker().info(
                  "store device root created path={}", device.root.value());
            } catch (const std::system_error& error) {
                observed = std::unexpected(error.code());
            }
        }
        if (!observed) {
            device.failed(
              start_call::root,
              runtime::detail::map_file_operation_error(observed.error()));
            continue;
        }
        device.directory = {
          .device = observed->device, .inode = observed->inode};
        // Two paths of one directory, as a bind mount gives.
        for (std::size_t other = 0; other < index; ++other) {
            if (
              devices[other].usable()
              && devices[other].directory == device.directory) {
                throw configuration_error(
                  devices[other].judged.path.native() + " and "
                  + device.judged.path.native()
                  + " are one directory: give each storage device its own");
            }
        }
    }
    co_return devices;
}

seastar::future<>
application_state::lock_store_devices(std::span<store_step_device> devices) {
    std::vector<device_lock_spec> specs;
    std::vector<store_step_device*> locking;
    for (auto& device : devices) {
        if (!device.usable()) {
            continue;
        }
        std::optional<runtime::file_name> marker;
        if (device.judged.mount_marker) {
            // The configuration reader takes one file name alone.
            marker
              = runtime::file_name::make(*device.judged.mount_marker).value();
        }
        specs.push_back({device.root, device.directory, std::move(marker)});
        locking.push_back(&device);
    }
    const std::array<const pid_file*, 1> borrowed{pid_file_.get()};
    auto locks = co_await storage_directories::lock(
      specs, borrowed, &stop_signal_->abort_source());
    storage_directories_ = std::move(locks.held);
    for (std::size_t index = 0; index < locking.size(); ++index) {
        auto& device = *locking[index];
        if (const auto& failed = locks.failed[index]) {
            device.failed(failed->at, failed->error);
        } else if (const auto& unlocked = locks.unlocked[index]) {
            // A start uses a data device with no room for its lock's file
            // without it, as without its probe file: setting it aside would
            // leave its segments unread and so its space never freed. The
            // data directory's lock and the identity read next still refuse
            // another broker. The control device's space refuses the start,
            // and a command, which may write a device no identity guards yet,
            // is refused.
            if (
              device.judged.role != storage::local_device_role::data
              || purpose() != store_purpose::start) {
                device.failed(start_call::lock, *unlocked);
                continue;
            }
            log::broker().warn(
              "storage device used without its lock device={} path={} "
              "lock={}/{} cause={} ({}): free space or quota there; the next "
              "start locks it",
              &device - devices.data(),
              device.judged.path.native(),
              device.root.value(),
              storage::local_pid_file_name,
              device_words(
                runtime::file_detail(*unlocked)
                    == runtime::file_failure_detail::quota
                  ? device_event_reason::quota
                  : device_event_reason::space),
              error_text(*unlocked));
        }
    }
}

// The deployment probe on every device before any runtime file opens there. A
// broker keeps each probe file for the stall judge's idle probe, at the
// device's native write alignment; the step's rollback removes it.
seastar::future<>
application_state::probe_store_devices(std::span<store_step_device> devices) {
    const auto alignment = configuration_->storage.metadata_alignment_bytes;
    const bool keep = !mode_;
    std::vector<std::string> refusals;
    for (auto& device : devices) {
        if (!device.usable()) {
            continue;
        }
        const auto role = device.judged.role;
        const auto reading = co_await probe_deployment(
          device.root.value(),
          role != storage::local_device_role::wal_control,
          keep,
          "/",
          &stop_signal_->abort_source());
        if (reading.open_error != 0 && reading.open_error != EINVAL) {
            const auto error = runtime::detail::map_file_operation_error(
              {reading.open_error, std::generic_category()});
            // One with no room for the file is used without it, and said to be.
            if (!storage::refuses_space(error)) {
                device.failed(start_call::probe, error);
                continue;
            }
        }
        if (keep && reading.open_error == 0) {
            kept_probes_.push_back(probe_path(device));
            device.probe_block = byte_count{
              std::max<std::uint64_t>(4096, reading.native.write)};
        }
        const auto verdict = detail::judge_deployment(
          reading, configuration_->developer_mode);
        for (const auto& warning : verdict.warnings) {
            log::broker().warn("store deployment {}", warning);
        }
        refusals.insert(
          refusals.end(), verdict.refusals.begin(), verdict.refusals.end());
        if (verdict.segment_alignment) {
            device.segment_alignment = *verdict.segment_alignment;
        }
        // Writes below the direct I/O offset alignment fall back to buffered
        // I/O, so the WAL and control records need at least it.
        if (
          role != storage::local_device_role::data && reading.statx.reported
          && reading.statx.offset > alignment) {
            const auto refusal
              = device.judged.path.native()
                + ": direct I/O needs an offset alignment of "
                + std::to_string(reading.statx.offset)
                + " bytes and storage.metadata_alignment_bytes is "
                + std::to_string(alignment);
            if (configuration_->developer_mode) {
                log::broker().warn("store deployment {}", refusal);
            } else {
                refusals.push_back(refusal);
            }
        }
    }
    if (!refusals.empty()) {
        throw configuration_error(
          "the storage deployment is refused: " + joined(refusals));
    }
}

// Every identity as found. One missing from under its shards is a store's that
// lost it, where a start would take the device for a pristine one.
seastar::future<> application_state::read_store_identities(
  std::span<store_step_device> devices,
  storage::workload_budget& budget,
  codec::cooperative_work& work) {
    auto& files = environments_->local().file_system();
    for (auto& device : devices) {
        if (!device.usable()) {
            continue;
        }
        const auto paths = storage::local_paths::make(device.root).value();
        const auto identity = paths.store().value();
        auto read = co_await storage::find_local_identity(
          files,
          device.root,
          budget,
          storage_plan_->configuration.metadata,
          work);
        if (read && !*read && purpose() == store_purpose::start) {
            const auto shards = storage::local_child_path(
                                  device.root,
                                  runtime::file_name::make("shards").value())
                                  .value();
            const auto there = co_await files.exists(shards);
            if (!there) {
                device.failed(start_call::identity, there.error(), shards);
                continue;
            }
            if (*there) {
                device.failed(
                  start_call::identity,
                  runtime::operation_error{
                    errc::not_found, runtime::operation_kind::file},
                  identity);
                continue;
            }
        }
        if (!read) {
            device.failed(start_call::identity, read.error(), identity);
            continue;
        }
        device.judged.found = std::move(*read);
    }
}

// Opens or writes the store over the devices that are left. A start's data
// device that fails while its store is read is left out and the others are
// opened again: a call that fails over a device it was reading has written
// nothing (local_bootstrap_outcome::failed_on).
seastar::future<> application_state::open_store_devices(
  std::span<store_step_device> devices,
  store_judgement judgement,
  storage::workload_budget& budget,
  codec::cooperative_work& work) {
    auto& abort = stop_signal_->abort_source();
    auto& files = environments_->local().file_system();
    const auto shards = seastar::this_smp_shard_count();
    const bool start = purpose() == store_purpose::start;
    // The IDs: every one found is kept; an initialization mints the rest.
    if (!start) {
        auto entropy = runtime::production::identity_entropy::make();
        if (!entropy) {
            throw std::system_error(
              make_error_code(entropy.error().code()),
              "identities cannot be minted");
        }
        if (!judgement.cluster) {
            judgement.cluster = model::mint_object_id<model::cluster_id>(
              *entropy);
        }
        if (!judgement.broker) {
            judgement.broker = model::mint_object_id<model::broker_id>(
              *entropy);
        }
        for (auto& device : judgement.devices) {
            if (!device) {
                device = model::mint_object_id<storage::device_store_id>(
                  *entropy);
            }
        }
    }
    const auto spec_of = [&](std::size_t index) {
        const auto& device = devices[index];
        const auto owner = storage::local_store_context::make(
          *judgement.cluster,
          *judgement.broker,
          *judgement.devices[index],
          storage::local_store_shard);
        const auto aligned = storage::storage_alignment::make(
          byte_count{configuration_->storage.metadata_alignment_bytes});
        const auto refused = [&] {
            return configuration_error(
              device.judged.path.native()
              + ": its root, mount marker and metadata alignment cannot be a "
                "store's");
        };
        if (!owner || !aligned) {
            throw refused();
        }
        storage::local_device_spec spec{
          .root = device.root,
          .owner = *owner,
          .identity
          = {.layout_version = 1,
             .metadata_alignment = *aligned,
             .shard_count = shards,
             .role = device.judged.role},
          .directory = device.directory,
          .segment_alignment = device.segment_alignment,
          .mount_marker = {},
          .broker_entries = {}};
        if (device.judged.mount_marker) {
            spec.mount_marker
              = runtime::file_name::make(*device.judged.mount_marker).value();
        }
        const auto data_root = device_root(configuration_->data_directory);
        if (data_root && *data_root == device.root) {
            spec.broker_entries = data_directory_entries(*configuration_);
            // The device's own marker is admitted as its marker.
            if (spec.mount_marker) {
                std::erase(spec.broker_entries, *spec.mount_marker);
            }
        }
        if (!storage::validate_local_device_spec(spec)) {
            throw refused();
        }
        return spec;
    };

    std::vector<storage::device_store_id> adding;
    if (added_device_) {
        adding.push_back(*judgement.devices[*added_device_]);
    }
    const auto intent = start ? storage::local_store_intent::must_exist
                        : added_device_
                          ? storage::local_store_intent::add_devices
                          : storage::local_store_intent::create_or_resume;
    std::vector<storage::local_device_spec> specs;
    // The configured index of each.
    std::vector<std::size_t> opened;
    // Every shard walks its own directories, at once and before its engine
    // starts; the roots and the records are shard 0's.
    const auto run = [&](storage::local_store_intent with, bool remove) {
        return storage::initialize_local_stores(
          files,
          *storage_directories_,
          std::span<const storage::local_device_spec>{specs},
          {.intent = with, .added = adding, .remove_temporaries = remove},
          budget,
          storage_plan_->configuration.metadata,
          work,
          store_walks{*environments_, *storage_plan_, abort});
    };
    bool already = false;
    std::optional<storage::local_bootstrap_outcome> outcome;
    for (;;) {
        specs.clear();
        opened.clear();
        for (std::size_t index = 0; index < devices.size(); ++index) {
            if (devices[index].usable()) {
                specs.push_back(spec_of(index));
                opened.push_back(index);
            }
        }
        outcome.reset();
        if (purpose() == store_purpose::initialize) {
            if (judgement.published) {
                // A complete store that matches is left as it is.
                outcome.emplace(
                  co_await run(storage::local_store_intent::must_exist, false));
                already = !outcome->failure.failed();
                if (
                  !already && outcome->failure.error()
                  && outcome->failure.error()->code() == errc::not_found) {
                    outcome.reset();
                }
            }
            // Before an initialization writes anything: every shard of the
            // control device is at its first start.
            if (!outcome) {
                co_await check_wal_ceiling(devices, opened, specs, nullptr);
            }
        }
        if (!outcome) {
            outcome.emplace(co_await run(intent, true));
        }
        if (!outcome->failure.failed()) {
            break;
        }
        abort.check();
        if (outcome->failure.exception()) {
            std::rethrow_exception(outcome->failure.exception());
        }
        const auto failed = judge_opened_store(
          *outcome, judged(devices), opened, purpose(), added_device_);
        if (failed.proceeds()) {
            devices[opened[*outcome->failed_on]].failed(
              start_call::contents, *outcome->failure.error());
        }
        settle_store(failed, devices);
    }
    log::broker().info(
      "store opened temporaries_removed={} temporaries_left={}",
      outcome->temporaries_removed,
      outcome->temporaries_unremoved + outcome->temporaries_beyond);
    const auto control = static_cast<std::size_t>(
      std::ranges::find_if(specs, &storage::local_device_spec::controls)
      - specs.begin());
    headless_shards_ = outcome->reports[control].headless_controls;
    headless_held_ = outcome->reports[control].headless_held;
    store_was_made_ = already;
    // Before the first start fills the WAL of a shard with no WAL head yet.
    if (start) {
        co_await check_wal_ceiling(devices, opened, specs, &*outcome);
    }

    for (std::size_t at = 0; at < specs.size(); ++at) {
        const auto& device = devices[opened[at]];
        std::optional<storage::idle_probe_spec> probe;
        if (device.probe_block) {
            probe = storage::idle_probe_spec{
              probe_path(device), *device.probe_block};
        }
        store_devices_.push_back(
          {.spec = std::move(specs[at]),
           .configured = static_cast<std::uint32_t>(opened[at]),
           .probe = std::move(probe)});
    }
    for (std::size_t index = 0; index < devices.size(); ++index) {
        const auto& device = devices[index];
        if (!device.usable()) {
            store_unread_.push_back(
              {.index = static_cast<std::uint32_t>(index),
               .root = device.root,
               .device = judgement.devices[index],
               .why = device.judged.found.error()});
        }
    }
    // What a command did is said once the journals are made too.
    if (mode_) {
        mode_report_.push_back(
          "cluster " + identity_text(judgement.cluster->bytes()));
        mode_report_.push_back(
          "broker " + identity_text(judgement.broker->bytes()));
        for (const auto& device : store_devices_) {
            const auto id = device.spec.owner.device();
            mode_report_.push_back(
              "device " + identity_text(id.bytes()) + " "
              + device.spec.root.value());
        }
        mode_report_.push_back("shards " + std::to_string(shards));
    }
}

void application_state::settle_store(
  const store_judgement& judgement, std::span<store_step_device> devices) {
    for (const auto index : judgement.set_aside) {
        auto& device = devices[index];
        if (std::exchange(device.told, true)) {
            continue;
        }
        // What is still held there waits for the device, not for an end.
        stall_stamps_->set_aside(index);
        log_set_aside(
          static_cast<std::uint32_t>(index),
          device.judged.path.native(),
          device_event_reason_of(
            storage::device_verdict_of(device.judged.found.error()).cause),
          to_string(device.judged.at),
          std::nullopt);
    }
    const auto said = joined(judgement.reasons);
    switch (judgement.verdict.action) {
    case start_action::serve:
        return;
    case start_action::not_configured:
        throw configuration_error(said);
    case start_action::damage: {
        std::string where;
        if (judgement.device) {
            where = fmt::format(
              "device={} path={}",
              *judgement.device,
              devices[*judgement.device].judged.path.native());
        }
        if (judgement.file) {
            where += fmt::format(" file={}", judgement.file->value());
        }
        end_damaged(to_string(judgement.verdict.reason), where, said);
    }
    case start_action::end_device:
    case start_action::end_defect:
        // A command ends as a failure does: nothing restarts it, and it holds
        // nothing that a drain would touch.
        if (purpose() == store_purpose::start) {
            log::broker().error("store {}", said);
            fatal_report ending{
              .cause = judgement.verdict.action == start_action::end_defect
                         ? fatal_cause::defect
                         : end_cause(judgement.error),
              .reason = to_string(judgement.verdict.reason),
              .shard = seastar::this_shard_id(),
              .error = judgement.error};
            if (judgement.device) {
                ending.device = static_cast<std::uint32_t>(*judgement.device);
            }
            if (judgement.verdict.reason == start_reason::descriptors) {
                ending.open_files = read_open_file_limits();
            }
            fatal_action_->end(ending);
        }
        throw std::runtime_error(said);
    case start_action::failed:
        throw std::runtime_error(said);
    }
}

void application_state::end_damaged(
  std::string_view what, std::string_view where, std::string_view error) {
    // The stall judge's step made the fatal action before any step that reads
    // a store.
    const auto marker = fatal_action_->mark_damage(what, where, error);
    if (marker.failed != damage_marker_step::none) {
        log::broker().error(
          "damage marker not written step={} errno={}",
          to_string(marker.failed),
          marker.error);
    }
    throw store_damaged(
      fmt::format("the store is damaged: {}: {}", where, error));
}

seastar::future<> application_state::check_wal_ceiling(
  std::span<store_step_device> devices,
  std::span<const std::size_t> opened,
  std::span<const storage::local_device_spec> specs,
  const storage::local_bootstrap_outcome* found) {
    // One device holds every shard's WAL, control record and metadata journal
    // (validate_local_device_set()).
    const auto control = static_cast<std::size_t>(
      std::ranges::find_if(specs, &storage::local_device_spec::controls)
      - specs.begin());
    auto& device = devices[opened[control]];
    if (found == nullptr) {
        headless_shards_ = seastar::this_smp_shard_count();
        headless_held_ = {};
    }
    // A start makes no journal: one that is missing refuses it.
    const unmade_journals missing{
      .shards = found == nullptr ? headless_shards_ : 0, .held = {}};
    if (headless_shards_ == 0) {
        co_return;
    }
    // Read once: the first start's fill is what changes it next.
    const auto read = co_await environments_->local().file_system().space(
      device.root);
    if (!read) {
        device.failed(start_call::contents, read.error());
        settle_store(judge_store_failures(judged(devices), purpose()), devices);
        // The device holds the control records, which no start goes on
        // without, so the judgement ended the start; nothing reads past a
        // failed read whatever it said.
        throw std::system_error(
          make_error_code(read.error().code()),
          "the control device's free space cannot be read");
    }
    require_first_start_room(
      device.judged.path.native(),
      *read,
      specs[control].identity.metadata_alignment,
      missing);
    journals_have_room_ = missing.shards != 0;
}

seastar::future<>
application_state::check_journal_room(const unmade_journals& missing) {
    if (journals_have_room_) {
        co_return;
    }
    const auto& control = *std::ranges::find_if(
      store_devices_,
      [](const opened_store_device& device) { return device.spec.controls(); });
    const auto read = co_await environments_->local().file_system().space(
      control.spec.root);
    if (!read) {
        throw std::system_error(
          make_error_code(read.error().code()),
          "the control device's free space cannot be read");
    }
    require_first_start_room(
      std::string{control.spec.root.value()},
      *read,
      control.spec.identity.metadata_alignment,
      missing);
}

void application_state::require_first_start_room(
  const std::string& path,
  const runtime::file_system_space& space,
  storage::storage_alignment alignment,
  const unmade_journals& missing) const {
    const auto& config = storage_plan_->configuration;
    const auto reserve = storage::control_reserve_bytes(
      config.checkpoint, alignment, config.wal.alignment, config.policy);
    if (!reserve) {
        throw std::system_error(
          make_error_code(reserve.error().code()),
          "the control reserve cannot be sized");
    }
    const auto& journal = storage_plan_->journal;
    const byte_count journals{
      std::uint64_t{missing.shards} * journal.files
      * journal.file_bytes.value()};
    const byte_count held{headless_held_.value() + missing.held.value()};
    const auto ceiling = first_start_ceiling(
      headless_shards_,
      config.wal,
      *reserve,
      space.capacity(),
      space.available(),
      held,
      journals);
    log::broker().info(
      "store wal ceiling device={} shards={} journals={} needed_bytes={} "
      "available_bytes={} held_bytes={}",
      path,
      headless_shards_,
      missing.shards,
      ceiling.needed.value(),
      space.available().value(),
      held.value());
    if (ceiling.fits) {
        return;
    }
    const bool making = missing.shards != 0;
    throw configuration_error(
      fmt::format(
        "the control device is too small for the store: {}: the WAL's files "
        "and control reserves of {} shards{} need {} bytes with the space kept "
        "free, and {} bytes are available beside the {} their files already "
        "hold; lower storage.wal_file_bytes or storage.wal_retained_files{}, "
        "or free space",
        path,
        headless_shards_,
        making ? fmt::format(" and the metadata journals of {}", missing.shards)
               : std::string{},
        ceiling.needed.value(),
        space.available().value(),
        held.value(),
        making ? ", metadata.journal_file_bytes or "
                 "metadata.journal_retained_files"
               : ""));
}

} // namespace kwaque::broker::detail
