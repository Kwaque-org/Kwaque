#pragma once

#include "src/base/units.h"
#include "src/storage/device_latch.h"
#include "src/storage/fragment_table.h"
#include "src/storage/local_publication.h"
#include "src/storage/local_store_inspection.h"
#include "src/storage/workload_budget.h"

#include <algorithm>
#include <array>
#include <bitset>
#include <concepts>
#include <exception>
#include <optional>
#include <span>

namespace kwaque::storage {
namespace detail {
// The handles a confirmation holds: the file's and its parent directory's.
inline constexpr std::uint32_t confirmation_handles = 2;
// What confirm_local_metadata() holds of `budget` while its outcome lives:
// the execution reserve of its barrier, with its handles.
[[nodiscard]] inline runtime::result<workload_charge>
confirm_local_metadata_charge(
  const workload_budget& budget, const local_store_io_limits& limits) {
    return reservation_units(
      budget, limits.execution_bytes, confirmation_handles);
}
// Called only after independent metadata validation, under the same exclusive
// namespace owner. A failed barrier is never retried on an existing owner.
template<runtime::file_system_backend Backend>
seastar::future<local_publication_outcome> confirm_local_metadata(
  Backend& files,
  const local_device_spec& spec,
  const runtime::file_path& path,
  byte_count validated_size,
  workload_budget& budget,
  local_store_io_limits limits,
  codec::cooperative_work& work) {
    local_publication_outcome output;
    auto reservation = budget.try_reserve(limits.execution_bytes);
    if (!reservation) {
        output.failure.observe(reservation);
        co_return output;
    }
    if (
      auto handles = reservation->try_acquire_handles(confirmation_handles);
      !handles) {
        output.failure.observe(handles);
        co_return output;
    }
    output = local_publication_outcome{std::move(*reservation)};
    auto inspected = co_await inspect_local_path(
      files, spec.root, path, runtime::file_kind::regular, work);
    if (!inspected) {
        output.failure.observe(inspected);
        co_return output;
    }
    std::optional<typename Backend::directory_cursor_type> parent;
    std::optional<runtime::file> file;
    std::optional<runtime::file::metadata_reservation> barrier;
    try {
        do {
            const auto split = path.value().rfind('/');
            auto directory = runtime::file_path::make(
              split == 0 ? "/" : path.value().substr(0, split));
            if (!directory) {
                output.failure.observe(directory);
                break;
            }
            auto opened = co_await files.open_directory(*directory);
            if (!opened) {
                output.failure.observe(opened);
                break;
            }
            parent.emplace(std::move(*opened));
            output.stage = local_publication_stage::parent_open;
            auto opened_file = co_await files.open(
              path, {.access = runtime::file_access::read_write});
            if (!opened_file) {
                output.failure.observe(opened_file);
                break;
            }
            file.emplace(std::move(*opened_file));
            auto size = co_await file->size();
            if (!size) {
                output.failure.observe(size);
                break;
            }
            if (*size != validated_size.value()) {
                output.failure.observe(path_error(errc::wrong_context));
                break;
            }
            auto unit = file->try_reserve_metadata();
            if (!unit) {
                output.failure.observe(unit);
                break;
            }
            barrier.emplace(std::move(*unit));
            auto synced = co_await file->flush(*barrier);
            if (!synced) {
                output.failure.observe(synced);
                break;
            }
            output.stage = local_publication_stage::file_synced;
            barrier.reset();
            auto closed = co_await file->close();
            file.reset();
            if (!closed) {
                output.failure.observe(closed);
                break;
            }
            output.stage = local_publication_stage::file_closed;
            synced = co_await parent->sync();
            if (!synced) {
                output.failure.observe(synced);
                break;
            }
            output.stage = local_publication_stage::directory_synced;
            output.disposition = local_publication_disposition::durable;
        } while (false);
    } catch (...) {
        output.failure.observe(std::current_exception());
    }
    barrier.reset();
    if (file) {
        try {
            output.failure.observe(co_await file->close());
        } catch (...) {
            output.failure.observe(std::current_exception());
        }
    }
    if (parent) {
        try {
            output.failure.observe(co_await parent->close());
        } catch (...) {
            output.failure.observe(std::current_exception());
        }
    }
    co_return output;
}

// A directory made under `parent` when none is there, and `parent` synced. Its
// making and the sync are write-side steps kept in `latch`; its reads are not.
template<runtime::file_system_backend Backend>
seastar::future<runtime::result<void>> ensure_local_directory(
  Backend& files,
  const local_device_spec& spec,
  const runtime::file_path& parent,
  const runtime::file_name& name,
  codec::cooperative_work& work,
  const device_latch_ptr& latch) {
    auto checked = co_await inspect_local_path(
      files, spec.root, parent, runtime::file_kind::directory, work);
    if (!checked) co_return checked;
    auto path = local_child_path(parent, name);
    if (!path) co_return runtime::failure(path.error());
    auto opened = co_await files.open_directory(parent);
    if (!opened) co_return runtime::failure(opened.error());
    auto directory = std::move(*opened);
    runtime::first_failure failed;
    try {
        auto status = co_await files.stat(*path);
        if (!status) {
            if (status.error().code() != errc::not_found)
                failed.observe(status);
            else {
                auto ready = work.poll();
                if (!ready)
                    failed.observe(path_error(ready.error().code()));
                else
                    failed.observe(
                      latched(latch, co_await files.create_directories(*path)));
            }
        } else if (status->kind != runtime::file_kind::directory)
            failed.observe(path_error(errc::wrong_context));
        if (!failed.failed())
            failed.observe(latched(latch, co_await directory.sync()));
    } catch (...) {
        failed.observe(std::current_exception());
    }
    try {
        failed.observe(co_await directory.close());
    } catch (...) {
        failed.observe(std::current_exception());
    }
    co_return failed.outcome();
}

template<runtime::file_system_backend Backend>
seastar::future<local_publication_outcome> publish_initial_metadata(
  Backend& files,
  const local_device_spec& spec,
  local_metadata_header header,
  const local_metadata_payload& payload,
  const runtime::file_path& path,
  workload_budget& budget,
  local_store_io_limits limits,
  codec::cooperative_work& work) {
    local_publication_outcome output;
    auto reservation = budget.try_reserve(
      byte_count{
        limits.operation_bytes.value() + limits.execution_bytes.value()});
    if (!reservation) {
        output.failure.observe(reservation);
        co_return output;
    }
    auto encoded = co_await encode_local_metadata(
      {header, spec.identity.metadata_alignment},
      payload,
      work,
      limits.operation_bytes,
      limits.charge);
    if (!encoded) {
        output.failure.observe(path_error(encoded.error().code()));
        co_return output;
    }
    const auto split = path.value().rfind('/');
    auto parent = runtime::file_path::make(
      split == 0 ? "/" : path.value().substr(0, split));
    auto name = runtime::file_name::make(path.value().substr(split + 1));
    if (!parent || !name) {
        output.failure.observe(path_error(errc::invalid_argument));
        co_return output;
    }
    local_file_publisher<Backend> publisher{
      files,
      budget,
      {header.owner(),
       spec.root,
       *parent,
       *name,
       runtime::file_rename_policy::no_replace,
       {}}};
    try {
        output = co_await publisher.publish(
          {header.owner(), header.generation(), {}},
          std::move(encoded->bytes),
          work);
    } catch (...) {
        output.failure.observe(std::current_exception());
    }
    try {
        output.failure.observe(co_await publisher.close());
    } catch (...) {
        output.failure.observe(std::current_exception());
    }
    co_return output;
}
// Unlinks each temporary in `kept` on a device `existing` names, whose store
// exists, with no directory sync, counting into `output` those unlinked and
// those not.
template<runtime::file_system_backend Backend, typename Outcome>
seastar::future<runtime::result<void>> remove_local_temporaries(
  Backend& files,
  std::span<const local_device_spec> specs,
  std::bitset<maximum_local_devices> existing,
  Outcome& output,
  const fragment_table<local_temporary>& kept,
  codec::cooperative_work& work) {
    for (const auto& temporary : kept) {
        if (auto ready = co_await path_checkpoint(work); !ready)
            co_return ready;
        if (
          temporary.device >= specs.size() || !existing.test(temporary.device))
            continue;
        bool gone = false;
        if (const auto paths = local_paths::make(specs[temporary.device].root))
            if (auto path = local_temporary_path(*paths, temporary)) {
                try {
                    gone = (co_await files.remove_file(std::move(*path)))
                             .has_value();
                } catch (...) {
                    static_cast<void>(recognized_or_rethrown());
                }
            }
        ++(gone ? output.temporaries_removed : output.temporaries_unremoved);
    }
    co_return runtime::result<void>{};
}
} // namespace detail

enum class local_bootstrap_stage : std::uint8_t {
    uninspected,
    classified,
    identity,
    complete
};
struct local_bootstrap_outcome final {
    std::array<local_store_report, maximum_local_devices> reports{};
    std::array<local_bootstrap_stage, maximum_local_devices> stages{};
    std::size_t inspected{0};
    // The device the call was on when it failed, where one device failed it.
    // Nothing was written on any device while `mutation_attempted` is false
    // but the removal of the temporaries counted below.
    std::optional<std::size_t> failed_on;
    bool mutation_attempted{false};
    // Temporaries of interrupted publications: unlinked, failed to unlink, and
    // beyond what one start keeps; the last two are left for the next start.
    std::uint32_t temporaries_removed{0}, temporaries_unremoved{0},
      temporaries_beyond{0};
    runtime::first_failure failure;
    std::optional<local_publication_outcome> last_publication;
};

// What initialize_local_stores() holds for its own state under `limits`,
// beside its table of temporaries and one walk: the execution reserve and
// 32 KiB. Each other shard whose walks it runs (local_shard_walks) holds the
// same there.
[[nodiscard]] inline byte_count
local_walk_state_bytes(const local_store_io_limits& limits) noexcept {
    return byte_count{limits.execution_bytes.value() + 32_KiB};
}

// The most initialize_local_stores() holds of `budget` at once under `limits`:
// its own state and the table of the temporaries it keeps, beside one walk of
// a store; or, as it makes one, beside the outcome of the last record it made
// or confirmed and what the next takes: its read, held until it is confirmed,
// or its encoding until it is published. Each other shard whose walks the call
// runs there (local_shard_walks) holds no more: its own state, a table and one
// walk.
[[nodiscard]] inline runtime::result<workload_charge> local_bootstrap_charge(
  const workload_budget& budget, const local_store_io_limits& limits) {
    const auto kept = fragment_table<local_temporary>::charge(
      budget, maximum_start_temporaries);
    if (!kept) return runtime::failure(kept.error());
    const auto own = reservation_units(
      budget, local_walk_state_bytes(limits), 1);
    const auto table = reservation_units(budget, *kept);
    const auto inspection = local_inspection_charge(budget, limits);
    const auto read = local_metadata_read_charge(budget, limits);
    const auto confirmed = detail::confirm_local_metadata_charge(
      budget, limits);
    const auto encoded = reservation_units(
      budget,
      byte_count{
        limits.operation_bytes.value() + limits.execution_bytes.value()});
    const auto published = local_publish_charge(budget, limits.operation_bytes);
    const auto outcome = local_publication_held(budget, limits.operation_bytes);
    for (const auto* part :
         {&own,
          &table,
          &inspection,
          &read,
          &confirmed,
          &encoded,
          &published,
          &outcome})
        if (!*part) return runtime::failure(part->error());
    return *own + *table
           + either(
             {*inspection,
              either({*outcome, *confirmed})
                + either({*read + *confirmed, *encoded + *published})});
}

// What walks each shard's directory for initialize_local_stores(), once every
// root is walked. walk() walks shards/<n> for every shard n on each device i
// of `specs` whose root's walk, roots[i], did not fail, and folds into found[i]
// what each walk found, in shard order; shard 0's walks run on the calling
// shard with `budget`, `work` and `sink`, which keeps their temporaries with
// the roots'. Each walk's own failure is its device's, in found[i]; walk()
// fails with a failure of the call itself. remove() unlinks the temporaries the
// other shards' walks kept, on the devices `existing` names, counting into the
// outcome; close() lets go of what they kept, and is called once the call
// ends.
template<typename Walks, typename Backend>
concept local_shard_walks = requires(
  Walks& walks,
  Backend& files,
  std::span<const local_device_spec> specs,
  std::span<const local_root_found> roots,
  std::span<local_shard_found> found,
  workload_budget& budget,
  local_store_io_limits limits,
  codec::cooperative_work& work,
  local_temporary_sink& sink,
  std::bitset<maximum_local_devices> existing,
  local_bootstrap_outcome& output) {
    {
        walks.walk(files, specs, roots, found, budget, limits, work, sink)
    } -> std::same_as<seastar::future<runtime::result<void>>>;
    {
        walks.remove(specs, existing, output)
    } -> std::same_as<seastar::future<runtime::result<void>>>;
    { walks.close() } -> std::same_as<seastar::future<>>;
};

namespace detail {
// Unlinks what every walk kept on the devices whose store exists, after the
// intent is accepted; its failure kept in `output`: false when one failed.
template<runtime::file_system_backend Backend, typename Walks>
seastar::future<bool> removed_local_temporaries(
  Backend& files,
  std::span<const local_device_spec> specs,
  local_bootstrap_outcome& output,
  const fragment_table<local_temporary>& kept,
  Walks& walks,
  codec::cooperative_work& work) {
    std::bitset<maximum_local_devices> existing;
    for (std::size_t i = 0; i != output.inspected; ++i)
        existing[i] = output.reports[i].state == local_store_state::existing;
    auto removed = co_await remove_local_temporaries(
      files, specs, existing, output, kept, work);
    if (removed) removed = co_await walks.remove(specs, existing, output);
    if (!removed) {
        output.failure.observe(removed);
        co_return false;
    }
    co_return true;
}

template<
  runtime::file_system_backend Backend,
  local_directory_owner Owner,
  typename Walks>
seastar::future<local_bootstrap_outcome> initialize_walked(
  Backend& files,
  Owner& owner,
  std::span<const local_device_spec> specs,
  local_store_open_options options,
  workload_budget& budget,
  local_store_io_limits limits,
  codec::cooperative_work& work,
  Walks& walks) {
    local_bootstrap_outcome output;
    if (auto valid = validate_local_device_set(specs); !valid) {
        output.failure.observe(valid);
        co_return output;
    }
    if (auto valid = limits.validate(); !valid) {
        output.failure.observe(valid);
        co_return output;
    }
    auto reservation = budget.try_reserve(local_walk_state_bytes(limits));
    if (!reservation) {
        output.failure.observe(reservation);
        co_return output;
    }
    try {
        // No storage mutation until every configured owner and namespace
        // passes.
        for (std::size_t i = 0; i < specs.size(); ++i) {
            auto owned = co_await owner.validate(specs[i]);
            if (!owned) {
                output.failed_on = i;
                output.failure.observe(owned);
                co_return output;
            }
        }
        const bool adding = options.intent == local_store_intent::add_devices;
        const auto named = [&options](const local_device_spec& spec) {
            return std::find(
                     options.added.begin(),
                     options.added.end(),
                     spec.owner.device())
                   != options.added.end();
        };
        if (adding)
            for (const auto& added : options.added)
                if (
                  std::none_of(
                    specs.begin(), specs.end(), [&added](const auto& spec) {
                        return !spec.controls() && spec.owner.device() == added;
                    })) {
                    output.failure.observe(
                      detail::path_error(errc::invalid_argument));
                    co_return output;
                }
        // The temporaries the inspection keeps, in a table charged at its
        // most before the first device is inspected.
        std::optional<workload_reservation> kept_held;
        fragment_table<local_temporary> kept;
        {
            const auto charge = fragment_table<local_temporary>::charge(
              budget, maximum_start_temporaries);
            if (!charge) {
                output.failure.observe(charge);
                co_return output;
            }
            auto held = budget.try_reserve(*charge);
            if (!held) {
                output.failure.observe(held);
                co_return output;
            }
            kept_held.emplace(std::move(*held));
            try {
                kept = fragment_table<local_temporary>::make(
                  maximum_start_temporaries);
            } catch (const std::bad_alloc&) {
                output.failure.observe(
                  detail::path_error(errc::resource_exhausted));
                co_return output;
            }
        }
        local_temporary_sink sink{&kept};
        // Every root first, in the configured order, up to the first whose
        // walk ends the call: refused, thrown, or failed for anything but a
        // store found incomplete. A walk of each store in turn ended there, so
        // no shard's directory is walked from that device on.
        std::array<local_root_found, maximum_local_devices> roots;
        std::array<local_shard_found, maximum_local_devices> found;
        std::optional<runtime::operation_error> refused;
        std::exception_ptr thrown;
        std::size_t walked = 0;
        for (; walked < specs.size(); ++walked) {
            sink.device = static_cast<std::uint8_t>(walked);
            try {
                auto root = co_await inspect_local_root(
                  files,
                  owner,
                  specs[walked],
                  budget,
                  limits,
                  work,
                  roots[walked],
                  &sink);
                if (!root) {
                    refused = root.error();
                    break;
                }
            } catch (...) {
                thrown = std::current_exception();
                break;
            }
            if (roots[walked].failure) {
                const auto alone = local_store_found(
                  specs[walked], roots[walked], {});
                if (!alone || alone->state != local_store_state::incomplete)
                    break;
            }
        }
        if (
          auto shards = co_await walks.walk(
            files,
            specs.first(walked),
            std::span<const local_root_found>{roots}.first(walked),
            std::span<local_shard_found>{found}.first(walked),
            budget,
            limits,
            work,
            sink);
          !shards) {
            output.failure.observe(shards);
            co_return output;
        }
        bool all_existing = true, compatible = true;
        bool extended = false, addable = true;
        for (std::size_t i = 0; i < specs.size() && i <= walked; ++i) {
            if (i == walked) {
                if (thrown) std::rethrow_exception(thrown);
                if (refused) {
                    output.failed_on = i;
                    output.failure.observe(*refused);
                    co_return output;
                }
            }
            auto report = local_store_found(specs[i], roots[i], found[i]);
            if (!report) {
                output.failed_on = i;
                output.failure.observe(report);
                co_return output;
            }
            output.reports[i] = *report;
            ++output.inspected;
            output.stages[i] = local_bootstrap_stage::classified;
            const bool exists = report->state == local_store_state::existing;
            all_existing = all_existing && exists;
            compatible = compatible && report->bootstrap_compatible;
            extended = extended || (exists && specs[i].controls());
            // A device that holds nothing and is not named as added is one
            // the store had and lost.
            addable
              = addable
                && (exists || (!specs[i].controls() && report->bootstrap_compatible && named(specs[i])));
            if (
              report->state == local_store_state::unsupported
              || report->state == local_store_state::corrupt) {
                output.failed_on = i;
                output.failure.observe(report->reason.value_or(
                  detail::path_error(errc::malformed_data)));
                co_return output;
            }
        }
        output.temporaries_beyond = sink.beyond;
        // Nothing is removed before the intent is accepted: a refused call
        // writes nothing.
        if (adding) {
            if (!extended || !addable) {
                output.failure.observe(
                  detail::path_error(
                    extended ? errc::wrong_context : errc::not_found));
                co_return output;
            }
            if (
              options.remove_temporaries
              && !co_await removed_local_temporaries(
                files, specs, output, kept, walks, work))
                co_return output;
            if (all_existing) {
                for (std::size_t i = 0; i < specs.size(); ++i)
                    output.stages[i] = local_bootstrap_stage::complete;
                co_return output;
            }
        } else if (
          options.intent != local_store_intent::create_or_resume
          || !compatible) {
            if (!all_existing) {
                output.failure.observe(detail::path_error(errc::not_found));
                co_return output;
            }
            if (
              options.remove_temporaries
              && !co_await removed_local_temporaries(
                files, specs, output, kept, walks, work))
                co_return output;
            for (std::size_t i = 0; i < specs.size(); ++i)
                output.stages[i] = local_bootstrap_stage::complete;
            co_return output;
        } else if (
          options.remove_temporaries
          && !co_await removed_local_temporaries(
            files, specs, output, kept, walks, work)) {
            co_return output;
        }
        // One startup-held namespace handle covers each joined directory step;
        // record publication/confirmation admits its own two-handle owners.
        if (auto handle = reservation->try_acquire_handles(1); !handle) {
            output.failure.observe(handle);
            co_return output;
        }
        for (std::size_t i = 0; i < specs.size(); ++i) {
            const auto& spec = specs[i];
            // What is the store's already is left as it is.
            if (
              adding
              && output.reports[i].state == local_store_state::existing) {
                output.stages[i] = local_bootstrap_stage::complete;
                continue;
            }
            // What fails from here is this device's, until it is made.
            output.failed_on = i;
            auto owned = co_await owner.validate(spec);
            if (!owned) {
                output.failure.observe(owned);
                co_return output;
            }
            auto paths = local_paths::make(spec.root).value();
            auto marker = paths.store();
            if (!marker) {
                output.failure.observe(marker);
                co_return output;
            }
            {
                auto existing = co_await load_local_identity(
                  files, spec, *marker, budget, limits, work);
                if (existing) {
                    if (
                      std::get<local_store_identity>(existing->value.payload())
                      != spec.identity) {
                        output.failure.observe(
                          detail::path_error(errc::wrong_context));
                        co_return output;
                    }
                    output.last_publication.emplace(
                      co_await detail::confirm_local_metadata(
                        files,
                        spec,
                        *marker,
                        existing->value.encoded_bytes(),
                        budget,
                        limits,
                        work));
                } else if (existing.error().code() == errc::not_found) {
                    const auto header
                      = local_metadata_header::make(
                          local_metadata_kind::store_identity,
                          spec.owner,
                          local_publication_generation::make(1).value())
                          .value();
                    const local_metadata_payload payload{spec.identity};
                    output.mutation_attempted = true;
                    output.last_publication.emplace(
                      co_await detail::publish_initial_metadata(
                        files,
                        spec,
                        header,
                        payload,
                        *marker,
                        budget,
                        limits,
                        work));
                } else {
                    output.failure.observe(existing);
                    co_return output;
                }
                if (output.last_publication->failure.failed()) {
                    output.failure = output.last_publication->failure;
                    co_return output;
                }
            }
            output.stages[i] = local_bootstrap_stage::identity;
            auto shards = local_child_path(
                            spec.root,
                            runtime::file_name::make("shards").value())
                            .value();
            output.mutation_attempted = true;
            // The bootstrap runs before any shard's owners: no latch is made
            // yet, so what fails fails the bootstrap.
            auto created = co_await detail::ensure_local_directory(
              files,
              spec,
              spec.root,
              runtime::file_name::make("shards").value(),
              work,
              {});
            if (!created) {
                output.failure.observe(created);
                co_return output;
            }
            for (std::uint32_t shard = 0; shard < spec.identity.shard_count;
                 ++shard) {
                auto control = paths.control(shard);
                if (!control) {
                    output.failure.observe(control);
                    co_return output;
                }
                const auto split = control->value().rfind('/');
                const auto directory = runtime::file_path::make(
                                         control->value().substr(0, split))
                                         .value();
                const auto name = runtime::file_name::make(
                                    directory.value().substr(
                                      directory.value().rfind('/') + 1))
                                    .value();
                created = co_await detail::ensure_local_directory(
                  files, spec, shards, name, work, {});
                if (!created) {
                    output.failure.observe(created);
                    co_return output;
                }
                if (spec.stores_data()) {
                    created = co_await detail::ensure_local_directory(
                      files,
                      spec,
                      directory,
                      runtime::file_name::make("segments").value(),
                      work,
                      {});
                    if (!created) {
                        output.failure.observe(created);
                        co_return output;
                    }
                }
                if (spec.controls()) {
                    for (const std::string_view leaf :
                         {std::string_view{"wal"},
                          std::string_view{"checkpoints"},
                          std::string_view{"decisions"},
                          std::string_view{"deletions"},
                          local_journal_directory}) {
                        created = co_await detail::ensure_local_directory(
                          files,
                          spec,
                          directory,
                          runtime::file_name::make(leaf).value(),
                          work,
                          {});
                        if (!created) {
                            output.failure.observe(created);
                            co_return output;
                        }
                    }
                    auto checkpoints
                      = local_child_path(
                          directory,
                          runtime::file_name::make("checkpoints").value())
                          .value();
                    created = co_await detail::ensure_local_directory(
                      files,
                      spec,
                      checkpoints,
                      runtime::file_name::make("evidence").value(),
                      work,
                      {});
                    if (!created) {
                        output.failure.observe(created);
                        co_return output;
                    }
                    auto existing = co_await load_local_control(
                      files, spec, shard, *control, budget, limits, work);
                    if (existing) {
                        if (!detail::initial_control(*existing)) {
                            output.failure.observe(
                              detail::path_error(errc::wrong_context));
                            co_return output;
                        }
                        output.last_publication.emplace(
                          co_await detail::confirm_local_metadata(
                            files,
                            spec,
                            *control,
                            existing->value.encoded_bytes(),
                            budget,
                            limits,
                            work));
                    } else if (existing.error().code() == errc::not_found) {
                        const auto header
                          = local_metadata_header::make(
                              local_metadata_kind::shard_control,
                              spec.shard_owner(shard).value(),
                              local_publication_generation::make(1).value())
                              .value();
                        const local_metadata_payload payload{
                          local_shard_control{
                            local_wal_high{},
                            local_object_high{},
                            local_decision_high{},
                            local_deletion_high{},
                            {},
                            {}}};
                        output.last_publication.emplace(
                          co_await detail::publish_initial_metadata(
                            files,
                            spec,
                            header,
                            payload,
                            *control,
                            budget,
                            limits,
                            work));
                    } else {
                        output.failure.observe(existing);
                        co_return output;
                    }
                    if (output.last_publication->failure.failed()) {
                        output.failure = output.last_publication->failure;
                        co_return output;
                    }
                }
            }
            output.stages[i] = local_bootstrap_stage::complete;
            output.failed_on.reset();
        }
    } catch (...) {
        output.failure.observe(std::current_exception());
    }
    co_return output;
}
} // namespace detail

// All specs and the ownership provider outlive this joined operation. This
// never creates/replaces a root, resets counters, or activates a WAL; creation
// is limited to a fully matching zero-state bootstrap prefix across the device
// set. Any failure requires a fresh startup attempt.
//
// Every device's root is walked first, here, then every shard's directory on
// them through `walks`, each shard's beside the others'.
//
// Temporaries of interrupted publications on devices whose store exists are
// unlinked before anything a start publishes, with no directory sync, up to
// maximum_start_temporaries in each table that keeps them: the call's, and
// each other shard's whose walks run there; the rest go at the next start. A
// WAL file's and those on a device whose store is not yet made are kept.
//
// add_devices extends the store with named, empty data devices: with no store
// it is refused not_found; with a device neither the store's nor empty, or
// empty and not named, wrong_context; with a name that is no configured data
// device, invalid_argument.
template<
  runtime::file_system_backend Backend,
  local_directory_owner Owner,
  typename Walks>
requires local_shard_walks<Walks, Backend>
seastar::future<local_bootstrap_outcome> initialize_local_stores(
  Backend& files,
  Owner& owner,
  std::span<const local_device_spec> specs,
  local_store_open_options options,
  workload_budget& budget,
  local_store_io_limits limits,
  codec::cooperative_work& work,
  Walks walks) {
    local_bootstrap_outcome output;
    try {
        output = co_await detail::initialize_walked(
          files, owner, specs, options, budget, limits, work, walks);
    } catch (...) {
        output.failure.observe(std::current_exception());
    }
    try {
        co_await walks.close();
    } catch (...) {
        output.failure.observe(std::current_exception());
    }
    co_return output;
}
} // namespace kwaque::storage
