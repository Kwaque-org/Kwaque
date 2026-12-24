#pragma once

#include "src/base/units.h"
#include "src/storage/device_latch.h"
#include "src/storage/fragment_table.h"
#include "src/storage/local_control.h"
#include "src/storage/local_discovery.h"
#include "src/storage/local_metadata_file.h"
#include "src/storage/local_paths.h"
#include "src/storage/local_spares.h"
#include "src/storage/local_store_config.h"
#include "src/storage/retained_wal.h"
#include "src/storage/wal_scan.h"
#include "src/storage/workload_budget.h"

#include <seastar/core/coroutine.hh>

#include <cstddef>
#include <cstdint>
#include <exception>
#include <new>
#include <optional>
#include <string_view>
#include <utility>

namespace kwaque::storage {

struct wal_reclaim_outcome final {
    // Files removed by this call, and of them those kept as spares.
    std::uint32_t removed{0}, recycled{0};
    // Files below the cutoff's file that are still there: debt, tried again
    // by the next call.
    std::uint32_t owed{0};
    // Why the first of them could not be removed.
    std::optional<runtime::operation_error> failed;
};

// Removes the WAL files `holder` names below the file `cutoff` lies in,
// oldest first, and stops at the first that cannot be removed: below the
// cutoff a hole would only hide debt. While the WAL's spares have room, a
// whole file is moved in among them instead. The durable cutoff is the
// authority: a name that comes back after a crash is below it and is taken
// again at the next open. Nothing here reports space as durably released.
template<runtime::file_system_backend Backend, typename Holder>
seastar::future<wal_reclaim_outcome> reclaim_wal_prefix(
  Backend& files,
  const local_device_spec& spec,
  std::uint32_t shard,
  local_wal_cursor cutoff,
  Holder& holder,
  const device_latch_ptr& latch) {
    wal_reclaim_outcome output;
    const auto paths = local_paths::make(spec.root);
    if (!paths) {
        output.owed = holder.retained_wal().below(cutoff);
        if (output.owed != 0) output.failed = paths.error();
        co_return output;
    }
    auto& spares = holder.wal_spares();
    const auto turn = co_await spares.turn();
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    while (holder.retained_wal().below(cutoff) != 0) {
        const auto oldest = *holder.retained_wal().oldest();
        const auto path = paths->wal(shard, oldest);
        if (!path) {
            output.failed = path.error();
            break;
        }
        bool recycled = false;
        try {
            const auto kept = co_await spares.move_in(*path, oldest, work);
            if (!kept) {
                output.failed = kept.error();
                break;
            }
            recycled = *kept;
            if (recycled) {
                ++output.recycled;
            } else {
                const auto removed = latched(
                  latch, co_await detail::unlink_file(files, *path));
                if (!removed) {
                    output.failed = removed.error();
                    break;
                }
            }
        } catch (...) {
            output.failed = detail::recognized_or_rethrown();
            break;
        }
        holder.wal_released(recycled);
        ++output.removed;
    }
    try {
        // A spare whose move is not durable comes back under its old name
        // below the cutoff, and is taken again at the next open.
        if (const auto settled = co_await spares.settle(work); !settled)
            if (!output.failed) output.failed = settled.error();
    } catch (...) {
        if (!output.failed) output.failed = detail::recognized_or_rethrown();
    }
    output.owed = holder.retained_wal().below(cutoff);
    co_return output;
}

// A name in the WAL's directories: an incarnation's file, or a temporary of it.
struct wal_file_name final {
    model::wal_incarnation_id file;
    std::optional<local_temporary_identity> temporary;
};
// The names one restart keeps to retire: twice the files a chain may hold. With
// more, it lists the directories again when it retires them.
inline constexpr std::uint32_t maximum_wal_names = 2
                                                   * maximum_retained_wal_files;
// What a restart found in the WAL's directories before it changed anything.
struct wal_names_found final {
    // Declared first: released after the table it pays for.
    std::optional<workload_reservation> held;
    fragment_table<wal_file_name> names;
    // Entries that are no WAL file's.
    std::uint32_t other{0};
    // `names` holds every other one.
    bool complete{true};

    // What find_wal_names() leaves held.
    [[nodiscard]] static runtime::result<byte_count>
    charge(const workload_budget& budget) noexcept {
        return fragment_table<wal_file_name>::charge(budget, maximum_wal_names);
    }
};

struct wal_reopen_outcome final {
    // Names below the cutoff's file or that the chain does not hold, removed,
    // and of them those kept as spares.
    std::uint32_t removed{0}, recycled{0};
    // The chain's.
    std::uint32_t kept{0};
    // Temporaries of WAL files: bodies made ahead that no rotation took, and
    // what interrupted publications left.
    std::uint32_t temporaries{0};
    local_spares_found spares{};
};

namespace detail {
// Takes in a WAL file nothing reads again: as a spare while `spares` has
// room, else by its removal. True when it was kept.
template<runtime::file_system_backend Backend>
seastar::future<runtime::result<bool>> retire_wal_file(
  Backend& files,
  local_spares<Backend, model::wal_incarnation_id>& spares,
  const runtime::file_path& path,
  model::wal_incarnation_id name,
  codec::cooperative_work& work) {
    auto kept = co_await spares.move_in(path, name, work);
    if (!kept || *kept) co_return kept;
    auto removed = co_await files.remove_file(path);
    if (!removed && removed.error().code() != errc::not_found)
        co_return runtime::failure(removed.error());
    co_return false;
}

[[nodiscard]] inline std::optional<wal_file_name>
parse_wal_entry(std::string_view name, std::uint8_t bucket) {
    if (const auto file = parse_local_wal_name(name, bucket))
        return wal_file_name{*file, std::nullopt};
    // What a temporary's name adds to its target's.
    constexpr std::size_t suffix = 24;
    if (name.size() <= suffix) return std::nullopt;
    const auto target = runtime::file_name::make(
      name.substr(0, name.size() - suffix));
    if (!target) return std::nullopt;
    const auto temporary = parse_local_temporary_name(name, *target);
    const auto file = parse_local_wal_name(target->value(), bucket);
    if (!temporary || !file) return std::nullopt;
    return wal_file_name{*file, *temporary};
}
// The path of what `name` names.
[[nodiscard]] inline runtime::result<runtime::file_path> wal_file_path(
  const local_paths& paths, std::uint32_t shard, const wal_file_name& name) {
    auto file = paths.wal(shard, name.file);
    if (!file || !name.temporary) return file;
    const auto leaf = local_temporary_name(
      runtime::file_name::make(
        file->value().substr(file->value().rfind('/') + 1))
        .value(),
      name.temporary->generation,
      name.temporary->attempt);
    if (!leaf) return runtime::failure(leaf.error());
    return local_child_path(local_parent_path(*file), *leaf);
}
// Calls `visit(path, name)` for each entry of the shard's WAL directories, with
// no name for one that is no file of the WAL. Stops at the first failure, its
// own or a visit's, and leaves no cursor open. Directories that were never made
// hold nothing.
template<runtime::file_system_backend Backend, typename Visit>
seastar::future<runtime::result<void>> each_wal_entry(
  Backend& files,
  const local_device_spec& spec,
  std::uint32_t shard,
  codec::cooperative_work& work,
  Visit visit) {
    const auto paths = local_paths::make(spec.root);
    if (!paths) co_return runtime::failure(paths.error());
    const auto root = paths->buckets(shard, local_bucket_kind::wal);
    if (!root) co_return runtime::failure(root.error());
    using cursor = typename Backend::directory_cursor_type;
    std::optional<cursor> buckets, names;
    runtime::first_failure failed;
    try {
        do {
            auto inspected = co_await inspect_local_path(
              files,
              spec.root,
              *root,
              runtime::file_kind::directory,
              work,
              true);
            if (!inspected) {
                failed.observe(inspected);
                break;
            }
            auto opened = co_await files.open_directory(*root);
            if (!opened) {
                if (opened.error().code() != errc::not_found)
                    failed.observe(opened);
                break;
            }
            buckets.emplace(std::move(*opened));
            bool end = false;
            while (!end && !failed.failed()) {
                if (auto ready = co_await path_checkpoint(work); !ready) {
                    failed.observe(ready);
                    break;
                }
                auto page = co_await buckets->next(
                  {.maximum_entries = item_count{1},
                   .maximum_name_bytes = byte_count{255}});
                if (!page) {
                    failed.observe(page);
                    break;
                }
                end = page->end();
                for (const auto& bucket : page->entries()) {
                    const auto parent = local_child_path(*root, bucket.name);
                    if (!parent) {
                        failed.observe(parent);
                        break;
                    }
                    const auto number = parse_local_bucket(bucket.name.value());
                    if (
                      !number || bucket.kind != runtime::file_kind::directory) {
                        failed.observe(co_await visit(*parent, std::nullopt));
                        if (failed.failed()) break;
                        continue;
                    }
                    opened = co_await files.open_directory(*parent);
                    if (!opened) {
                        failed.observe(opened);
                        break;
                    }
                    names.emplace(std::move(*opened));
                    bool last = false;
                    while (!last && !failed.failed()) {
                        if (
                          auto ready = co_await path_checkpoint(work); !ready) {
                            failed.observe(ready);
                            break;
                        }
                        auto entries = co_await names->next(
                          {.maximum_entries = item_count{16},
                           .maximum_name_bytes = byte_count{4_KiB}});
                        if (!entries) {
                            failed.observe(entries);
                            break;
                        }
                        last = entries->end();
                        for (const auto& entry : entries->entries()) {
                            const auto path = local_child_path(
                              *parent, entry.name);
                            if (!path) {
                                failed.observe(path);
                                break;
                            }
                            failed.observe(
                              co_await visit(
                                *path,
                                entry.kind == runtime::file_kind::regular
                                  ? parse_wal_entry(entry.name.value(), *number)
                                  : std::nullopt));
                            if (failed.failed()) break;
                        }
                    }
                    failed.observe(co_await names->close());
                    names.reset();
                    if (failed.failed()) break;
                }
            }
        } while (false);
    } catch (...) {
        failed.observe(std::current_exception());
    }
    for (auto* open : {&names, &buckets}) {
        if (!*open) continue;
        try {
            failed.observe(co_await (*open)->close());
        } catch (...) {
            failed.observe(std::current_exception());
        }
    }
    co_return failed.outcome();
}
} // namespace detail

// Before a restart changes anything: what the WAL's directories of a shard
// whose control record is `control` hold. A file newer than the record's head
// is what a rotation that a crash cut short had named, unless it holds a group
// of its own: a group is accepted in a file only once the record names it, so
// the record is then older than its store, and whatever it does not name may be
// needed by the newer one. That is refused, wrong_context, as a first start
// refuses it. `reading` is the file a failure is of, when it is of one.
template<runtime::file_system_backend Backend, local_directory_owner Owner>
seastar::future<runtime::result<wal_names_found>> find_wal_names(
  Backend& files,
  Owner& ownership,
  const local_device_spec& spec,
  std::uint32_t shard,
  const local_shard_control& control,
  workload_budget& budget,
  const wal_scan_limits& limits,
  codec::cooperative_work& work,
  std::optional<model::wal_incarnation_id>& reading) {
    if (auto valid = validate_local_device_spec(spec); !valid)
        co_return runtime::failure(valid.error());
    if (!spec.shard_owner(shard) || !spec.controls() || !control.wal_head)
        co_return runtime::failure(detail::path_error(errc::wrong_context));
    if (auto valid = co_await ownership.validate(spec); !valid)
        co_return runtime::failure(valid.error());
    wal_names_found found;
    const auto table = wal_names_found::charge(budget);
    if (!table) co_return runtime::failure(table.error());
    auto held = budget.try_reserve(*table);
    if (!held) co_return runtime::failure(held.error());
    found.held.emplace(std::move(*held));
    try {
        found.names = fragment_table<wal_file_name>::make(maximum_wal_names);
    } catch (const std::bad_alloc&) {
        co_return runtime::failure(
          detail::path_error(errc::resource_exhausted));
    }
    const auto head = control.wal_head->incarnation;
    const auto walked = co_await detail::each_wal_entry(
      files,
      spec,
      shard,
      work,
      [&](
        this auto, const runtime::file_path&, std::optional<wal_file_name> name)
        -> seastar::future<runtime::result<void>> {
          if (!name) {
              ++found.other;
              co_return runtime::result<void>{};
          }
          if (!name->temporary && head.canonical_less(name->file)) {
              reading = name->file;
              const auto own = co_await holds_own_group(
                files, spec, shard, name->file, budget, limits, work);
              if (!own) co_return runtime::failure(own.error());
              if (*own)
                  co_return runtime::failure(
                    detail::path_error(errc::wrong_context));
              reading.reset();
          }
          if (found.names.full())
              found.complete = false;
          else
              found.names.push(*name);
          co_return runtime::result<void>{};
      });
    if (!walked) co_return runtime::failure(walked.error());
    co_return found;
}

// Once a restart's plan is ready: retires each name in `found` that nothing
// reads any more. Those are the names below the file the durable cutoff lies
// in; those that `chain`, the files the plan walked from the durable head, does
// not hold; and temporaries no rotation took. The cutoff is read from the open
// control owner, which confirmed its record durable: a cutoff copied from
// anywhere else could name files an older head still needs. Each is moved in
// among the WAL's spares while there is room and it is whole, and unlinked
// otherwise. A restart calls this before it closes the recovered head with a
// successor, which is made of a spare: from here the shard has no WAL file
// beside its chain and its spares.
template<runtime::file_system_backend Backend, local_directory_owner Owner>
seastar::future<runtime::result<wal_reopen_outcome>> retire_wal_names(
  Backend& files,
  Owner& ownership,
  const local_device_spec& spec,
  std::uint32_t shard,
  const local_control_owner<Backend, Owner>& head,
  const retained_wal& chain,
  const wal_names_found& found,
  codec::cooperative_work& work,
  local_spares<Backend, model::wal_incarnation_id>& spares,
  byte_count capacity) {
    if (auto valid = validate_local_device_spec(spec); !valid)
        co_return runtime::failure(valid.error());
    const auto durable = head.checkpoint_end();
    if (!spec.shard_owner(shard) || !spec.controls())
        co_return runtime::failure(detail::path_error(errc::wrong_context));
    if (auto valid = co_await ownership.validate(spec); !valid)
        co_return runtime::failure(valid.error());
    // A chain that is not the durable head's says nothing of what is read.
    const auto control = head.snapshot();
    if (!control) co_return runtime::failure(control.error());
    if (
      !control->fields.wal_head
      || !chain.holds(control->fields.wal_head->incarnation))
        co_return runtime::failure(detail::path_error(errc::wrong_context));
    const auto paths = local_paths::make(spec.root);
    if (!paths) co_return runtime::failure(paths.error());
    const auto turn = co_await spares.turn();
    wal_reopen_outcome output;
    const auto adopted = co_await spares.adopt(
      [capacity](byte_count bytes) { return bytes == capacity; }, work);
    if (!adopted) co_return runtime::failure(adopted.error());
    output.spares = *adopted;
    const auto retire = [&](this auto, const wal_file_name& name)
      -> seastar::future<runtime::result<void>> {
        const bool below = durable
                           && name.file.canonical_less(durable->incarnation());
        if (!name.temporary && !below && chain.holds(name.file)) {
            ++output.kept;
            co_return runtime::result<void>{};
        }
        const auto path = detail::wal_file_path(*paths, shard, name);
        if (!path) co_return runtime::failure(path.error());
        const auto retired = co_await detail::retire_wal_file(
          files, spares, *path, name.file, work);
        if (!retired) co_return runtime::failure(retired.error());
        ++(name.temporary ? output.temporaries : output.removed);
        if (*retired) ++output.recycled;
        co_return runtime::result<void>{};
    };
    if (found.complete) {
        for (const auto& name : found.names) {
            if (auto ready = co_await detail::path_checkpoint(work); !ready)
                co_return runtime::failure(ready.error());
            if (auto done = co_await retire(name); !done)
                co_return runtime::failure(done.error());
        }
    } else {
        const auto walked = co_await detail::each_wal_entry(
          files,
          spec,
          shard,
          work,
          [&retire](
            this auto,
            const runtime::file_path&,
            std::optional<wal_file_name> name)
            -> seastar::future<runtime::result<void>> {
              if (!name) co_return runtime::result<void>{};
              co_return co_await retire(*name);
          });
        if (!walked) co_return runtime::failure(walked.error());
    }
    if (auto settled = co_await spares.settle(work); !settled)
        co_return runtime::failure(settled.error());
    co_return output;
}

// Before a first start, of a shard whose control record names no WAL head:
// unlinks what starts cut short left, temporaries and heads that are a header
// alone, of incarnations the record had handed out, at most `high`. A file
// above it, or with a byte past its header, is one of a WAL whose record was
// lost: wrong_context, and it stays. The record makes an incarnation durable
// before a file of it is made, and names a head before any block past its
// header is. `reading` is as in find_wal_names().
template<runtime::file_system_backend Backend, local_directory_owner Owner>
seastar::future<runtime::result<void>> remove_unnamed_heads(
  Backend& files,
  Owner& ownership,
  const local_device_spec& spec,
  std::uint32_t shard,
  local_wal_high high,
  workload_budget& budget,
  const local_store_io_limits& limits,
  codec::cooperative_work& work,
  std::optional<model::wal_incarnation_id>& reading) {
    if (auto valid = validate_local_device_spec(spec); !valid)
        co_return runtime::failure(valid.error());
    if (!spec.shard_owner(shard) || !spec.controls())
        co_return runtime::failure(detail::path_error(errc::wrong_context));
    if (auto valid = co_await ownership.validate(spec); !valid)
        co_return runtime::failure(valid.error());
    co_return co_await detail::each_wal_entry(
      files,
      spec,
      shard,
      work,
      [&](
        this auto,
        const runtime::file_path& path,
        std::optional<wal_file_name> name)
        -> seastar::future<runtime::result<void>> {
          if (!name) co_return runtime::result<void>{};
          if (!name->temporary) {
              reading = name->file;
              const auto handed = local_wal_high::from_incarnation(name->file);
              if (!handed || *handed > high)
                  co_return runtime::failure(
                    detail::path_error(errc::wrong_context));
              const auto header = co_await read_local_metadata_file(
                files,
                spec.root,
                path,
                budget,
                limits,
                work,
                local_metadata_extent::first_envelope);
              if (!header) co_return runtime::failure(header.error());
              if (header->file_bytes != header->bytes.size().value())
                  co_return runtime::failure(
                    detail::path_error(errc::wrong_context));
              reading.reset();
          }
          co_return co_await detail::unlink_file(files, path);
      });
}

} // namespace kwaque::storage
