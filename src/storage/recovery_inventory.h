#pragma once

#include "src/base/allocation.h"
#include "src/base/invariant.h"
#include "src/base/units.h"
#include "src/codec/limits.h"
#include "src/runtime/file_error.h"
#include "src/runtime/waiting.h"
#include "src/storage/device_placement.h"
#include "src/storage/local_discovery.h"
#include "src/storage/local_metadata_file.h"
#include "src/storage/local_root.h"
#include "src/storage/local_store_config.h"
#include "src/storage/local_store_inspection.h"
#include "src/storage/page_internal.h"
#include "src/storage/recovery_decision.h"
#include "src/storage/recovery_merge.h"
#include "src/storage/recovery_pins.h"
#include "src/storage/retained_wal.h"
#include "src/storage/retention.h"
#include "src/storage/segment_scan.h"
#include "src/storage/table_view.h"

#include <seastar/core/abort_source.hh>
#include <seastar/core/chunked_vector.hh>
#include <seastar/core/coroutine.hh>

#include <boost/intrusive/list.hpp>

#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdint>
#include <exception>
#include <optional>
#include <span>
#include <string_view>
#include <type_traits>
#include <utility>
#include <vector>

namespace kwaque::storage {

struct recovery_device_report final {
    recovery_store_verdict verdict{recovery_store_verdict::ready};
    // The store's classification, when its inspection ran to the end.
    std::optional<local_store_report> store;
    std::optional<runtime::operation_error> error;
};
struct recovery_store_report final {
    // In configuration order.
    std::array<recovery_device_report, maximum_local_devices> devices{};
    std::size_t inspected{0};
    recovery_store_verdict verdict{recovery_store_verdict::ready};
};

// Inspects every configured device, as a store that must exist, before restart
// changes anything; each failed device is reported. A pristine device is lost,
// never an empty store to start again. Each device's root and `shard`'s own
// directory there are walked: what another shard holds is that shard's to
// find. Reads only.
template<runtime::file_system_backend Backend, local_directory_owner Owner>
seastar::future<runtime::result<recovery_store_report>> inspect_local_recovery(
  Backend& files,
  Owner& ownership,
  std::span<const local_device_spec> devices,
  std::uint32_t shard,
  workload_budget& budget,
  local_store_io_limits limits,
  codec::cooperative_work& work) {
    if (auto valid = validate_local_device_set(devices); !valid)
        co_return runtime::failure(valid.error());
    if (auto valid = limits.validate(); !valid)
        co_return runtime::failure(valid.error());
    recovery_store_report output;
    for (const auto& spec : devices) {
        auto& device = output.devices[output.inspected++];
        local_root_found root;
        auto walked = co_await inspect_local_root(
          files, ownership, spec, budget, limits, work, root, nullptr);
        local_shard_found own;
        if (walked && !root.failure)
            co_await inspect_local_shard(
              files, spec, shard, budget, limits, work, own, nullptr);
        auto report = walked ? local_store_found(spec, root, own)
                             : runtime::result<local_store_report>{
                                 runtime::failure(walked.error())};
        if (!report) {
            const auto verdict = recovery_failure_verdict(
              report.error().code());
            if (!verdict) co_return runtime::failure(report.error());
            device.verdict = *verdict;
            device.error = report.error();
        } else {
            device.verdict = recovery_state_verdict(report->state);
            device.error = report->reason;
            device.store = std::move(*report);
        }
        output.verdict = std::max(output.verdict, device.verdict);
    }
    co_return output;
}

struct recovery_decision_discovery final {
    std::uint32_t decisions{0};
    // Temporaries of publications that never completed: never decisions.
    std::uint32_t temporaries{0};
    // Records naming a segment outside the catalog: never decoded, held or
    // counted against the limit.
    std::uint32_t unmatched{0};
    // False when the visitor stopped early.
    bool complete{false};
};
struct ignore_unmatched_decisions final {
    void operator()(local_decision_sequence) const noexcept {}
};

// Every durable decision record of one shard, after a restart. The decisions
// directory is synced once before anything is read, since a record a rename put
// in place may not survive a power loss until then. A sequence above the
// control's decision high mark is wrong_context; more catalog-segment records
// than `limits.decisions` refuse the discovery. visit(record) returns
// future<result<bool>>, false stops; unmatched(sequence) must not throw.
template<
  runtime::file_system_backend Backend,
  local_directory_owner Owner,
  typename Visitor,
  typename Unmatched = ignore_unmatched_decisions>
seastar::future<runtime::result<recovery_decision_discovery>>
discover_recovery_decisions(
  Backend& files,
  Owner& ownership,
  const local_device_spec& control,
  std::uint32_t shard,
  const local_shard_control& fields,
  table_view<local_segment_descriptor> catalog,
  workload_budget& budget,
  recovery_decision_limits limits,
  codec::cooperative_work& work,
  Visitor visit,
  Unmatched unmatched = {}) {
    static_assert(sizeof(Visitor) <= 4_KiB);
    static_assert(
      std::is_nothrow_invocable_v<Unmatched&, local_decision_sequence>);
    if (auto valid = limits.validate(); !valid)
        co_return runtime::failure(valid.error());
    const auto owner = control.shard_owner(shard);
    if (!owner || !control.controls())
        co_return runtime::failure(detail::path_error(errc::wrong_context));
    if (auto valid = co_await ownership.validate(control); !valid)
        co_return runtime::failure(valid.error());
    const auto paths = local_paths::make(control.root);
    if (!paths) co_return runtime::failure(paths.error());
    auto first = paths->sequence_file(shard, local_sequence_file::decision, 1);
    if (!first) co_return runtime::failure(first.error());
    auto directory = runtime::file_path::make(
      first->value().substr(0, first->value().rfind('/')));
    if (!directory) co_return runtime::failure(directory.error());
    auto held = budget.try_reserve(local_walk_bytes(limits.metadata));
    if (!held) co_return runtime::failure(held.error());
    if (auto handles = held->try_acquire_handles(1); !handles)
        co_return runtime::failure(handles.error());
    if (
      auto inspected = co_await inspect_local_path(
        files, control.root, *directory, runtime::file_kind::directory, work);
      !inspected)
        co_return runtime::failure(inspected.error());
    auto opened = co_await files.open_directory(*directory);
    if (!opened) co_return runtime::failure(opened.error());
    auto cursor = std::move(*opened);
    recovery_decision_discovery output;
    runtime::first_failure failed;
    auto record =
      [&](this auto, const runtime::file_path& path, std::uint64_t sequence)
      -> seastar::future<runtime::result<bool>> {
        if (sequence > fields.decision_high.value())
            co_return runtime::failure(detail::path_error(errc::wrong_context));
        auto raw = co_await read_local_metadata_file(
          files,
          control.root,
          path,
          budget,
          limits.metadata,
          work,
          local_metadata_extent::exact_file);
        if (!raw) co_return runtime::failure(raw.error());
        auto digest = co_await detail::hash_exact(raw->bytes, work, {});
        if (!digest)
            co_return runtime::failure(
              detail::path_error(digest.error().code()));
        const auto generation = local_publication_generation::make(sequence);
        const auto decided = local_decision_sequence::make(sequence);
        if (!generation || !decided)
            co_return runtime::failure(detail::path_error(errc::wrong_context));
        std::optional<segment_context> claimed;
        {
            bytes::fragmented_buffer_parser input{raw->bytes.share()};
            auto memory = detail::metadata_file_budget(
              input, limits.metadata, work);
            if (!memory)
                co_return runtime::failure(
                  detail::path_error(memory.error().code()));
            auto claims = co_await probe_local_metadata(
              input,
              control.identity.metadata_alignment,
              *memory,
              work,
              {},
              codec::input_boundary::complete);
            if (!claims)
                co_return runtime::failure(
                  detail::path_error(claims.error().code()));
            if (
              claims->header.kind() != local_metadata_kind::recovery_decision
              || claims->header.owner() != *owner
              || claims->header.generation() != *generation || !claims->segment)
                co_return runtime::failure(
                  detail::path_error(errc::wrong_context));
            claimed = claims->segment;
        }
        const auto found = std::find_if(
          catalog.begin(), catalog.end(), [&](const auto& descriptor) {
              return descriptor.segment == *claimed;
          });
        if (found == catalog.end()) {
            ++output.unmatched;
            unmatched(*decided);
            co_return true;
        }
        if (output.decisions == limits.decisions)
            co_return runtime::failure(detail::bound_error(limits.decisions));
        const auto header = local_metadata_header::make(
          local_metadata_kind::recovery_decision, *owner, *generation);
        if (!header)
            co_return runtime::failure(
              detail::path_error(errc::invalid_argument));
        local_metadata_expectation expected{
          *header, control.identity.metadata_alignment};
        expected.segment = found->segment;
        expected.segment_alignment = found->alignment;
        expected.digest = *digest;
        expected.encoded_bytes = byte_count{raw->file_bytes};
        bytes::fragmented_buffer_parser input{std::move(raw->bytes)};
        auto memory = detail::metadata_file_budget(
          input, limits.metadata, work);
        if (!memory)
            co_return runtime::failure(
              detail::path_error(memory.error().code()));
        auto decoded = co_await decode_local_metadata(
          input, expected, *memory, work, {}, codec::input_boundary::complete);
        if (!decoded)
            co_return runtime::failure(
              detail::path_error(decoded.error().code()));
        if (!input.at_end())
            co_return runtime::failure(
              detail::path_error(errc::malformed_data));
        const recovery_decision_record value{
          {*decided, *digest, byte_count{raw->file_bytes}},
          std::get<local_recovery_decision>(decoded->value.payload())};
        ++output.decisions;
        co_return co_await visit(value);
    };
    try {
        do {
            // The fresh barrier: every record this walk can see is durable.
            if (auto synced = co_await cursor.sync(); !synced) {
                failed.observe(synced);
                break;
            }
            bool end = false, stopped = false;
            while (!end && !stopped && !failed.failed()) {
                if (
                  auto ready = co_await detail::path_checkpoint(work); !ready) {
                    failed.observe(ready);
                    break;
                }
                auto page = co_await cursor.next(
                  {.maximum_entries = item_count{16},
                   .maximum_name_bytes = byte_count{4_KiB}});
                if (!page) {
                    failed.observe(page);
                    break;
                }
                end = page->end();
                for (const auto& entry : page->entries()) {
                    const std::string_view name = entry.name.value();
                    auto path = local_child_path(*directory, entry.name);
                    if (!path) {
                        failed.observe(path);
                        break;
                    }
                    if (entry.kind != runtime::file_kind::regular) {
                        failed.observe(detail::path_error(errc::wrong_context));
                        break;
                    }
                    if (
                      auto sequence = parse_local_sequence_name(name, true);
                      sequence) {
                        auto kept = co_await record(*path, *sequence);
                        if (!kept) {
                            // The record it failed on, for whoever reports
                            // the start.
                            auto error = kept.error();
                            static_cast<void>(error.add_context(
                              runtime::operation_context_key::sequence,
                              *sequence));
                            failed.observe(error);
                            break;
                        }
                        if (!*kept) {
                            stopped = true;
                            break;
                        }
                        continue;
                    }
                    if (name.size() > 24) {
                        auto target = runtime::file_name::make(
                          name.substr(0, name.size() - 24));
                        if (
                          target && parse_local_temporary_name(name, *target)
                          && parse_local_sequence_name(target->value(), true)) {
                            ++output.temporaries;
                            continue;
                        }
                    }
                    failed.observe(
                      detail::path_error(errc::unsupported_format));
                    break;
                }
            }
            output.complete = end && !stopped;
        } while (false);
    } catch (...) {
        failed.observe(std::current_exception());
    }
    try {
        failed.observe(co_await cursor.close());
    } catch (...) {
        failed.observe(std::current_exception());
    }
    if (failed.failed()) {
        auto error = failed.outcome();
        co_return runtime::failure(error.error());
    }
    co_return output;
}

// One segment of the owner's catalog: its independent descriptor and header.
struct recovery_catalog_entry final {
    local_segment_descriptor descriptor;
    segment_header header;
    // None for a segment prepared and never activated.
    std::optional<model::range_logical_end> logical_origin;
    // For an expiring segment: the authorization its removal was accepted with,
    // so a removal a restart resumes is checked as the first request was.
    std::optional<deletion_authorization> expiring{};
    // A segment no readable device holds is unavailable, not lost, only when
    // this names a device the start could not read.
    std::optional<device_store_id> device{};
    // For a segment its owner holds sealed: the generation its sealed row's
    // expectation was published at.
    std::optional<local_publication_generation> sealed{};
};
enum class recovery_entry_state : std::uint8_t {
    // Active, recovering or sealed, its pins opened: the merge reconciles it.
    target,
    // A durable seal decision not carried out: its root may already have
    // replaced the pinned footer, so the pins are not opened and the recovered
    // seal resumes first.
    sealing,
    // Being removed: under its deleting name, with a deleting publication, or
    // marked expiring with an authorization naming what the device holds. The
    // merge never reads it.
    deleting,
    // Marked expiring and held by no device: a removal that finished.
    gone,
    // Listed with no origin: prepared and never activated, unless something
    // says it was written (`conflict`). The merge never reads it.
    prepared,
    // On a named data device the start could not read: nothing of it is read or
    // changed, and its PREPAREs stay pinned as unresolved claims.
    unavailable,
};
// One catalog segment as restart found it. Only values are kept; nothing stays
// open.
struct recovery_entry final {
    recovery_entry_state state{recovery_entry_state::target};
    device_store_id device;
    segment_history_context history;
    local_publication_generation generation;
    local_object_publication publication;
    std::optional<runtime::operation_error> index_rebuild;
    // The decision a sealing entry's recovered seal resumes.
    std::optional<recovery_decision_pin> pending_seal;
    // Found under its deleting name: removed even if its owner still lists it
    // as retained.
    bool marked{false};
    std::optional<deletion_authorization> expiring;
    // For a segment found sealed under its own name: the extent and times its
    // sealed root holds. An expiring one whose authorization does not name that
    // extent is kept and read as any other.
    std::optional<segment_immutable_expectation> sealed;
    std::optional<boundary_times> sealed_times;
    std::optional<authorization_verdict> refused;
    // A prepared entry that something says was written; its owner decides, and
    // the start changes nothing.
    bool conflict{false};
    // A target entry's position among the inventory's targets.
    std::uint32_t target{0};
};
struct recovery_inventory final {
    // Holds the charge of the three tables below, and of nothing else.
    workload_reservation held;
    // One per catalog segment, in catalog order, in fragments of at most
    // 128 KiB.
    seastar::chunked_vector<recovery_entry> entries;
    // What the merge reconciles: every target entry, in catalog order.
    seastar::chunked_vector<recovery_target> targets;
    // The entries' positions in their segments' canonical order.
    seastar::chunked_vector<std::uint32_t> order;
    // Finds made again after a refusal beside another find.
    std::size_t retried{0};

    // The position of the entry of `segment`, when the catalog lists it.
    [[nodiscard]] std::optional<std::uint32_t>
    find(const segment_context& segment) const noexcept;
};

// Whether a start retires a decision it found: nothing it or a later start
// reads needs it any more. `listed` is its segment's entry, null for a segment
// the catalog does not list, and `durable` the checkpoint's table, in canonical
// order. A discard `durable` carries is kept, since a start fails on a carried
// discard whose decision is absent. A sealing or unavailable segment's seal and
// candidate decisions stay, as do an unsealed segment's candidate decisions;
// the rest go.
[[nodiscard]] bool recovery_decision_retired(
  const recovery_decision_record& found,
  const recovery_entry* listed,
  table_view<local_checkpoint_entry> durable) noexcept;

// The find that failed an inventory: its catalog entry, and the device it was
// reading from once it had found the segment's directory.
struct recovery_find_failure final {
    std::size_t entry{0};
    std::optional<device_store_id> device;
};

// Segments a restart step works on at once: the inventory's finds and the
// recovering publications, each with its own cooperative work.
inline constexpr std::uint32_t maximum_recovery_jobs = 8;

namespace detail {
// The segment's current publication, selected by its fixed path, with its
// generation. Nothing is opened.
template<runtime::file_system_backend Backend>
seastar::future<runtime::result<
  std::pair<local_publication_generation, local_object_publication>>>
select_recovery_publication(
  Backend& files,
  const local_device_spec& spec,
  std::uint32_t shard,
  const local_segment_descriptor& descriptor,
  workload_budget& budget,
  local_store_io_limits limits,
  codec::cooperative_work& work) {
    const auto owner = spec.shard_owner(shard);
    if (!owner) co_return runtime::failure(path_error(errc::wrong_context));
    const auto paths = local_paths::make(spec.root);
    if (!paths) co_return runtime::failure(paths.error());
    auto published = paths->segment_file(
      shard,
      {descriptor.segment.segment(), descriptor.segment.generation()},
      local_segment_file::published);
    if (!published) co_return runtime::failure(published.error());
    auto selected = co_await load_local_metadata_file(
      files,
      spec.root,
      *published,
      budget,
      limits,
      work,
      local_metadata_extent::exact_file,
      [owner = *owner,
       segment = descriptor.segment,
       metadata = spec.identity.metadata_alignment,
       data = descriptor.alignment](
        auto& input, byte_count, codec::decode_budget memory, auto& work) {
          return decode_selected_object_publication(
            input,
            owner,
            segment,
            metadata,
            data,
            memory,
            work,
            {},
            codec::input_boundary::complete);
      });
    if (!selected) co_return runtime::failure(selected.error());
    auto publication = std::get<local_object_publication>(
      selected->value.payload());
    if (auto valid = validate_recovery_publication(publication); !valid)
        co_return runtime::failure(valid.error());
    co_return std::pair{
      selected->value.header().generation(), std::move(publication)};
}

// The seal decision among `decisions` that `publication` has not carried out.
// Sealed other than at the decided end, or two different seal decisions for one
// segment, is wrong_context.
[[nodiscard]] runtime::result<std::optional<recovery_decision_pin>>
pending_recovery_seal(
  const local_object_publication& publication,
  table_view<recovery_decision_record> decisions) noexcept;
} // namespace detail

namespace detail {
// Whether a prepared segment's data file holds anything of its own at its data
// start; zeros, the end of the file or another segment's intact object are not.
// Reads one object at most.
template<runtime::file_system_backend Backend, local_directory_owner Owner>
seastar::future<runtime::result<bool>> written_since_prepared(
  Backend& files,
  Owner& ownership,
  const local_device_spec& spec,
  std::uint32_t shard,
  const segment_history_context& history,
  workload_budget& budget,
  segment_scan_limits limits,
  codec::cooperative_work& work) {
    bool met = false;
    auto scanned = co_await scan_local_segment(
      files,
      ownership,
      spec,
      shard,
      history,
      std::nullopt,
      budget,
      limits,
      work,
      [&met](const segment_scanned_object&) {
          met = true;
          return seastar::make_ready_future<runtime::result<bool>>(false);
      });
    if (!scanned) co_return runtime::failure(scanned.error());
    const auto& report = *scanned;
    co_return met
      || (report.stop != segment_scan_stop::end
          && report.stop != segment_scan_stop::unwritten
          && !(report.intact && report.stale));
}

struct recovery_found final {
    recovery_entry entry;
    std::optional<recovery_target> target;
};
// One find's outcome, and the device it was reading when it failed: one slot
// of the inventory's table of finds.
struct recovery_find_outcome final {
    runtime::result<recovery_found> value;
    std::optional<device_store_id> reading;
};
using recovery_find_slot = std::optional<recovery_find_outcome>;

template<runtime::file_system_backend Backend, local_directory_owner Owner>
seastar::future<runtime::result<recovery_found>> find_recovery_segment(
  Backend& files,
  Owner& ownership,
  std::span<const local_device_spec> devices,
  std::uint32_t shard,
  const recovery_catalog_entry& item,
  table_view<recovery_decision_record> decisions,
  std::span<const device_store_id> set_aside,
  workload_budget& budget,
  local_store_io_limits limits,
  const segment_scan_limits& written,
  codec::cooperative_work& work,
  std::optional<device_store_id>& reading) {
    const auto unread = [&item](
                          recovery_entry_state state, device_store_id device) {
        recovery_found output{
          {state,
           device,
           segment_history_context{
             item.descriptor.segment,
             item.descriptor.alignment,
             runtime::file_position{},
             item.logical_origin.value_or(model::range_logical_end{}),
             item.descriptor.physical_origin,
             item.descriptor.profile},
           {},
           local_object_publication{
             item.descriptor.segment,
             local_object_state::deleting,
             std::nullopt,
             {}},
           {},
           {}},
          {}};
        output.entry.expiring = item.expiring;
        return output;
    };
    // Where its directory is decides before anything inside it is read.
    const auto place = co_await find_segment_directory(
      files, ownership, devices, shard, item.descriptor.segment, work);
    if (!place) co_return runtime::failure(place.error());
    // Under neither name: lost, unless its owner says it expires, or it is
    // on a device the start set aside.
    if (!*place) {
        if (
          item.device
          && std::find(set_aside.begin(), set_aside.end(), *item.device)
               != set_aside.end())
            co_return unread(recovery_entry_state::unavailable, *item.device);
        if (item.expiring)
            co_return unread(recovery_entry_state::gone, device_store_id{});
        co_return runtime::failure(path_error(errc::not_found));
    }
    // What fails from here is read from the device its directory is on.
    reading = (*place)->device;
    if ((*place)->marked) {
        auto output = unread(recovery_entry_state::deleting, (*place)->device);
        output.entry.marked = true;
        co_return output;
    }
    // One its owner discards as not sealed is decided by what is published of
    // it, before anything else of it is read or resumed.
    if (
      item.expiring
      && authorize_deletion(
           *item.expiring,
           {item.descriptor.segment,
            segment_holding::unsealed,
            std::nullopt,
            std::nullopt})
           == authorization_verdict::authorized) {
        // The directory was found on one of these devices.
        const auto on = std::find_if(
          devices.begin(), devices.end(), [&place](const auto& value) {
              return value.owner.device() == (*place)->device;
          });
        KWAQUE_INVARIANT(
          invariant_id{"KQ-RECOVERY-DEVICE-KNOWN"},
          on != devices.end(),
          "a segment directory was found on no device of the set");
        const auto published = co_await select_recovery_publication(
          files, *on, shard, item.descriptor, budget, limits, work);
        if (!published && published.error().code() != errc::not_found)
            co_return runtime::failure(published.error());
        if (!published || published->second.state != local_object_state::sealed)
            co_return unread(recovery_entry_state::deleting, (*place)->device);
    }
    // Only the placement is kept, not the reservations that read it.
    std::optional<wal_target> placement;
    {
        auto located = co_await resolve_local_segment(
          files,
          ownership,
          devices,
          shard,
          item.descriptor,
          item.header,
          budget,
          limits,
          work);
        // Its directory is there: a file of it that is not is damage.
        if (!located) co_return runtime::failure(located.error());
        placement = make_wal_target(*located);
    }
    const auto device = placement->device;
    const segment_history_context history{
      item.descriptor.segment,
      item.descriptor.alignment,
      placement->data_start,
      item.logical_origin.value_or(model::range_logical_end{}),
      item.descriptor.physical_origin,
      item.descriptor.profile};
    // The segment was located on one of these devices.
    const auto spec = std::find_if(
      devices.begin(), devices.end(), [device](const auto& value) {
          return value.owner.device() == device;
      });
    KWAQUE_INVARIANT(
      invariant_id{"KQ-RECOVERY-DEVICE-KNOWN"},
      spec != devices.end(),
      "a segment was located on no device of the set");
    // The publication alone first: a pending seal supersedes its pins.
    auto selected = co_await select_recovery_publication(
      files, *spec, shard, item.descriptor, budget, limits, work);
    if (!selected) co_return runtime::failure(selected.error());
    recovery_found output{
      {recovery_entry_state::target,
       device,
       history,
       selected->first,
       std::move(selected->second),
       {},
       {}},
      {}};
    auto& entry = output.entry;
    const auto& publication = entry.publication;
    entry.expiring = item.expiring;
    if (publication.state == local_object_state::deleting) {
        entry.state = recovery_entry_state::deleting;
        co_return output;
    }
    auto pending = pending_recovery_seal(publication, decisions);
    if (!pending) co_return runtime::failure(pending.error());
    if (*pending) {
        entry.state = recovery_entry_state::sealing;
        entry.pending_seal = *pending;
        co_return output;
    }
    if (!item.logical_origin) {
        entry.state = recovery_entry_state::prepared;
        if (
          publication.state != local_object_state::active
          || publication.boundary || !publication.roots.empty()) {
            entry.conflict = true;
            co_return output;
        }
        auto found = co_await written_since_prepared(
          files, ownership, *spec, shard, history, budget, written, work);
        if (!found) co_return runtime::failure(found.error());
        entry.conflict = *found;
        co_return output;
    }
    // The pins of the publication just selected, on the segment just
    // located: neither is read again.
    auto opened = co_await open_recovery_pins(
      files,
      ownership,
      *spec,
      shard,
      item.descriptor,
      history,
      entry.generation,
      publication,
      budget,
      limits,
      work);
    if (!opened) co_return runtime::failure(opened.error());
    // Read under the pin the pins' open took: no second pin, so no room another
    // job takes between two pins can leave the find without them.
    entry.sealed = opened->sealed;
    entry.sealed_times = opened->sealed_times;
    std::optional<authorization_verdict> verdict;
    if (item.expiring) {
        segment_held held{
          item.descriptor.segment,
          segment_holding::unsealed,
          std::nullopt,
          std::nullopt};
        if (publication.state == local_object_state::sealed) {
            held.holding = segment_holding::sealed;
            held.extent = entry.sealed;
        }
        verdict = authorize_deletion(*item.expiring, held);
    }
    if (opened->owner) {
        opened->owner->retire();
        auto closed = co_await opened->owner->close();
        opened->owner.reset();
        if (!closed) co_return runtime::failure(closed.error());
    }
    if (verdict == authorization_verdict::authorized) {
        entry.state = recovery_entry_state::deleting;
        co_return output;
    }
    entry.refused = verdict;
    entry.index_rebuild = opened->index_rebuild;
    output.target = recovery_target{
      item.descriptor,
      item.header,
      *item.logical_origin,
      publication.state,
      entry.generation,
      publication.state == local_object_state::sealed ? publication.boundary
                                                      : opened->resume,
      placement};
    co_return output;
}

// Admission refused for want of room another job of the call gives back, never
// for the data; such a job is tried again once a job ends (run_recovery_jobs).
// A file system out of space or quota is not admission: a failed write or flush
// is not repaired by doing the rest again, so the job fails for good and the
// next start writes it anew from the WAL.
[[nodiscard]] inline bool
recovery_admission_refused(const runtime::operation_error& error) noexcept {
    return (error.code() == errc::resource_exhausted
            || error.code() == errc::queue_full)
           && !refuses_space(error);
}

// How a restart job pool treats a job that failed for good.
enum class recovery_jobs_order : std::uint8_t {
    // Every job is tried, whatever another's outcome: the recovering
    // publications.
    every_job,
    // Once a job fails for good, no later job starts or is tried again:
    // every earlier one already started, so the first failure in job order
    // is the one a single worker would meet. The inventory, in catalog order.
    first_failure,
};
// What one call of run_recovery_jobs did.
struct recovery_jobs_run final {
    std::size_t attempts{0};
    std::size_t retried{0};
};

// Runs `jobs` restart jobs in order, up to `workers` (1 to
// maximum_recovery_jobs) at once, each worker with its own cooperative work.
// `attempt(job, job_work)` tries a job once and holds nothing of any budget
// once it ends. Once `work` is aborted no further attempt starts, and an abort
// waits for at most one attempt a worker; the first exception an attempt throws
// stops further attempts and is rethrown once every worker is joined.
//
// Admission is refused at once, never waited for, since a wait under shared
// budgets could wait on what the waiter's own holders need. A job refused while
// another attempt of the call overlapped it waits in arrival order, holding
// nothing, until a job ends or nothing runs; a refusal met alone ends its job.
// So a call makes at most 3 * jobs attempts.
template<typename Attempt>
seastar::future<runtime::result<recovery_jobs_run>> run_recovery_jobs(
  std::size_t jobs,
  std::uint32_t workers,
  codec::cooperative_work& work,
  recovery_jobs_order order,
  Attempt attempt) {
    if (workers == 0 || workers > maximum_recovery_jobs)
        co_return runtime::failure(path_error(errc::invalid_argument));
    recovery_jobs_run run;
    boost::intrusive::
      list<runtime::waiter<void>, boost::intrusive::constant_time_size<false>>
        waiting;
    // Jobs from `limit` on never start; `woken` waiters have yet to resume.
    std::size_t next = 0, limit = jobs, running = 0, woken = 0, started = 0;
    std::optional<runtime::operation_error> aborted;
    std::exception_ptr thrown;
    const auto stopped = [&] { return aborted || thrown; };
    const auto wake = [&] {
        if (waiting.empty()) return;
        ++woken;
        static_cast<void>(waiting.front().tell({}));
    };
    const auto idle = [&] {
        if (running == 0 && woken == 0) wake();
    };
    // Nothing more starts: every waiting job ends.
    const auto stop = [&] {
        while (!waiting.empty())
            wake();
    };
    auto worker = [&](this auto) -> seastar::future<> {
        seastar::abort_source abort;
        codec::cooperative_work job_work{work.policy(), abort};
        while (!stopped() && next < limit) {
            const auto job = next++;
            bool again = false;
            while (!stopped() && job < limit) {
                if (auto ready = work.poll(); !ready) {
                    aborted = path_error(ready.error().code());
                    stop();
                    break;
                }
                const auto before = started++;
                const bool beside = running != 0;
                ++running;
                ++run.attempts;
                if (again) ++run.retried;
                runtime::result<void> done{};
                try {
                    done = co_await attempt(job, job_work);
                } catch (...) {
                    if (!thrown) thrown = std::current_exception();
                    stop();
                }
                --running;
                if (thrown) break;
                const bool refused = !done
                                     && recovery_admission_refused(
                                       done.error());
                if (!refused || (!beside && started == before + 1)) {
                    if (!done && order == recovery_jobs_order::first_failure)
                        limit = std::min(limit, job + 1);
                    if (!refused) wake();
                    break;
                }
                if (stopped() || job >= limit) break;
                runtime::waiter<void> told;
                runtime::no_deadlines* none = nullptr;
                auto resumed = told.enlist(
                  waiting, nullptr, none, std::nullopt);
                idle();
                static_cast<void>(co_await std::move(resumed));
                --woken;
                again = true;
            }
        }
        idle();
    };
    std::array<std::optional<seastar::future<>>, maximum_recovery_jobs> joined;
    const auto count = std::min<std::size_t>(workers, jobs);
    for (std::size_t k = 0; k < count; ++k)
        joined[k].emplace(worker());
    for (std::size_t k = 0; k < count; ++k)
        co_await std::move(*joined[k]);
    if (thrown) std::rethrow_exception(thrown);
    if (aborted) co_return runtime::failure(*aborted);
    co_return run;
}
} // namespace detail

// The most segments one catalog may list: it bounds one start's work, not an
// allocation. A shard that could leave more than this writable, prepared or
// being removed could not be started again.
inline constexpr std::size_t maximum_recovery_catalog = 8192;
static_assert(
  std::uint64_t{maximum_recovery_catalog} * maximum_retained_wal_files
  == maximum_recovery_obligations);

namespace detail {
// The positions of a catalog's entries in their segments' canonical order; one
// chunk (32 KiB at the bound). Refused for a catalog that lists a segment
// twice.
[[nodiscard]] runtime::result<seastar::chunked_vector<std::uint32_t>>
order_recovery_catalog(std::span<const recovery_catalog_entry> catalog);
// What the inventory's table of finds reserves for `count` entries while
// the finds run.
[[nodiscard]] inline runtime::result<byte_count>
recovery_finds_bytes(const workload_budget& budget, std::size_t count) {
    return chunked_allocation_charge(budget, count, sizeof(recovery_find_slot));
}
// The most one find (find_recovery_segment()) holds of `budget` at once
// with `limits`, and `written` for a prepared segment's probe, over objects
// no larger than `objects`. Its steps run one after another and keep only
// values: a publication's selection (one metadata read), the segment's
// resolution, a prepared segment's probe (one walk), or the opening of a
// target's pins: a sealed root read alone first, then its generation, opened
// with at most two roots of a sealed publication, and the owner's pin once it
// is open.
[[nodiscard]] inline runtime::result<workload_charge> recovery_find_charge(
  const workload_budget& budget,
  const local_store_io_limits& limits,
  const segment_scan_limits& written,
  byte_count objects) {
    const auto read = local_metadata_read_charge(budget, limits);
    const auto resolve = resolve_segment_charge(budget, limits);
    const auto probe = segment_walk_charge(budget, written, objects);
    const auto sealed_root = reservation_units(
      budget, limits.execution_bytes, 1);
    const auto opened = local_sealed_generation_charge(
      budget, maximum_object_pages);
    const auto opening = local_generation_opening_charge(budget, limits);
    const auto pin = reservation_units(budget, local_pin_bytes);
    for (const auto* part :
         {&read, &resolve, &probe, &sealed_root, &opened, &opening, &pin})
        if (!*part) return runtime::failure(part->error());
    return either(
      {*read, *resolve, *probe, *sealed_root, *opened + *opening + *pin});
}
} // namespace detail

// What an inventory of `count` entries holds while it lives: its entries, its
// targets and their order.
[[nodiscard]] inline runtime::result<byte_count>
recovery_inventory_bytes(const workload_budget& budget, std::size_t count) {
    return chunked_tables_charge(
      budget,
      {{count, sizeof(recovery_entry)},
       {count, sizeof(recovery_target)},
       {count, sizeof(std::uint32_t)}});
}
// The most open_recovery_inventory() holds of `budget` at once for a
// catalog of `count` entries with `jobs` finds at once (each
// detail::recovery_find_charge()): the inventory's own tables, with the finds'
// table and the finds. A failed opening that inspects the store first holds the
// inspection alone (local_inspection_charge()).
[[nodiscard]] inline runtime::result<workload_charge> recovery_inventory_charge(
  const workload_budget& budget,
  std::size_t count,
  std::uint32_t jobs,
  const workload_charge& find) {
    const auto tables = recovery_inventory_bytes(budget, count);
    const auto finds = detail::recovery_finds_bytes(budget, count);
    if (!tables) return runtime::failure(tables.error());
    if (!finds) return runtime::failure(finds.error());
    const auto held = reservation_units(budget, *tables);
    const auto finding = reservation_units(budget, *finds);
    if (!held) return runtime::failure(held.error());
    if (!finding) return runtime::failure(finding.error());
    const auto running = std::min<std::uint64_t>(jobs, count);
    return *held + *finding + running * find;
}

// Locates and opens every catalog segment as restart must see it before the
// merge, closing each opened owner again at once; reads only. A segment being
// removed is set aside; one with a durable seal decision its publication has
// not carried out is sealing, and the caller resumes that seal first and opens
// the inventory again. A listed segment found nowhere is an error, unless its
// owner marks it expiring (gone) or names a device in `set_aside`
// (unavailable). Up to `jobs` segments are found at once, with the
// one-at-a-time outcome. `failed_on`, when given, says which find failed the
// call, if one did. `probe` bounds the walk that asks whether a prepared
// segment was written, which reads one object at most.
template<runtime::file_system_backend Backend, local_directory_owner Owner>
seastar::future<runtime::result<recovery_inventory>> open_recovery_inventory(
  Backend& files,
  Owner& ownership,
  std::span<const local_device_spec> devices,
  std::uint32_t shard,
  std::span<const recovery_catalog_entry> catalog,
  table_view<recovery_decision_record> decisions,
  workload_budget& budget,
  local_store_io_limits limits,
  segment_scan_limits probe,
  codec::cooperative_work& work,
  std::uint32_t jobs = maximum_recovery_jobs,
  std::span<const device_store_id> set_aside = {},
  std::optional<recovery_find_failure>* failed_on = nullptr) {
    if (auto valid = validate_local_device_set(devices); !valid)
        co_return runtime::failure(valid.error());
    if (jobs == 0 || jobs > maximum_recovery_jobs)
        co_return runtime::failure(detail::path_error(errc::invalid_argument));
    // Bounded before anything is charged.
    if (catalog.size() > maximum_recovery_catalog)
        co_return runtime::failure(detail::path_error(errc::out_of_range));
    // An entry says once which segment it is.
    for (const auto& entry : catalog)
        if (
          entry.expiring && entry.expiring->segment != entry.descriptor.segment)
            co_return runtime::failure(
              detail::path_error(errc::invalid_argument));
    using find_outcome = detail::recovery_find_outcome;
    using found_type = detail::recovery_find_slot;
    // The finds' table is freed when this returns, so its charge is reserved
    // apart, before the table is made.
    const auto total = recovery_inventory_bytes(budget, catalog.size());
    if (!total) co_return runtime::failure(total.error());
    const auto finds = detail::recovery_finds_bytes(budget, catalog.size());
    if (!finds) co_return runtime::failure(finds.error());
    auto held = budget.try_reserve(*total);
    if (!held) co_return runtime::failure(held.error());
    const auto finding = budget.try_reserve(*finds);
    if (!finding) co_return runtime::failure(finding.error());
    recovery_inventory output{std::move(*held), {}, {}, {}};
    auto ordered = detail::order_recovery_catalog(catalog);
    if (!ordered) co_return runtime::failure(ordered.error());
    output.order = std::move(*ordered);
    output.entries.reserve(catalog.size());
    output.targets.reserve(catalog.size());
    seastar::chunked_vector<found_type> found;
    found.reserve(catalog.size());
    for (std::size_t i = 0; i != catalog.size(); ++i)
        found.emplace_back();
    const auto find = [&](
                        std::size_t index,
                        codec::cooperative_work& job,
                        std::optional<device_store_id>& reading) {
        return detail::find_recovery_segment(
          files,
          ownership,
          devices,
          shard,
          catalog[index],
          decisions,
          set_aside,
          budget,
          limits,
          probe,
          job,
          reading);
    };
    auto attempt = [&](
                     this auto, std::size_t index, codec::cooperative_work& job)
      -> seastar::future<runtime::result<void>> {
        std::optional<device_store_id> reading;
        auto value = co_await find(index, job, reading);
        found[index].emplace(find_outcome{std::move(value), reading});
        if (found[index]->value) co_return runtime::result<void>{};
        co_return runtime::failure(found[index]->value.error());
    };
    auto ran = co_await detail::run_recovery_jobs(
      catalog.size(),
      jobs,
      work,
      detail::recovery_jobs_order::first_failure,
      attempt);
    if (!ran) co_return runtime::failure(ran.error());
    output.retried = ran->retried;
    for (std::size_t i = 0; i < catalog.size(); ++i) {
        if (!found[i]) break;
        auto& value = found[i]->value;
        if (!value) {
            if (failed_on)
                failed_on->emplace(recovery_find_failure{i, found[i]->reading});
            co_return runtime::failure(value.error());
        }
        if (value->target) {
            value->entry.target = static_cast<std::uint32_t>(
              output.targets.size());
            output.targets.push_back(std::move(*value->target));
        }
        output.entries.push_back(std::move(value->entry));
    }
    co_return output;
}

} // namespace kwaque::storage
