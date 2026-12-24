#pragma once

#include "src/base/invariant.h"
#include "src/base/units.h"
#include "src/codec/limits.h"
#include "src/codec/transaction.h"
#include "src/storage/local_discovery.h"
#include "src/storage/page_internal.h"
#include "src/storage/retained_wal.h"
#include "src/storage/storage_scan.h"
#include "src/storage/table_view.h"
#include "src/storage/wal_format.h"

#include <seastar/core/chunked_vector.hh>
#include <seastar/core/coroutine.hh>

#include <algorithm>
#include <exception>
#include <memory>
#include <optional>
#include <span>
#include <utility>
#include <vector>

namespace kwaque::storage {

// Independently known placement of one segment generation, from its verified
// local descriptor and segment header, never from a PREPARE.
struct wal_target final {
    segment_context segment;
    storage_alignment alignment;
    runtime::file_position data_start;
    storage_profile profile{storage_profile::v1};
    device_store_id device;
};
[[nodiscard]] wal_target
make_wal_target(const local_located_segment& located) noexcept;

// Why one file's content ends where it does.
enum class wal_scan_stop : std::uint8_t {
    // Content runs exactly to the scan end.
    end,
    // An all-zero prefix: unwritten, zero-written or reverted space.
    unwritten,
    // A prefix, header or PREPARE extends past the file end.
    torn,
    corrupt,
    // Garbage, or an integrity-valid PREPARE with malformed content.
    malformed,
    // Integrity-valid bytes of another family, WAL file, position or layout.
    foreign,
};

// How a PREPARE's claimed target was resolved. Only a resolved PREPARE was
// decoded under independent context; the others stay WAL content without
// any authority.
enum class wal_target_resolution : std::uint8_t {
    resolved,
    // No independently known segment generation matched the claim.
    unknown,
    // The target is known, but the claimed position cannot be in it.
    misplaced,
};

// One PREPARE in WAL order, borrowed through a joined visit.
struct wal_scanned_prepare final {
    local_wal_cursor begin;
    local_wal_cursor end;
    wal_target_resolution resolution;
    const wal_prepare_claims& claims;
    // Present only when resolved. The visitor may take its child.
    wal_prepare* prepare;
    const wal_target* target;
    // The exact envelope's digest, when resolved and the scan asked for it.
    std::optional<codec::immutable_object_digest> digest{};
    // An intact PREPARE of the head's incarnation at its own position, found
    // after the head's content by a probe: never content and never resolved.
    // Its claims are as its checksums keep them, and only its stamps are
    // evidence: of this file's certified end and its target's.
    bool survival{false};
    // Its WAL file's data start, which decoding it again needs.
    runtime::file_position data_start{};
};

// One scanned file. A rotated file's predecessor cursor in its successor
// sealed its prefix after a completed barrier, so anything but `end` there is
// damage to certified bytes. The head has no such record: where its content
// stops says nothing about whether those bytes were ever certified.
struct wal_file_scan final {
    model::wal_incarnation_id incarnation;
    storage_alignment alignment;
    replay_profile profile;
    runtime::file_position data_start;
    std::optional<runtime::file_position> sealed_end;
    // The data start, or the checkpoint cutoff in its file.
    runtime::file_position begin;
    // The end of the last whole write accepted as content: one whose
    // ends_write member is intact. Members of a later, unfinished write are
    // not content, and are visited only as survivals.
    runtime::file_position content_end;
    // Where this file's certified bytes provably end: a rotated file's
    // sealed end; otherwise the most of where the scan began and the WAL
    // stamp of every intact PREPARE of this file, the head's survivals
    // included when the scan probed. Damage below it was certified.
    runtime::file_position proven_end;
    std::uint64_t file_bytes{0};
    std::uint64_t prepares{0}, unresolved{0};
    wal_scan_stop stop{wal_scan_stop::end};
    std::optional<codec::error> cause;
    // A rotated file's bytes after its sealed end, which are never content.
    // Only the envelope prefix at the sealed end is examined. It is reported,
    // never acted on.
    byte_count slack;
    bool nonzero_slack{false};
};

enum class wal_scan_verdict : std::uint8_t {
    intact,
    // A file's content stopped short of its sealed end: the last file visited
    // says which, and where.
    corrupt,
};
struct wal_scan_result final {
    wal_scan_verdict verdict{wal_scan_verdict::intact};
    // False when a visitor stopped the scan early.
    bool complete{false};
    std::uint64_t files{0}, prepares{0}, unresolved{0};
    // The chain's files by name, oldest first: all of them, or the oldest
    // that fit when the chain has more than a shard may hold.
    retained_wal chain;
    std::uint64_t chain_files{0};
    // The end of the head's content; a successor's predecessor cursor names
    // exactly this. Absent for a store whose WAL was never activated.
    std::optional<local_wal_cursor> content_end;
};

struct wal_scan_limits final {
    local_store_io_limits metadata{};
    scan_reader_limits reader{};
    // One PREPARE decode beyond its input, reserved once for the scan.
    byte_count working_bytes{8_MiB};
    // The codec's own metadata ceiling, covering the largest admitted object.
    byte_count decode_metadata_bytes{1_MiB};
    bool digests{false};
    // Read the head on after its content, once, for intact PREPAREs of its
    // incarnation: their stamps prove what they cover certified.
    bool prove{false};
    // A WAL still written is read to here and no further, as though it were
    // its file's sealed end. A writer issues its writes one at a time, so no
    // complete write lies past one that is still running.
    std::optional<local_wal_cursor> live_end{};

    bool operator==(const wal_scan_limits&) const noexcept = default;
    [[nodiscard]] runtime::result<void> validate() const noexcept;
};

namespace detail {
struct wal_chain_link final {
    model::wal_incarnation_id incarnation;
    std::optional<runtime::file_position> sealed_end;
    storage_alignment alignment;
    replay_profile profile;
    runtime::file_position data_start;
};
// The chain's links are reserved a batch at a time, before the first link
// of each batch is kept.
inline constexpr std::size_t wal_chain_batch = 64;
} // namespace detail

// The most scan_local_wal() holds of `budget` at once over a chain of at
// most `files` files over objects no larger than `objects`, beside what its
// resolver and its visitors hold: its working set and the chain's links, and
// either the chain's walk or one file's handle with one reader (the head's
// content is found by a reader closed before the scan's own opens, and a
// probe's reader opens only once the scan's is closed) and the object it holds
// beyond its windows.
[[nodiscard]] inline runtime::result<workload_charge> wal_scan_charge(
  const workload_budget& budget,
  const wal_scan_limits& limits,
  byte_count objects,
  std::uint64_t files) {
    if (auto valid = limits.validate(); !valid)
        return runtime::failure(valid.error());
    const auto bytes = scan_working_bytes(
      limits.working_bytes, limits.decode_metadata_bytes);
    if (!bytes) return runtime::failure(bytes.error());
    const auto batches = (files + detail::wal_chain_batch - 1)
                         / detail::wal_chain_batch;
    const auto working = reservation_units(budget, *bytes);
    const auto chain = reservation_units(
      budget,
      byte_count{
        batches * detail::wal_chain_batch * sizeof(detail::wal_chain_link)});
    const auto walk = wal_chain_walk_charge(budget, limits.metadata);
    // A file is scanned under a reservation that holds its handle.
    const auto handle = reservation_units(
      budget, limits.metadata.execution_bytes, 1);
    const auto reader = scan_reader::charge(budget, limits.reader);
    const auto object = scan_reader::object_charge(
      budget, limits.reader, objects);
    for (const auto* part :
         {&working, &chain, &walk, &handle, &reader, &object})
        if (!*part) return runtime::failure(part->error());
    return *working + *chain + either({*walk, *handle + *reader + *object});
}

namespace detail {

struct wal_resolution final {
    model::wal_incarnation_id incarnation;
    storage_alignment alignment;
    replay_profile profile;
    runtime::file_position data_start;
    runtime::file_position position;
    std::optional<wal_prepare_claims> claims;
    std::optional<wal_target> target;
    std::optional<wal_target_resolution> refused;
    bool foreign{false};
    std::optional<runtime::operation_error> failure;

    void reset(runtime::file_position at) noexcept {
        position = at;
        claims.reset();
        target.reset();
        refused.reset();
        foreign = false;
        failure.reset();
    }
};

// Whether a PREPARE that claims `claims` is one written at `at` into the file
// `identity` names.
[[nodiscard]] inline bool written_here(
  const wal_resolution& identity,
  const wal_prepare_claims& claims,
  runtime::file_position at) noexcept {
    return claims.incarnation == identity.incarnation
           && claims.wal_position == at
           && claims.alignment == identity.alignment
           && claims.profile == identity.profile;
}
[[nodiscard]] wal_scan_stop wal_decode_stop(const codec::error&) noexcept;

// WAL identity comes from the scan, never from the claims: a PREPARE of
// another file, position, alignment or profile is foreign before any target
// lookup. The target is then resolved independently and only its known
// layout bounds the claimed position.
template<typename Resolver>
seastar::future<codec::result<wal_prepare_expectation>> resolve_wal_prepare(
  wal_resolution& state, Resolver& resolve, const wal_prepare_claims& claims) {
    state.claims = claims;
    const auto refuse = [](errc code) {
        return codec::failure(codec::error{code});
    };
    if (!written_here(state, claims, state.position)) {
        state.foreign = true;
        co_return refuse(errc::wrong_context);
    }
    auto found = co_await resolve(claims.target);
    if (!found) {
        state.failure = found.error();
        co_return refuse(found.error().code());
    }
    if (!*found) {
        state.refused = wal_target_resolution::unknown;
        co_return refuse(errc::not_found);
    }
    if ((*found)->segment != claims.target) {
        state.failure = path_error(errc::invalid_argument);
        co_return refuse(errc::invalid_argument);
    }
    const auto& target = **found;
    auto wal = wal_write_context::make(
      state.incarnation, state.alignment, state.position);
    // The decode checked the PREPARE's layout at this position first.
    if (!wal) {
        state.failure = path_error(errc::invariant_violation);
        co_return refuse(errc::invariant_violation);
    }
    auto placement = segment_write_context::make(
      target.segment,
      target.alignment,
      claims.physical_begin,
      claims.target_position);
    // Packed writes place a block anywhere after the data start.
    if (!placement || claims.target_position < target.data_start) {
        state.refused = wal_target_resolution::misplaced;
        co_return refuse(errc::out_of_range);
    }
    state.target = target;
    co_return wal_prepare_expectation{
      *wal,
      state.data_start,
      *placement,
      target.data_start,
      claims.routing_epoch,
      {target.segment.topic(), target.segment.range(), {}, {}, {}},
      state.profile,
      target.profile};
}

// What one object of a WAL file says of itself: an intact PREPARE's claims, or
// why its bytes are none.
struct wal_object_claims final {
    std::optional<wal_prepare_claims> claims;
    std::optional<codec::error> cause;
};
// Reads the claims of the object `reader` is at. Refusing them ends the decode
// before any child.
inline seastar::future<runtime::result<wal_object_claims>> read_wal_claims(
  scan_reader& reader,
  const scan_slot& slot,
  const wal_scan_limits& limits,
  codec::cooperative_work& work) {
    auto bytes = reader.object();
    if (!bytes) co_return runtime::failure(bytes.error());
    bytes::fragmented_buffer_parser input{std::move(*bytes)};
    auto memory = codec::reserve_decode_input(
      input,
      work.policy(),
      {byte_count{
         slot.prefix->encoded_bytes().value() + limits.working_bytes.value()},
       limits.decode_metadata_bytes,
       limits.metadata.charge},
      {},
      codec::input_boundary::complete);
    if (!memory) co_return runtime::failure(path_error(memory.error().code()));
    wal_object_claims output;
    // `claims` tells that refusal from a failure.
    wal_prepare_resolver claims_only{
      [&output](const wal_prepare_claims& claims) {
          output.claims = claims;
          return seastar::make_ready_future<
            codec::result<wal_prepare_expectation>>(
            codec::failure(codec::error{errc::aborted}));
      }};
    const auto decoded = co_await decode_wal_prepare_resolved(
      input,
      claims_only,
      *memory,
      work,
      {.origin = slot.position.value()},
      codec::input_boundary::complete);
    if (output.claims) co_return output;
    const auto code = decoded.error().code();
    if (
      code == errc::unsupported_format || code == errc::resource_exhausted
      || code == errc::aborted || code == errc::invalid_argument)
        co_return runtime::failure(path_error(code));
    output.cause = decoded.error();
    co_return output;
}

struct wal_head_content final {
    runtime::file_position end;
    wal_scan_stop stop{wal_scan_stop::end};
    std::optional<codec::error> cause;
};

// Reads the head from `begin` to `end` up to its first damage and returns
// the end of its last complete write. Zeros where a write would begin are
// unwritten space; inside a write, or the file ending there, they are a tear.
// A begin off the boundary is inside a write.
inline seastar::future<runtime::result<wal_head_content>> scan_wal_head_content(
  runtime::file& file,
  workload_budget& budget,
  const wal_resolution& identity,
  runtime::file_position begin,
  runtime::file_position end,
  const wal_scan_limits& limits,
  codec::cooperative_work& work) {
    auto made = scan_reader::make(file, budget, begin, end, limits.reader);
    if (!made) co_return runtime::failure(made.error());
    auto reader = std::move(*made);
    wal_head_content output{begin};
    bool open = !identity.alignment.aligned(begin);
    runtime::first_failure failed;
    try {
        for (;;) {
            auto slot = co_await reader->next(work);
            if (!slot) {
                failed.observe(slot);
                break;
            }
            if (slot->kind != scan_slot_kind::object) {
                output.cause = slot->cause;
                switch (slot->kind) {
                case scan_slot_kind::end:
                    output.stop = open ? wal_scan_stop::torn
                                       : wal_scan_stop::end;
                    break;
                case scan_slot_kind::zero:
                    output.stop = open ? wal_scan_stop::torn
                                       : wal_scan_stop::unwritten;
                    break;
                case scan_slot_kind::torn:
                    output.stop = wal_scan_stop::torn;
                    break;
                case scan_slot_kind::corrupt:
                    output.stop = wal_scan_stop::corrupt;
                    break;
                default:
                    output.stop = wal_scan_stop::malformed;
                    break;
                }
                break;
            }
            const auto read = co_await read_wal_claims(
              *reader, *slot, limits, work);
            if (!read) {
                failed.observe(read);
                break;
            }
            if (read->cause) {
                output.cause = read->cause;
                output.stop = wal_decode_stop(*read->cause);
                break;
            }
            if (!written_here(identity, *read->claims, slot->position)) {
                output.stop = wal_scan_stop::foreign;
                break;
            }
            if (auto moved = reader->advance(); !moved) {
                failed.observe(moved);
                break;
            }
            open = !read->claims->stamps.ends_write;
            if (!open) output.end = reader->position();
        }
    } catch (...) {
        failed.observe(std::current_exception());
    }
    co_await reader->close();
    if (failed.failed()) {
        auto error = failed.outcome();
        co_return runtime::failure(error.error());
    }
    co_return output;
}

// Reads a head after its content to the reader's end, once, for intact
// PREPAREs of its incarnation at their own positions: each raises the
// file's proven end by its WAL stamp and is visited as a survival. False
// once the visitor stops.
template<typename Visitor>
seastar::future<runtime::result<bool>> probe_wal_head(
  scan_reader& reader,
  const wal_resolution& identity,
  const wal_scan_limits& limits,
  codec::cooperative_work& work,
  wal_file_scan& report,
  Visitor& visit) {
    const auto unit = identity.alignment.bytes().value();
    for (;;) {
        auto slot = co_await reader.next(work);
        if (!slot) co_return runtime::failure(slot.error());
        if (slot->kind == scan_slot_kind::end) co_return true;
        if (slot->kind != scan_slot_kind::object) {
            const auto next = (slot->position.value() / unit + 1) * unit;
            if (next >= reader.end().value()) co_return true;
            if (
              auto skipped = reader.skip_to(runtime::file_position{next});
              !skipped)
                co_return runtime::failure(skipped.error());
            continue;
        }
        const auto read = co_await read_wal_claims(reader, *slot, limits, work);
        if (!read) co_return runtime::failure(read.error());
        const auto& seen = read->claims;
        if (seen && written_here(identity, *seen, slot->position)) {
            report.proven_end = std::max(
              report.proven_end, seen->stamps.wal_certified_end);
            const auto begin = local_wal_cursor::make(
              identity.incarnation, slot->position);
            const auto end = local_wal_cursor::make(
              identity.incarnation,
              runtime::file_position{
                slot->position.value()
                + slot->prefix->encoded_bytes().value()});
            if (!begin || !end)
                co_return runtime::failure(path_error(errc::out_of_range));
            const wal_scanned_prepare survival{
              *begin,
              *end,
              wal_target_resolution::unknown,
              *seen,
              nullptr,
              nullptr,
              std::nullopt,
              true};
            auto proceed = co_await visit(survival);
            if (!proceed) co_return runtime::failure(proceed.error());
            if (!*proceed) co_return false;
        }
        if (auto moved = reader.advance(); !moved)
            co_return runtime::failure(moved.error());
    }
}
} // namespace detail

// Whether the shard's WAL file of `incarnation` holds a group of its own: at
// its data start, where the first one goes, an intact PREPARE of that
// incarnation. Zeros there, a tear, damage, or another incarnation's PREPARE,
// which a file made of an earlier one keeps, are none. A header that does not
// decode is a failure, as at the store's inspection. Reads the header, and past
// it only the units that the first PREPARE lies in. Holds no more of `budget`
// than a scan.
template<runtime::file_system_backend Backend>
seastar::future<runtime::result<bool>> holds_own_group(
  Backend& files,
  const local_device_spec& spec,
  std::uint32_t shard,
  model::wal_incarnation_id incarnation,
  workload_budget& budget,
  const wal_scan_limits& limits,
  codec::cooperative_work& work) {
    if (auto valid = limits.validate(); !valid)
        co_return runtime::failure(valid.error());
    const auto loaded = co_await load_local_wal_file(
      files,
      spec,
      shard,
      incarnation,
      std::nullopt,
      budget,
      limits.metadata,
      work);
    if (!loaded) co_return runtime::failure(loaded.error());
    const auto& descriptor = std::get<local_wal_descriptor>(
      loaded->value.payload());
    if (loaded->file_bytes <= descriptor.data_start.value()) co_return false;
    const auto reserved = scan_working_bytes(
      limits.working_bytes, limits.decode_metadata_bytes);
    if (!reserved) co_return runtime::failure(reserved.error());
    const auto working = budget.try_reserve(*reserved);
    if (!working) co_return runtime::failure(working.error());
    auto handle = budget.try_reserve(limits.metadata.execution_bytes);
    if (!handle) co_return runtime::failure(handle.error());
    if (auto held = handle->try_acquire_handles(1); !held)
        co_return runtime::failure(held.error());
    const auto path = local_paths::make(spec.root).value().wal(
      shard, incarnation);
    if (!path) co_return runtime::failure(path.error());
    auto opened = co_await files.open(*path, {});
    if (!opened) co_return runtime::failure(opened.error());
    auto file = std::move(*opened);
    bool holds = false;
    runtime::first_failure failed;
    std::unique_ptr<scan_reader> reader;
    try {
        do {
            auto windows = limits.reader;
            windows.window_bytes = std::min(
              windows.window_bytes, descriptor.alignment.bytes());
            windows.read_ahead = 0;
            auto made = scan_reader::make(
              file,
              budget,
              descriptor.data_start,
              runtime::file_position{loaded->file_bytes},
              windows);
            if (!made) {
                failed.observe(made);
                break;
            }
            reader = std::move(*made);
            const auto slot = co_await reader->next(work);
            if (!slot) {
                failed.observe(slot);
                break;
            }
            if (slot->kind != scan_slot_kind::object) break;
            const auto read = co_await detail::read_wal_claims(
              *reader, *slot, limits, work);
            if (!read) {
                failed.observe(read);
                break;
            }
            holds = read->claims
                    && detail::written_here(
                      {descriptor.incarnation,
                       descriptor.alignment,
                       descriptor.profile,
                       descriptor.data_start,
                       descriptor.data_start},
                      *read->claims,
                      slot->position);
        } while (false);
    } catch (...) {
        failed.observe(std::current_exception());
    }
    if (reader) co_await reader->close();
    reader.reset();
    try {
        failed.observe(co_await file.close());
    } catch (...) {
        failed.observe(std::current_exception());
    }
    if (failed.failed()) co_return runtime::failure(failed.outcome().error());
    co_return holds;
}

// Scans the pinned chain in WAL order, from the checkpoint cutoff (or the
// oldest file) to the head. A rotated file is scanned exactly to its sealed
// end: any damage there is corruption of certified bytes and stops the scan.
// A file shorter than its sealed end, or than the cutoff inside it, the
// head's included, lost certified bytes: the scan is refused (wrong_context,
// which a restart takes as a corrupt store) before anything of it is read.
// The head is scanned to its first damage, which ends its content without
// changing any byte; a write that stops before its ends_write member is not
// content. `resolve(const segment_context&)` returns
// future<result<optional<wal_target>>>, with nullopt for an unknown target
// and an error for an unavailable one; it stays alive and exclusive until
// joined completion. Prepare visitors return future<result<bool>> (false
// stops), file visitors future<result<void>>. `reading`, when given, is the
// file being read: the one a failure that is no visitor's is of.
template<
  runtime::file_system_backend Backend,
  local_directory_owner Owner,
  typename Resolver,
  typename PrepareVisitor,
  typename FileVisitor>
seastar::future<runtime::result<wal_scan_result>> scan_local_wal(
  Backend& files,
  Owner& ownership,
  const local_device_spec& spec,
  std::uint32_t shard,
  const local_shard_control& control,
  std::optional<local_wal_cursor> cutoff,
  workload_budget& budget,
  wal_scan_limits limits,
  codec::cooperative_work& work,
  Resolver& resolve,
  PrepareVisitor visit_prepare,
  FileVisitor visit_file,
  local_discovery_limits bounds = {},
  std::optional<model::wal_incarnation_id>* reading = nullptr) {
    static_assert(sizeof(PrepareVisitor) + sizeof(FileVisitor) <= 8_KiB);
    if (auto valid = limits.validate(); !valid)
        co_return runtime::failure(valid.error());
    const auto reserved = scan_working_bytes(
      limits.working_bytes, limits.decode_metadata_bytes);
    if (!reserved) co_return runtime::failure(reserved.error());
    auto working = budget.try_reserve(*reserved);
    if (!working) co_return runtime::failure(working.error());
    // The walk visits the head first; the scan needs WAL order.
    seastar::chunked_vector<detail::wal_chain_link> chain;
    std::optional<workload_reservation> chain_bytes;
    auto collect = [&](this auto, const local_wal_chain_entry& entry)
      -> seastar::future<runtime::result<bool>> {
        const auto& descriptor = std::get<local_wal_descriptor>(
          entry.record.value.payload());
        constexpr auto batch = detail::wal_chain_batch;
        if (chain.size() % batch == 0) {
            auto more = budget.try_reserve(
              byte_count{batch * sizeof(detail::wal_chain_link)});
            if (!more) co_return runtime::failure(more.error());
            if (!chain_bytes)
                chain_bytes.emplace(std::move(*more));
            else if (
              auto adopted = chain_bytes->adopt(std::move(*more)); !adopted)
                co_return runtime::failure(adopted.error());
        }
        chain.push_back(
          {descriptor.incarnation,
           entry.sealed_end,
           descriptor.alignment,
           descriptor.profile,
           descriptor.data_start});
        co_return true;
    };
    auto walked = co_await walk_local_wal_chain(
      files,
      ownership,
      spec,
      shard,
      control,
      cutoff,
      true,
      budget,
      limits.metadata,
      work,
      std::move(collect),
      bounds,
      reading);
    if (!walked) co_return runtime::failure(walked.error());
    wal_scan_result output;
    // Only a visitor that stops leaves a walk incomplete, and this one
    // never stops.
    KWAQUE_INVARIANT(
      invariant_id{"KQ-WAL-SCAN-COMPLETE"},
      walked->complete,
      "the WAL chain walk stopped short");
    if (chain.empty()) {
        output.complete = true;
        co_return output;
    }
    output.chain_files = chain.size();
    for (std::size_t named = chain.size(); named != 0; --named)
        if (!output.chain.extend(chain[named - 1].incarnation)) break;
    const auto paths = local_paths::make(spec.root);
    if (!paths) co_return runtime::failure(paths.error());
    detail::wal_resolution state{
      chain.back().incarnation,
      chain.back().alignment,
      chain.back().profile,
      chain.back().data_start,
      {}};
    wal_prepare_resolver resolver{
      [&state, &resolve](const wal_prepare_claims& claims) {
          return detail::resolve_wal_prepare(state, resolve, claims);
      }};
    for (auto link = chain.rbegin(); link != chain.rend(); ++link) {
        if (auto ready = co_await detail::path_checkpoint(work); !ready)
            co_return runtime::failure(ready.error());
        if (reading) *reading = link->incarnation;
        const bool head = link + 1 == chain.rend();
        const bool bounded = limits.live_end
                             && limits.live_end->incarnation()
                                  == link->incarnation;
        // The file the scan's content ends in.
        const bool last = head || bounded;
        wal_file_scan report{
          link->incarnation,
          link->alignment,
          link->profile,
          link->data_start,
          link->sealed_end,
          cutoff && cutoff->incarnation() == link->incarnation
            ? cutoff->position()
            : link->data_start,
          {}};
        report.content_end = report.begin;
        report.proven_end = link->sealed_end ? *link->sealed_end : report.begin;
        state.incarnation = link->incarnation;
        state.alignment = link->alignment;
        state.profile = link->profile;
        state.data_start = link->data_start;
        auto path = paths->wal(shard, link->incarnation);
        if (!path) co_return runtime::failure(path.error());
        auto handle = budget.try_reserve(limits.metadata.execution_bytes);
        if (!handle) co_return runtime::failure(handle.error());
        if (auto held = handle->try_acquire_handles(1); !held)
            co_return runtime::failure(held.error());
        if (
          auto inspected = co_await inspect_local_path(
            files, spec.root, *path, runtime::file_kind::regular, work);
          !inspected)
            co_return runtime::failure(inspected.error());
        auto opened = co_await files.open(*path, {});
        if (!opened) co_return runtime::failure(opened.error());
        auto file = std::move(*opened);
        runtime::first_failure failed;
        bool stopped = false;
        std::unique_ptr<scan_reader> reader;
        try {
            do {
                auto size = co_await file.size();
                if (!size) {
                    failed.observe(size);
                    break;
                }
                report.file_bytes = *size;
                if (
                  (link->sealed_end && link->sealed_end->value() > *size)
                  || report.begin.value() > *size) {
                    failed.observe(detail::path_error(errc::wrong_context));
                    break;
                }
                auto end = link->sealed_end ? *link->sealed_end
                                            : runtime::file_position{*size};
                // Past a live bound nothing is read; what the file does not
                // reach yet is unwritten.
                if (bounded)
                    end = runtime::file_position{std::min(
                      {end.value(),
                       limits.live_end->position().value(),
                       *size})};
                // A live bound below where the scan begins leaves nothing of
                // the file content yet; a cutoff past a rotated file's sealed
                // end, which the chain walk refuses, leaves none either.
                if (report.begin > end) {
                    report.stop = wal_scan_stop::torn;
                    break;
                }
                std::optional<detail::wal_head_content> content;
                if (head && !bounded) {
                    state.reset(report.begin);
                    auto found = co_await detail::scan_wal_head_content(
                      file, budget, state, report.begin, end, limits, work);
                    if (!found) {
                        failed.observe(found);
                        break;
                    }
                    content = *found;
                    end = content->end;
                }
                auto made = scan_reader::make(
                  file, budget, report.begin, end, limits.reader);
                if (!made) {
                    failed.observe(made);
                    break;
                }
                reader = std::move(*made);
                auto write_end = report.begin;
                auto stamp = link->data_start;
                for (;;) {
                    auto slot = co_await reader->next(work);
                    if (!slot) {
                        failed.observe(slot);
                        break;
                    }
                    if (slot->kind != scan_slot_kind::object) {
                        report.cause = slot->cause;
                        report.stop = slot->kind == scan_slot_kind::end
                                        ? wal_scan_stop::end
                                      : slot->kind == scan_slot_kind::zero
                                        ? wal_scan_stop::unwritten
                                      : slot->kind == scan_slot_kind::torn
                                        ? wal_scan_stop::torn
                                      : slot->kind == scan_slot_kind::corrupt
                                        ? wal_scan_stop::corrupt
                                        : wal_scan_stop::malformed;
                        if (content && slot->kind == scan_slot_kind::end) {
                            report.stop = content->stop;
                            report.cause = content->cause;
                        }
                        break;
                    }
                    auto bytes = reader->object();
                    if (!bytes) {
                        failed.observe(bytes);
                        break;
                    }
                    state.reset(slot->position);
                    bytes::fragmented_buffer_parser input{std::move(*bytes)};
                    auto memory = codec::reserve_decode_input(
                      input,
                      work.policy(),
                      {byte_count{
                         slot->prefix->encoded_bytes().value()
                         + limits.working_bytes.value()},
                       limits.decode_metadata_bytes,
                       limits.metadata.charge},
                      {},
                      codec::input_boundary::complete);
                    if (!memory) {
                        failed.observe(
                          detail::path_error(memory.error().code()));
                        break;
                    }
                    auto decoded = co_await decode_wal_prepare_resolved(
                      input,
                      resolver,
                      *memory,
                      work,
                      {.origin = slot->position.value()},
                      codec::input_boundary::complete);
                    if (state.failure) {
                        failed.observe(*state.failure);
                        break;
                    }
                    const auto begin = local_wal_cursor::make(
                      link->incarnation, slot->position);
                    const auto after = local_wal_cursor::make(
                      link->incarnation,
                      runtime::file_position{
                        slot->position.value()
                        + slot->prefix->encoded_bytes().value()});
                    if (!begin || !after) {
                        failed.observe(detail::path_error(errc::out_of_range));
                        break;
                    }
                    std::optional<wal_target_resolution> resolution;
                    if (decoded)
                        resolution = wal_target_resolution::resolved;
                    else if (state.claims && state.refused)
                        resolution = state.refused;
                    if (!resolution) {
                        const auto code = decoded.error().code();
                        if (
                          code == errc::unsupported_format
                          || code == errc::resource_exhausted
                          || code == errc::aborted
                          || code == errc::invalid_argument) {
                            failed.observe(detail::path_error(code));
                            break;
                        }
                        report.cause = decoded.error();
                        report.stop = state.foreign ? wal_scan_stop::foreign
                                                    : detail::wal_decode_stop(
                                                        decoded.error());
                        break;
                    }
                    const auto certified
                      = state.claims->stamps.wal_certified_end;
                    if (certified < stamp) {
                        report.cause = codec::error{
                          errc::malformed_data,
                          static_cast<std::uint16_t>(
                            codec::format_family::wal_prepare),
                          0,
                          slot->position.value()};
                        report.stop = wal_scan_stop::malformed;
                        break;
                    }
                    stamp = certified;
                    report.proven_end = std::max(report.proven_end, certified);
                    std::optional<codec::immutable_object_digest> digest;
                    if (decoded && limits.digests) {
                        auto exact = reader->object();
                        if (!exact) {
                            failed.observe(exact);
                            break;
                        }
                        auto hashed = co_await detail::hash_exact(
                          *exact, work, {.origin = slot->position.value()});
                        if (!hashed) {
                            failed.observe(
                              detail::path_error(hashed.error().code()));
                            break;
                        }
                        digest = *hashed;
                    }
                    const wal_scanned_prepare scanned{
                      *begin,
                      *after,
                      *resolution,
                      *state.claims,
                      decoded ? &decoded->value : nullptr,
                      decoded ? &*state.target : nullptr,
                      digest,
                      false,
                      state.data_start};
                    auto proceed = co_await visit_prepare(scanned);
                    if (!proceed) {
                        failed.observe(proceed);
                        break;
                    }
                    if (auto moved = reader->advance(); !moved) {
                        failed.observe(moved);
                        break;
                    }
                    report.content_end = reader->position();
                    if (state.claims->stamps.ends_write)
                        write_end = report.content_end;
                    ++report.prepares;
                    if (*resolution != wal_target_resolution::resolved)
                        ++report.unresolved;
                    if (!*proceed) {
                        stopped = true;
                        break;
                    }
                }
                // A head whose content the first pass proved whole, but whose
                // decode stopped inside a write, ends where that write began.
                if (
                  content && !stopped && !failed.failed()
                  && report.content_end != content->end)
                    report.content_end = write_end;
                if (
                  head && !bounded && limits.prove && !stopped
                  && !failed.failed()
                  && report.content_end.value() < report.file_bytes) {
                    co_await reader->close();
                    reader.reset();
                    auto probe = scan_reader::make(
                      file,
                      budget,
                      report.content_end,
                      runtime::file_position{report.file_bytes},
                      limits.reader);
                    if (!probe) {
                        failed.observe(probe);
                        break;
                    }
                    reader = std::move(*probe);
                    auto proved = co_await detail::probe_wal_head(
                      *reader, state, limits, work, report, visit_prepare);
                    if (!proved) {
                        failed.observe(proved);
                        break;
                    }
                    if (!*proved) {
                        stopped = true;
                        break;
                    }
                }
                if (
                  failed.failed() || stopped || !link->sealed_end || bounded
                  || report.stop != wal_scan_stop::end
                  || report.file_bytes == link->sealed_end->value())
                    break;
                report.slack = byte_count{
                  report.file_bytes - link->sealed_end->value()};
                co_await reader->close();
                reader.reset();
                const auto first = std::min(
                  report.file_bytes,
                  link->sealed_end->value()
                    + limits.reader.window_bytes.value());
                auto probe = scan_reader::make(
                  file,
                  budget,
                  *link->sealed_end,
                  runtime::file_position{first},
                  limits.reader);
                if (!probe) {
                    failed.observe(probe);
                    break;
                }
                reader = std::move(*probe);
                auto slot = co_await reader->next(work);
                if (!slot) {
                    failed.observe(slot);
                    break;
                }
                report.nonzero_slack = slot->kind != scan_slot_kind::zero;
            } while (false);
        } catch (...) {
            failed.observe(std::current_exception());
        }
        if (reader) {
            co_await reader->close();
            reader.reset();
        }
        try {
            failed.observe(co_await file.close());
        } catch (...) {
            failed.observe(std::current_exception());
        }
        if (failed.failed()) {
            auto error = failed.outcome();
            co_return runtime::failure(error.error());
        }
        ++output.files;
        output.prepares += report.prepares;
        output.unresolved += report.unresolved;
        const bool corrupt = !last && !stopped
                             && report.stop != wal_scan_stop::end;
        if (auto seen = co_await visit_file(report); !seen)
            co_return runtime::failure(seen.error());
        if (stopped) co_return output;
        if (corrupt) {
            output.verdict = wal_scan_verdict::corrupt;
            output.complete = true;
            co_return output;
        }
        if (last) {
            auto content = local_wal_cursor::make(
              link->incarnation, report.content_end);
            if (!content)
                co_return runtime::failure(
                  detail::path_error(errc::out_of_range));
            output.content_end = *content;
        }
        if (bounded) break;
    }
    output.complete = true;
    co_return output;
}

namespace detail {
// Whether `order`, indices sorted by the canonical order of the segment
// `segment_of(index)` names, names each segment once.
template<typename Order, typename SegmentOf>
[[nodiscard]] bool
segments_distinct(const Order& order, const SegmentOf& segment_of) noexcept {
    for (std::size_t i = 1; i < order.size(); ++i)
        if (segment_of(order[i - 1]) == segment_of(order[i])) return false;
    return true;
}
} // namespace detail

// One target a catalog resolves: its independent descriptor and header.
struct local_wal_target_entry final {
    local_segment_descriptor descriptor;
    segment_header header;
};
// What a catalog of `count` targets reserves when it is made: its
// resolutions and its canonical order.
[[nodiscard]] inline runtime::result<byte_count> local_wal_target_catalog_bytes(
  const workload_budget& budget, std::size_t count) {
    return chunked_tables_charge(
      budget,
      {{count, sizeof(std::optional<wal_target>)},
       {count, sizeof(std::uint32_t)}});
}
// Resolves claimed targets against a caller-supplied catalog of expected
// descriptors and headers, which names each segment once. A claim outside the
// catalog is unknown; a catalog entry missing from every device, or on an
// unavailable device, is an error. Backend, ownership, devices, catalog, budget
// and work outlive this object and the scan using it.
template<runtime::file_system_backend Backend, local_directory_owner Owner>
class local_wal_target_catalog final {
public:
    using entry = local_wal_target_entry;
    [[nodiscard]] static runtime::result<
      std::unique_ptr<local_wal_target_catalog>>
    make(
      Backend& files,
      Owner& ownership,
      std::span<const local_device_spec> devices,
      std::uint32_t shard,
      table_view<entry> catalog,
      workload_budget& budget,
      local_store_io_limits limits,
      codec::cooperative_work& work) {
        const auto charged = local_wal_target_catalog_bytes(
          budget, catalog.size());
        if (!charged) return runtime::failure(charged.error());
        auto reservation = budget.try_reserve(*charged);
        if (!reservation) return runtime::failure(reservation.error());
        auto output = std::unique_ptr<local_wal_target_catalog>(
          new local_wal_target_catalog(
            files,
            ownership,
            devices,
            shard,
            catalog,
            budget,
            limits,
            work,
            std::move(*reservation)));
        output->resolved_.reserve(catalog.size());
        output->order_.reserve(catalog.size());
        for (std::size_t i = 0; i != catalog.size(); ++i) {
            output->resolved_.emplace_back();
            output->order_.push_back(static_cast<std::uint32_t>(i));
        }
        std::sort(
          output->order_.begin(),
          output->order_.end(),
          [&catalog](std::uint32_t a, std::uint32_t b) {
              return catalog[a].descriptor.segment.canonical_less(
                catalog[b].descriptor.segment);
          });
        if (!detail::segments_distinct(
              output->order_,
              [&catalog](std::uint32_t index) -> const segment_context& {
                  return catalog[index].descriptor.segment;
              }))
            return runtime::failure(detail::path_error(errc::invalid_argument));
        return output;
    }

    // The index of the entry that names `segment`, when one does.
    [[nodiscard]] std::optional<std::uint32_t>
    find(const segment_context& segment) const noexcept {
        const auto at = std::lower_bound(
          order_.begin(),
          order_.end(),
          segment,
          [this](std::uint32_t index, const segment_context& wanted) {
              return catalog_[index].descriptor.segment.canonical_less(wanted);
          });
        if (at == order_.end() || catalog_[*at].descriptor.segment != segment)
            return std::nullopt;
        return *at;
    }
    seastar::future<runtime::result<std::optional<wal_target>>>
    operator()(const segment_context& claimed) {
        const auto at = find(claimed);
        if (!at) co_return std::optional<wal_target>{};
        const auto i = *at;
        if (!resolved_[i]) {
            auto located = co_await resolve_local_segment(
              files_,
              ownership_,
              devices_,
              shard_,
              catalog_[i].descriptor,
              catalog_[i].header,
              budget_,
              limits_,
              work_);
            if (!located) co_return runtime::failure(located.error());
            resolved_[i] = make_wal_target(*located);
        }
        co_return resolved_[i];
    }
    // Entry `index` as the caller already located it through
    // resolve_local_segment: it is not resolved again.
    [[nodiscard]] runtime::result<void>
    located(std::size_t index, const wal_target& value) noexcept {
        if (index >= catalog_.size())
            return runtime::failure(detail::path_error(errc::invalid_argument));
        const auto& descriptor = catalog_[index].descriptor;
        if (
          value.segment != descriptor.segment
          || value.alignment != descriptor.alignment
          || value.profile != descriptor.profile)
            return runtime::failure(detail::path_error(errc::wrong_context));
        resolved_[index] = value;
        return {};
    }

private:
    local_wal_target_catalog(
      Backend& files,
      Owner& ownership,
      std::span<const local_device_spec> devices,
      std::uint32_t shard,
      table_view<entry> catalog,
      workload_budget& budget,
      local_store_io_limits limits,
      codec::cooperative_work& work,
      workload_reservation reservation) noexcept
      : files_(files)
      , ownership_(ownership)
      , devices_(devices)
      , shard_(shard)
      , catalog_(catalog)
      , budget_(budget)
      , limits_(limits)
      , work_(work)
      , reservation_(std::move(reservation)) {}
    Backend& files_;
    Owner& ownership_;
    std::span<const local_device_spec> devices_;
    std::uint32_t shard_;
    table_view<entry> catalog_;
    workload_budget& budget_;
    local_store_io_limits limits_;
    codec::cooperative_work& work_;
    workload_reservation reservation_;
    seastar::chunked_vector<std::optional<wal_target>> resolved_;
    seastar::chunked_vector<std::uint32_t> order_;
};

} // namespace kwaque::storage
