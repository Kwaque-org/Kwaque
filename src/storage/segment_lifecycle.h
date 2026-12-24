#pragma once

#include "src/base/allocation.h"
#include "src/base/error.h"
#include "src/base/invariant.h"
#include "src/base/units.h"
#include "src/codec/cooperative.h"
#include "src/codec/limits.h"
#include "src/model/position.h"
#include "src/runtime/deadline_wheel.h"
#include "src/runtime/deadlines.h"
#include "src/runtime/error.h"
#include "src/runtime/file.h"
#include "src/runtime/file_error.h"
#include "src/runtime/file_position.h"
#include "src/runtime/first_failure.h"
#include "src/runtime/shard_affinity.h"
#include "src/runtime/task_scope.h"
#include "src/runtime/time.h"
#include "src/runtime/waiting.h"
#include "src/storage/checkpoint.h"
#include "src/storage/device_latch.h"
#include "src/storage/device_placement.h"
#include "src/storage/footer_format.h"
#include "src/storage/format_context.h"
#include "src/storage/format_size.h"
#include "src/storage/fragment_table.h"
#include "src/storage/local_append.h"
#include "src/storage/local_discovery.h"
#include "src/storage/local_generation.h"
#include "src/storage/local_id_allocator.h"
#include "src/storage/local_metadata.h"
#include "src/storage/local_paths.h"
#include "src/storage/local_spares.h"
#include "src/storage/local_store_config.h"
#include "src/storage/page_cache.h"
#include "src/storage/recovery_merge.h"
#include "src/storage/recovery_seal.h"
#include "src/storage/retention.h"
#include "src/storage/retry_lookup.h"
#include "src/storage/retry_summary.h"
#include "src/storage/sealed_expectation.h"
#include "src/storage/sealed_format.h"
#include "src/storage/segment_data.h"
#include "src/storage/segment_immutable.h"
#include "src/storage/segment_reader.h"
#include "src/storage/segment_run.h"
#include "src/storage/segment_scan.h"
#include "src/storage/segment_seal.h"
#include "src/storage/segment_writer.h"
#include "src/storage/segment_writer_state.h"
#include "src/storage/sparse_index.h"
#include "src/storage/sparse_index_owner.h"
#include "src/storage/unsealed_bytes.h"
#include "src/storage/workload_budget.h"
#include "src/storage/zero_fill.h"

#include <seastar/core/abort_source.hh>
#include <seastar/core/chunked_vector.hh>
#include <seastar/core/condition-variable.hh>
#include <seastar/core/coroutine.hh>
#include <seastar/core/future.hh>
#include <seastar/core/semaphore.hh>
#include <seastar/core/shared_future.hh>
#include <seastar/core/shared_ptr.hh>
#include <seastar/coroutine/maybe_yield.hh>
#include <seastar/util/defer.hh>
#include <seastar/util/noncopyable_function.hh>

#include <boost/intrusive/list.hpp>

#include <algorithm>
#include <array>
#include <bit>
#include <cstddef>
#include <cstdint>
#include <exception>
#include <iterator>
#include <memory>
#include <new>
#include <optional>
#include <span>
#include <utility>
#include <variant>
#include <vector>

namespace kwaque::storage {

// The local life of one segment, as its owner on this shard keeps it.
enum class segment_life : std::uint8_t {
    // Files made; waits for activation, holding no writer or reservation.
    prepared,
    // Files being made, or opened to be written; nothing appended yet.
    creating,
    // Appended to and read.
    writable,
    // Its seal runs: appended to no more, read as before.
    sealing,
    // Published sealed: read through its generation.
    sealed,
    // Found unsealed by a restart: never appended again here.
    recovering,
    // Something of it failed here. Nothing reopens it in this process.
    failed,
    // Being removed.
    deleting,
};

// What changes a segment. Appends and reads overlap all of these; one runs
// at a time per segment, the next waiting or joining the same request.
enum class segment_transition : std::uint8_t {
    seal,
    index_publication,
    deletion,
    close,
};

[[nodiscard]] constexpr bool segment_appends(segment_life life) noexcept {
    return life == segment_life::writable;
}
// Whether a new session may enter; one already in reads on to its bound.
[[nodiscard]] constexpr bool
segment_admits_readers(segment_life life) noexcept {
    return life == segment_life::writable || life == segment_life::sealing
           || life == segment_life::sealed;
}
// Asked again when a waiting change's turn comes: it may have become moot.
[[nodiscard]] constexpr bool
segment_admits(segment_life life, segment_transition change) noexcept {
    switch (change) {
    case segment_transition::seal:
        return life == segment_life::writable;
    case segment_transition::index_publication:
        return life == segment_life::sealed;
    case segment_transition::deletion:
        // A writable segment is detached first, and one whose seal runs is
        // sealed or failed when its turn comes.
        return life == segment_life::sealed || life == segment_life::recovering
               || life == segment_life::failed
               || life == segment_life::prepared;
    case segment_transition::close:
        return true;
    }
    return false;
}

inline constexpr std::uint32_t maximum_open_sealed_segments = 256;
// Each open sealed segment's index reads through its root and at most one it
// gave up: the shard's index roots have two places for each.
static_assert(maximum_resident_index_roots == 2 * maximum_open_sealed_segments);
inline constexpr std::uint32_t maximum_concurrent_seals = 16;
inline constexpr std::uint32_t maximum_concurrent_creations = 8;
inline constexpr std::uint32_t maximum_concurrent_deletions = 4;
inline constexpr std::uint32_t maximum_deleting_segments = 256;

struct segment_table_config final {
    // Segments holding a writer's handles and staging. Twice as many may be
    // taken in as recovering; creation and activation wait while either is
    // full.
    std::uint32_t maximum_writable{1024};
    // Sealed segments kept open for readers; one more evicts the least recently
    // used idle one, or waits in arrival order.
    std::uint32_t maximum_open_sealed{64};
    // Seals in progress. The rest wait in the order they were asked for.
    std::uint32_t maximum_seals{4};
    // Segments prepared and not yet activated: their files are made and
    // they hold nothing else. They do not count among the writable.
    std::uint32_t maximum_prepared{1024};
    // Concurrent file creations; one more waits in arrival order.
    std::uint32_t maximum_creations{2};
    // Removals that take files away at once. The rest wait their turn,
    // drained and under their deleting name.
    std::uint32_t maximum_deletions{1};
    // Removed data files kept per device as spares for new segments, at most
    // maximum_segment_spares. Zero unlinks every one.
    std::uint32_t maximum_spares{default_segment_spares};
    // Segments being removed that the table holds an owner for; one more waits
    // in arrival order. A failed segment's removal keeps its earlier place.
    std::uint32_t maximum_deleting{16};
    // The most segments one restart's catalog lists; beyond the unsealed, room
    // for sealed segments a start would still look for.
    std::uint32_t maximum_restart_catalog{
      static_cast<std::uint32_t>(maximum_recovery_catalog)};
    // The stride of every index this shard feeds and opens.
    sparse_index_stride stride{};
    segment_run_limits runs{};
    byte_count feed_bytes{8_MiB};
    std::uint64_t feed_linger_nanoseconds{default_feed_linger_nanoseconds};
    local_store_io_limits metadata{};
    segment_scan_limits scan{};
    // What a failed segment's seal reads the WAL under (recovery_merge_limits).
    wal_scan_limits wal_scan{};
    byte_count seal_write_bytes{detail::recovery_write_bytes};
    local_reader_limits readers{};
    codec::limits policy{codec::limits::defaults()};
    // Bytes a crash restart's recovered seals would walk: above it, the largest
    // untold appending segment of at least minimum_restart_roll_bytes is told
    // to roll (restart_bound).
    byte_count unsealed_target{default_unsealed_target};

    [[nodiscard]] runtime::result<void> validate() const noexcept {
        if (
          unsealed_target.value() == 0 || maximum_writable == 0
          || maximum_writable > maximum_local_append_segments
          || maximum_open_sealed == 0
          || maximum_open_sealed > maximum_open_sealed_segments
          || maximum_seals == 0 || maximum_seals > maximum_concurrent_seals
          || maximum_creations == 0
          || maximum_creations > maximum_concurrent_creations
          || maximum_creations > maximum_writable
          || maximum_prepared > maximum_local_append_segments
          || maximum_deletions == 0
          || maximum_deletions > maximum_concurrent_deletions
          || maximum_deleting < maximum_deletions
          || maximum_deleting > maximum_deleting_segments
          || maximum_spares > maximum_segment_spares || feed_bytes.value() == 0
          || maximum_restart_catalog > maximum_recovery_catalog
          || listed_unsealed() >= maximum_restart_catalog
          || !detail::valid_recovery_write_bytes(seal_write_bytes))
            return runtime::failure(detail::path_error(errc::invalid_argument));
        if (auto valid = runs.validate(); !valid) return valid;
        if (auto valid = metadata.validate(); !valid) return valid;
        if (auto valid = scan.validate(); !valid) return valid;
        if (auto valid = wal_scan.validate(); !valid) return valid;
        return readers.validate();
    }
    // What the writers' budget is asked for; check it with
    // validate_segment_handles() before creating any owner.
    [[nodiscard]] constexpr segment_handle_demand
    handle_demand(std::uint32_t reserved = 0) const noexcept {
        return {maximum_writable, maximum_creations, reserved, maximum_seals};
    }
    [[nodiscard]] constexpr std::uint64_t listed_unsealed() const noexcept {
        return std::uint64_t{2} * maximum_writable + maximum_prepared
               + maximum_deleting;
    }
    // Room for sealed segments a start would look for; nonzero once validated.
    [[nodiscard]] constexpr std::uint32_t restart_headroom() const noexcept {
        return maximum_restart_catalog
               - static_cast<std::uint32_t>(std::min<std::uint64_t>(
                 listed_unsealed(), maximum_restart_catalog));
    }
    // The most marks of sealed segments a start would still look for.
    [[nodiscard]] constexpr std::uint32_t restart_marks() const noexcept {
        return restart_headroom() + 2 * maximum_writable;
    }
};

// Fixed, made with its keeper: keeping and dropping marks allocate nothing.
using unpassed_restart_marks = fragment_table<restart_mark>;
static_assert(
  default_resident_index_roots
  == 2 * segment_table_config{}.maximum_open_sealed);

// A segment to create, as its owner of segments supplies it.
struct segment_creation final {
    local_segment_descriptor descriptor;
    // Where it starts in its range, from its owner's record.
    model::range_logical_end logical_origin;
    // None lets the device table choose; a named one must be eligible.
    std::optional<device_store_id> device;
    // Its retry object is reserved by the table and need not be given.
    segment_writer_config writer;
    // No batch it takes may have an append time below this: the newest its
    // range's earlier segments took. A range's first segment has none.
    runtime::wall_time append_floor{1};
    // Readers already counted on it: its runs are kept for that many reads.
    std::uint32_t readers{0};
};

// A segment's failure, judged from its error as the device table judges it
// (device_verdict_of()), never from rethrowing it.
enum class segment_failure_kind : std::uint8_t {
    // Its device failed (fails_device()): the device table sets the device
    // aside, and the segment is sealed at the next start.
    device,
    // Its device ran out of space or quota (refuses_space()): sealed where
    // it is, once a sample shows room.
    space,
    // Its own: descriptors exhausted, or its memory or work refused, ended
    // or closed. Sealed where it is.
    own,
    // No failure an operation expects: the process ends.
    internal,
};
[[nodiscard]] inline segment_failure_kind
classify_segment_failure(const runtime::first_failure& failure) noexcept {
    const auto error = detail::recognized(failure);
    if (!error) return segment_failure_kind::internal;
    if (fails_device(*error)) return segment_failure_kind::device;
    if (refuses_space(*error)) return segment_failure_kind::space;
    const auto found = runtime::file_detail(*error);
    if (
      found == runtime::file_failure_detail::descriptor_limit
      || found == runtime::file_failure_detail::admission_not_dispatched)
        return segment_failure_kind::own;
    // No I/O failure reaches this: those failed their device above.
    switch (error->code()) {
    case errc::resource_exhausted:
    case errc::queue_full:
    case errc::aborted:
    case errc::closed:
    case errc::timed_out:
        return segment_failure_kind::own;
    default:
        return segment_failure_kind::internal;
    }
}
// What a failed segment left, once the append owner let it go: everything
// a seal of it may keep lies below `reported`.
struct segment_failed_boundary final {
    segment_failure_kind kind{segment_failure_kind::internal};
    // Its reported prefix once what it had accepted settled, its newest
    // durable footer, and where the WAL ended when it left the append
    // owner: above every PREPARE of it. None of them before the release.
    std::optional<local_reported_boundary> reported;
    std::optional<local_durable_boundary> durable;
    std::optional<local_wal_cursor> quiet;
    // It left the append owner and its writer let go of everything it held.
    bool released{false};
    // Where a seal that keeps all of the reported prefix ends: the prefix's
    // own end where a footer ends it; inside a run its writer held, where
    // the footer that closes that run ends. Nothing without a header.
    std::optional<runtime::file_position> sealable;
};

// Activation supplies the origin from its owner's activation record.
struct segment_activation final {
    model::range_logical_end logical_origin;
    runtime::wall_time append_floor{1};
    std::uint32_t readers{0};
};

struct segment_failed_seal final {
    // The durable decision to seal at the end asked for; nothing when the
    // layout below it could not be proved, and then where and why.
    std::optional<recovery_decision_outcome> decided;
    recovered_seal_gap gap{recovered_seal_gap::none};
    std::optional<runtime::file_position> at;
    // For a space or own failure and a recovered segment: the seal carried out.
    // For a device failure only the decision; the next start carries it out.
    std::optional<recovered_seal_outcome> sealed;
    seastar::lw_shared_ptr<const sealed_segment_expectation> expected;
    // No space for the seal or its decision, and nothing changed: asked again
    // once a sample shows room.
    bool room_wanted{false};
    runtime::first_failure failure;
};

// Its recovering publication's boundary R: a recovered seal ends at or below
// it, and the successor takes its append floor from it.
struct segment_recovered_boundary final {
    // Where R's footer ends in the file, or the data start with no footer.
    runtime::file_position file_end;
    // What R covers of the range, or the segment's origin with no footer.
    model::range_logical_end logical_end;
    // The times R carries; none with no footer.
    std::optional<boundary_times> times;
};
struct segment_recovery final {
    // As the restart left it; its recovering publication pins R (`pin`).
    recovery_target target;
    device_store_id device;
    model::range_logical_end end;
    std::optional<boundary_times> times;
    // What its seal's writer is opened with; its retry object is reserved
    // afresh for each attempt.
    segment_writer_config writer;
    // Its device was not found by the start: nothing of it is read or
    // sealed here, and it answers unavailable.
    bool set_aside{false};
};

// A seal's outcome and, once sealed, what it is opened against. The owner of
// segments keeps `expected`: the table may let a sealed owner go, and a later
// reader or removal is taken only with it.
struct segment_sealed final : segment_seal_outcome {
    seastar::lw_shared_ptr<const sealed_segment_expectation> expected;
    // Once sealed: when no later start of this shard names it, for its
    // owner of segments to keep with it.
    std::optional<restart_mark> mark;
};

struct retained_retry_facts final {
    retry_holder from{retry_holder::none};
    retry_facts facts;
};

struct segment_removal final {
    // What the authorization was found to name. Nothing is done for any
    // answer but authorized and repeated.
    authorization_verdict verdict{authorization_verdict::unknown};
    // Gone: nothing durable on this shard names it.
    bool gone{false};
    // Files removed, directory kept under its deleting name while the durable
    // checkpoint still needs it; the same request finishes it later.
    bool settling{false};
    std::uint32_t removed{0}, recycled{0};
    // Names in its directory that are no segment file: left, with the
    // directory.
    std::uint32_t foreign{0};
    // Why the attempt ended before the segment was gone. The segment stays
    // deleting, and the same request tries again.
    runtime::first_failure failure;
    // What its owners could not close without failing, the first of it:
    // the removal went on.
    runtime::first_failure debt;
};

// A segment to be followed by another, and why; each reason told once.
struct segment_roll_report final {
    segment_context segment;
    segment_roll_reasons reasons;
};
// Told on the table's shard from its own task, so it may call back into the
// table or the append owner. Must not throw; asks for nothing.
using segment_roll_sink
  = seastar::noncopyable_function<void(const segment_roll_report&) noexcept>;
// Seals waiting for a place among the sealed a restart names while the
// checkpoint cutoff is held: told when that starts and when it clears.
struct sealed_places_pressure final {
    std::uint32_t waiting{0};
    std::uint32_t places{0};
};
// Told on the table's shard; it must not throw.
using sealed_places_sink
  = seastar::noncopyable_function<void(const sealed_places_pressure&) noexcept>;

// A sealed segment republished with its index after its seal: what it is
// opened against from now on. Told as roll reports are; must not throw.
struct segment_expectation_report final {
    segment_context segment;
    seastar::lw_shared_ptr<const sealed_segment_expectation> expected;
};
using segment_expectation_sink = seastar::noncopyable_function<void(
  const segment_expectation_report&) noexcept>;

struct segment_session_request final {
    model::range_logical_end visible;
    // `visible` was already cut to what this copy holds.
    bool short_of_visibility{false};
    segment_reader_config config{};
};

class segment_table_test_access;

// The owners of this shard's segments, found by segment context: one owner
// per segment's local life, holding what exists for it in its state. Appends
// go to the append owner through target(). Not a catalog: a sealed segment
// nothing reads has no owner. A failed segment stays failed: no appends or
// new sessions, files open until its owner closes. Only remove() takes a
// segment off its device. Every provider outlives joined close().
template<
  runtime::file_system_backend Backend,
  local_directory_owner Owner,
  runtime::monotonic_clock Clock>
class segment_table;

// Carries out a durable seal decision, as execute_recovered_seal() does,
// building the index under `stride`; without index budget or sequence the
// segment is sealed and its index owed. `indexed` is the caller's.
template<
  runtime::monotonic_clock Clock,
  runtime::file_system_backend Backend,
  local_directory_owner Owner,
  typename Ids>
seastar::future<runtime::result<recovered_seal_outcome>>
execute_recovered_seal_indexed(
  Backend& files,
  Owner& ownership,
  const local_device_spec& control,
  const local_device_spec& data,
  std::uint32_t shard,
  const recovery_suffix_source& wal,
  recovery_decision_pin decision,
  workload_budget& budget,
  segment_writer_config config,
  segment_scan_limits limits,
  sparse_index_stride stride,
  Ids& ids,
  std::unique_ptr<active_sparse_index>& indexed,
  codec::cooperative_work& work,
  segment_seal_grants* grants,
  std::uint64_t* walks,
  byte_count write_bytes,
  bool* pointer) {
    indexed.reset();
    std::optional<local_object_sequence> object;
    if (const auto sequence = co_await ids.allocate_object(work)) {
        try {
            auto made = active_sparse_index::make(
              stride,
              sparse_index_capacity(
                stride,
                wal.target.descriptor.maximum_data_bytes,
                config.admission.maximum_blocks),
              budget);
            if (made) {
                indexed = std::make_unique<active_sparse_index>(
                  std::move(*made));
                object = *sequence;
            }
        } catch (const std::bad_alloc&) {
        }
    }
    if (indexed)
        co_return co_await execute_recovered_seal<Clock>(
          files,
          ownership,
          control,
          data,
          shard,
          wal,
          decision,
          budget,
          config,
          limits,
          work,
          sparse_index_seal{indexed.get(), *object},
          grants,
          walks,
          write_bytes,
          pointer);
    co_return co_await execute_recovered_seal<Clock>(
      files,
      ownership,
      control,
      data,
      shard,
      wal,
      decision,
      budget,
      config,
      limits,
      work,
      segment_no_index{},
      grants,
      walks,
      write_bytes,
      pointer);
}

template<
  runtime::file_system_backend Backend,
  local_directory_owner Owner,
  runtime::monotonic_clock Clock>
class segment_table final : public runtime::shard_affine {
public:
    using writer_type = segment_writer<Backend, Owner, Clock>;
    using append_type = local_append<Backend, Owner, Clock>;
    using checkpoint_type = local_checkpoint<Backend, Owner, Clock>;
    using allocator_type = local_id_allocator<Backend, Owner>;
    using index_type = sealed_sparse_index<Backend, Owner>;

    struct providers final {
        Backend& files;
        Owner& ownership;
        // The stores a segment may be on; borrowed until joined close().
        std::span<const local_device_spec> devices;
        std::uint32_t shard;
        append_type& append;
        checkpoint_type* checkpoint;
        allocator_type& ids;
        page_cache& cache;
        sparse_index_residency& residency;
        sparse_index_rebuild_limit& rebuilds;
        // Funds writers, the indexes they feed and the table itself.
        workload_budget& writing;
        // Funds cached runs, generations and what readers use of an index.
        workload_budget& reading;
        // Funds the rebuild of an index that is owed.
        workload_budget& rebuilding;
        // Chooses new segments' devices and keeps the shard's share; outlives
        // close.
        device_table* placement{nullptr};
        // For sealing failed segments while running; both outlive joined
        // close().
        const local_control_owner<Backend, Owner>* control{nullptr};
        recovery_decision_log<Backend, Owner>* decisions{nullptr};
        // The shard's zeros, lent to every writer made here; required of a
        // table that makes segments with a window.
        zero_chunk_ptr zeros{};
    };

    [[nodiscard]] static runtime::result<std::unique_ptr<segment_table>>
    make(providers given, segment_table_config config) {
        if (auto valid = config.validate(); !valid)
            return runtime::failure(valid.error());
        if (given.devices.size() > maximum_local_devices)
            return runtime::failure(detail::path_error(errc::invalid_argument));
        const auto recent = recent_owners(config);
        const auto capacity = owner_capacity(config);
        const auto owned = owned_charge(given.writing, given.reading, config);
        if (!owned) return runtime::failure(owned.error());
        // Every data device's latch, made with the table: a removal step
        // that fails its device always finds it to keep the failure in.
        for (const auto& spec : given.devices)
            if (spec.stores_data())
                if (
                  auto latch = given.append.device_latch_of(
                    spec.owner.device());
                  !latch)
                    return runtime::failure(latch.error());
        auto held = given.writing.try_reserve(owned->writing);
        if (!held) return runtime::failure(held.error());
        auto companions = given.reading.try_reserve(owned->reading);
        if (!companions) return runtime::failure(companions.error());
        try {
            // Before the table exists: nothing unjoined is left behind.
            std::vector<std::unique_ptr<owner>> owners;
            owners.reserve(capacity);
            seastar::chunked_vector<std::optional<quiet_mark>> quiet;
            quiet.reserve(recent);
            for (std::size_t i = 0; i != recent; ++i)
                quiet.emplace_back();
            // Every seal slot's grants, before any segment is written.
            std::vector<segment_seal_grants> sealing(config.maximum_seals);
            for (auto& slot : sealing)
                if (
                  auto filled = slot.fill(given.writing, config.metadata);
                  !filled)
                    return runtime::failure(filled.error());
            auto restart_marks = unpassed_restart_marks::make(
              config.restart_marks());
            return std::unique_ptr<segment_table>{new segment_table(
              given,
              config,
              std::move(*held),
              std::move(*companions),
              std::move(owners),
              std::move(quiet),
              std::move(sealing),
              std::move(restart_marks))};
        } catch (const std::bad_alloc&) {
            return runtime::failure(
              detail::path_error(errc::resource_exhausted));
        }
    }
    segment_table(const segment_table&) = delete;
    segment_table& operator=(const segment_table&) = delete;
    // What each owner the table may hold costs it, reserved when it is
    // made: the owner, and the two root lists of the sealed expectation it
    // may keep, of at most four roots each.
    [[nodiscard]] static runtime::result<byte_count>
    owner_charge(const workload_budget& budget) noexcept {
        byte_count total{};
        for (const auto request :
             {sizeof(owner),
              maximum_publication_roots * sizeof(local_bundle_context),
              maximum_publication_roots * sizeof(local_root_reference)}) {
            const auto charge = budget.allocation_charge(byte_count{request});
            if (!charge) return runtime::failure(charge.error());
            total = byte_count{total.value() + charge->value()};
        }
        return total;
    }
    // What make() reserves: of `writing`, the table, an owner for each
    // segment it may hold, its quiet and restart marks and every seal
    // slot's grants; of `reading`, a run feed and a sealed index for each
    // owner that may hold one (recent_owners()).
    struct table_charge final {
        byte_count writing, reading;
    };
    // What the table's marks of sealed segments a start would still look for
    // take of `writing`: within the reservation table_charge::writing counts,
    // and the only part of it the restart catalog sizes.
    [[nodiscard]] static runtime::result<byte_count> marks_charge(
      const workload_budget& writing, const segment_table_config& config) {
        return unpassed_restart_marks::charge(writing, config.restart_marks());
    }
    [[nodiscard]] static runtime::result<table_charge> charge(
      const workload_budget& writing,
      const workload_budget& reading,
      const segment_table_config& config) {
        if (auto valid = config.validate(); !valid)
            return runtime::failure(valid.error());
        const auto owned = owned_charge(writing, reading, config);
        if (!owned) return runtime::failure(owned.error());
        const auto held = writing.reservation_charge(owned->writing);
        const auto companions = reservation_cost(reading, owned->reading);
        const auto grants = segment_seal_grants::charge(
          writing, config.metadata);
        if (!held) return runtime::failure(held.error());
        if (!companions) return runtime::failure(companions.error());
        if (!grants) return runtime::failure(grants.error());
        return table_charge{
          byte_count{
            held->value() + config.maximum_seals * grants->bytes.value()},
          *companions};
    }
    // The most the table's reads hold of `reading` at once beside that, with a
    // cache of `load_slots` and `streams` consume streams:
    // - each sealed segment kept open: its generation with its roots, the pin
    //   the table keeps of it, and the two roots its index may have open;
    // - in each load slot the largest of what runs in one: a run's check; an
    //   index or retry page's read under a pin of its root; an index root's
    //   opening; or a sealed segment's, for its first reader or for a removal
    //   that proves it and keeps nothing open;
    // - in each seal slot the opening of the segment it sealed, for readers
    //   that came before the seal;
    // - for each stream the pins of its session and of its fetch, of a
    //   generation and of a root.
    [[nodiscard]] static runtime::result<workload_charge> reads_charge(
      const workload_budget& reading,
      const segment_table_config& config,
      std::uint32_t load_slots,
      std::uint32_t streams) {
        const auto generation = local_sealed_generation_charge(
          reading, index_type::maximum_root_pages);
        const auto root = local_root_charge(
          reading, local_root_kind::index, index_type::maximum_root_pages);
        const auto pin = reservation_units(reading, local_pin_bytes);
        const auto run = segment_runs::load_charge(reading, config.runs);
        const auto page = local_root_page_charge(reading, config.metadata);
        const auto root_opening = local_root_opening_charge(
          reading, config.metadata);
        const auto opening = local_generation_opening_charge(
          reading, config.metadata);
        for (const auto* part :
             {&generation, &root, &pin, &run, &page, &root_opening, &opening})
            if (!*part) return runtime::failure(part->error());
        const auto kept = *generation + *pin + 2 * *root;
        const auto loading = either(
          {*run, *pin + *page, *root_opening, *generation + *pin + *opening});
        return config.maximum_open_sealed * kept + load_slots * loading
               + config.maximum_seals * *opening
               + std::uint64_t{stream_pins} * streams * *pin;
    }
    // The pins one consume stream may hold at once: its session's and its
    // fetch's, each of a generation and of a root.
    static constexpr std::uint32_t stream_pins = 4;
    ~segment_table() {
        assert_current();
        KWAQUE_INVARIANT(
          invariant_id{"KQ-SEGMENT-TABLE-CLOSED"},
          closed_ && owners_.empty(),
          "segment table destroyed before joined close");
    }

    [[nodiscard]] std::size_t size() const noexcept {
        assert_current();
        return owners_.size();
    }
    [[nodiscard]] std::size_t open_sealed() const noexcept {
        assert_current();
        return count(segment_life::sealed);
    }
    [[nodiscard]] std::optional<segment_life>
    life(const segment_context& context) const noexcept {
        assert_current();
        const auto* found = find(context);
        return found ? std::optional{found->life} : std::nullopt;
    }
    [[nodiscard]] std::optional<local_append_target>
    target(const segment_context& context) const noexcept {
        assert_current();
        const auto* found = find(context);
        return found && segment_appends(found->life) ? found->target
                                                     : std::nullopt;
    }
    [[nodiscard]] std::size_t
    sessions(const segment_context& context) const noexcept {
        assert_current();
        const auto* found = find(context);
        return found ? found->sessions.size() : 0;
    }
    // Readers established on a segment still appended to: its writes are fed to
    // the cache while nonzero. False when no owner with runs.
    bool
    establish(const segment_context& context, std::uint32_t readers) noexcept {
        assert_current();
        auto* found = find(context);
        if (!found || !found->runs) return false;
        found->runs->establish(readers);
        return true;
    }
    [[nodiscard]] bool fed(const segment_context& context) const noexcept {
        assert_current();
        const auto* found = find(context);
        return found && found->runs && found->runs->fed();
    }
    // Where what is durable in at least one place ends in a segment's file, as
    // its runs know it; nothing without an owner with runs.
    [[nodiscard]] std::optional<runtime::file_position>
    durable_position(const segment_context& context) const noexcept {
        assert_current();
        const auto* found = find(context);
        if (!found || !found->runs) return std::nullopt;
        if (found->life == segment_life::sealed && found->extent)
            return found->extent->coverage.bytes().end();
        return found->runs->durable_position();
    }
    // Device reads into a fed tail, over every segment; never falls.
    [[nodiscard]] std::uint64_t tail_device_reads() const noexcept {
        assert_current();
        return tail_device_reads_;
    }
    // Bound before the first seal; outlives joined close().
    void report_expectations(segment_expectation_sink sink) noexcept {
        assert_current();
        expectations_ = std::move(sink);
    }
    // What a sealed owner holds the segment to be, from its seal; nothing when
    // not sealed or unowned. A native allocation failure throws.
    [[nodiscard]] std::optional<sealed_segment_expectation>
    expectation(const segment_context& context) const {
        assert_current();
        const auto* found = find(context);
        return found && found->life == segment_life::sealed ? found->expected
                                                            : std::nullopt;
    }
    // Why the segment failed here; and what its owner could not release or
    // close without it failing the segment, the first of them.
    [[nodiscard]] runtime::first_failure
    failure(const segment_context& context) const {
        assert_current();
        const auto* found = find(context);
        return found ? found->failure : runtime::first_failure{};
    }
    [[nodiscard]] runtime::first_failure
    debt(const segment_context& context) const {
        assert_current();
        const auto* found = find(context);
        return found ? found->debt : runtime::first_failure{};
    }

    // Whether a restart would still look for the segment: the durable
    // checkpoint names it or has not passed its PREPAREs. While so it must be
    // in the catalog a start is given. Always so for an attached segment.
    [[nodiscard]] bool restart_names(const segment_context& context) const {
        assert_current();
        const auto* found = find(context);
        if (found && found->target) return checkpoint_ != nullptr;
        return named_below(
          context, found && found->quiet ? found->quiet : quiet_below(context));
    }

    [[nodiscard]] std::size_t aging() const noexcept {
        assert_current();
        return aging_;
    }
    // What a writable segment still takes before its next group.
    [[nodiscard]] runtime::result<segment_left>
    left(const segment_context& context) const {
        assert_current();
        const auto* found = find(context);
        if (!found) return failed(errc::not_found);
        if (!segment_appends(found->life)) return failed(errc::closed);
        return found->writer->left();
    }

    // Starts telling `sink` why a segment should roll; each reason once,
    // nothing sealed or created for it. Lifetimes are entries on `deadlines`.
    // Bound once, before the first segment; both outlive joined close().
    [[nodiscard]] runtime::result<void>
    report_rolls(runtime::deadlines_handle deadlines, segment_roll_sink sink) {
        assert_current();
        if (closing_ || closed_) return failed(errc::closed);
        if (!sink) return failed(errc::invalid_argument);
        if (told_ || !owners_.empty()) return failed(errc::wrong_context);
        deadlines_.emplace(deadlines);
        told_ = std::move(sink);
        runtime::result<void> spawned;
        try {
            spawned = tasks_.spawn([this] { return tell_loop(); });
        } catch (...) {
            spawned = runtime::failure(
              detail::path_error(errc::resource_exhausted));
        }
        if (!spawned) {
            told_ = segment_roll_sink{};
            deadlines_.reset();
        }
        return spawned;
    }
    // Tells `sink` of a segment's own failures after it left the append owner:
    // damage when committed data is not what a barrier made durable, otherwise
    // its failure. Bound before the first segment; outlives joined close().
    void report_failures(local_failure_sink sink) noexcept {
        assert_current();
        failures_ = std::move(sink);
    }
    // See sealed_places_pressure. Bound before the first seal; outlives
    // close().
    void report_places(sealed_places_sink sink) noexcept {
        assert_current();
        places_told_ = std::move(sink);
    }
    // A short, stalled or failed device: its writable segments are told once.
    void tell_device(device_store_id device) noexcept {
        assert_current();
        for (const auto& held : owners_)
            if (held->device->owner.device() == device)
                note(*held, segment_roll_reasons{segment_roll_reason::device});
    }

    // What only this shard knows of a segment, for retention; nothing is read.
    // An unowned sealed segment is known only by `sealed`.
    [[nodiscard]] retention_local retained(
      const segment_context& context,
      const sealed_segment_expectation* sealed = nullptr) const noexcept {
        assert_current();
        const auto* found = find(context);
        if (!found) {
            if (!sealed || !names(*sealed, context)) return {};
            return {
              byte_count{sealed->extent.file_end.value()},
              retention_need::none};
        }
        // One that is being removed goes whatever a rule says of it, and
        // holds nothing that a walk should count again.
        if (found->life == segment_life::deleting)
            return {byte_count{}, retention_need::none, true};
        if (found->life != segment_life::sealed) {
            const auto* written = found->writer ? &found->writer->progress()
                                                : nullptr;
            return {
              byte_count{
                written && *written ? (*written)->written.bytes.value() : 0},
              retention_need::unsealed};
        }
        return {
          byte_count{found->extent ? found->extent->file_end.value() : 0},
          found->sessions.size() != 0 || found->inside != 0 || found->closing
            ? retention_need::read
            : retention_need::none};
    }
    // Checks a removal authorization against what this shard holds, changing
    // nothing. Segments being created, appended to or sealed are refused; a
    // sealed one matches only its published extent; one whose seal failed after
    // publishing began matches neither until a restart reads its device.
    [[nodiscard]] authorization_verdict check_deletion(
      const deletion_authorization& supplied,
      const sealed_segment_expectation* sealed = nullptr) const noexcept {
        assert_current();
        segment_held held{
          supplied.segment,
          segment_holding::unknown,
          std::nullopt,
          std::nullopt};
        if (const auto* found = find(supplied.segment)) {
            if (found->life == segment_life::deleting) {
                held.holding = segment_holding::deleting;
                held.accepted = found->accepted;
            } else if (
              found->life == segment_life::creating
              || found->life == segment_life::writable
              || found->life == segment_life::sealing
              || found->unwritten_sealing) {
                held.holding = segment_holding::attached;
            } else if (found->life == segment_life::sealed) {
                held.holding = segment_holding::sealed;
                held.extent = found->extent;
            } else if (!maybe_sealed(*found)) {
                held.holding = segment_holding::unsealed;
            }
        } else if (sealed && names(*sealed, supplied.segment)) {
            held.holding = segment_holding::sealed;
            held.extent = sealed->extent;
        }
        return authorize_deletion(supplied, held);
    }

    // A device state change: its writable segments' owners are told once. A
    // failed device fails them: no session, seal or cut, and their admission
    // closes.
    void device_changed(const device_report& report) noexcept {
        assert_current();
        // A flag that cleared asks nothing of the segments, and a stale
        // sample says nothing of the device: it only takes no new segment.
        if (
          report.state == device_state::healthy || report.cleared
          || report.state == device_state::stale)
            return;
        if (report.state != device_state::failed) {
            // With no room left, the spares beyond what creations at once
            // can take give their space back first.
            if (report.state == device_state::low) trim_spares(report.device);
            tell_device(report.device);
            return;
        }
        const auto why = device_failure_error(report.cause);
        bool noted = false;
        for (const auto& held : owners_) {
            if (
              held->device->owner.device() != report.device
              || held->life != segment_life::writable)
                continue;
            // Told first: the segment fails here before its own writer does.
            const segment_roll_reasons device{segment_roll_reason::device};
            held->told = held->told.without(device);
            noted = keep(*held, device) || noted;
            held->failure.observe(why);
            held->life = segment_life::failed;
            held->kind = segment_failure_kind::device;
            end_lifetime(*held);
            unplace(*held);
            settle(*held);
            release(*held);
        }
        if (noted) stir();
    }
    [[nodiscard]] std::uint32_t spares(device_store_id device) const noexcept {
        assert_current();
        for (std::size_t i = 0; i != devices_.size(); ++i)
            if (devices_[i].owner.device() == device && spares_[i])
                return spares_[i]->size();
        return 0;
    }
    // What this shard's segments may still write, per device-table pool; the
    // sampler deducts it before handing out shares.
    [[nodiscard]] std::array<byte_count, maximum_local_devices>
    owed() const noexcept {
        assert_current();
        std::array<byte_count, maximum_local_devices> pools{};
        if (!placement_) return pools;
        for (const auto& held : owners_) {
            const auto pool = placement_->pool(held->device->owner.device());
            if (!pool) continue;
            // One being created, prepared or activated owes what it took of the
            // share: its files are not all there yet.
            const auto more = held->making
                                  || held->life == segment_life::creating
                                ? held->bound
                              : held->writer ? held->writer->owed()
                                             : byte_count{};
            if (const auto sum = pools[*pool].checked_add(more))
                pools[*pool] = *sum;
        }
        return pools;
    }

    // Whether a segment of `config` is promised its space a step at a time:
    // it has a creation window and extends it.
    [[nodiscard]] static bool
    steps(const segment_writer_config& config) noexcept {
        return config.preallocation_bytes.value() != 0
               && config.preallocation_extension_bytes.value() != 0;
    }
    // Chooses a new segment's device and its first promise there: its header
    // and one creation window, cut by the device's share (device_table::
    // step()), with the seal's bytes for that extent; its whole bound when it
    // takes no steps. Waits, at most one sampler pass, while the shard's
    // window has no room for it. Sets the writer's grant and creation window
    // to match, and answers the promise.
    // Nothing is taken here: its caller reads the share and the window again
    // with no wait before it takes them as the owner is made.
    seastar::future<runtime::result<byte_count>> grant(
      const local_segment_descriptor& descriptor,
      segment_writer_config& config,
      std::optional<device_store_id> named,
      seastar::abort_source* abort) {
        using output = runtime::result<byte_count>;
        const bool stepped = steps(config);
        // A first step of `window`: its extent, and what it promises.
        struct opening final {
            byte_count window, extent, promise;
        };
        const auto of = [&descriptor, &config](
                          byte_count window) -> runtime::result<opening> {
            const auto extent = writer_type::first_extent(
              descriptor, config, window);
            if (!extent) return runtime::failure(extent.error());
            const auto promised = writer_type::promise(
              descriptor, config, *extent);
            if (!promised) return runtime::failure(promised.error());
            return opening{window, *extent, *promised};
        };
        // A device is eligible when its share covers the least first step,
        // which is then cut for it; or the whole bound, with no steps.
        opening least;
        if (stepped) {
            auto first = of(writer_type::minimum_step(descriptor, config));
            if (!first) co_return output{runtime::failure(first.error())};
            least = *first;
        } else {
            auto whole = writer_type::disk_bound(descriptor, config);
            if (!whole) co_return output{runtime::failure(whole.error())};
            least.promise = *whole;
        }
        for (;;) {
            const auto chosen = placement_->choose(
              least.promise, Clock::now(), named);
            if (!chosen) co_return output{runtime::failure(chosen.error())};
            auto first = least;
            if (stepped) {
                const auto cut = of(placement_->step(
                  *chosen, config.preallocation_bytes, least.window));
                if (!cut) co_return output{runtime::failure(cut.error())};
                // A share that holds its cut step but not that step's seal
                // holds the least one.
                if (cut->promise <= placement_->share(*chosen)) first = *cut;
            }
            if (placement_->fits_window(*chosen, first.promise)) {
                config.space = segment_space_grant{
                  stepped ? placement_ : nullptr, *chosen, first.extent};
                if (stepped) {
                    const auto unit = descriptor.alignment.bytes().value();
                    config.preallocation_bytes = byte_count{
                      (first.window.value() + unit - 1) / unit * unit};
                }
                co_return output{first.promise};
            }
            runtime::waiter<void> waiting;
            if (
              auto ended = co_await placement_->await_window(waiting, abort);
              !ended)
                co_return output{runtime::failure(ended.error())};
            if (closing_) co_return output{failed(errc::closed)};
        }
    }
    // Takes in a segment a restart found unsealed: appended to no more, holding
    // nothing open. It counts among the recovering, not the writable; with no
    // place free it is kept and taken in, in order, ahead of waiting creations.
    // True when taken in now.
    [[nodiscard]] runtime::result<bool> adopt_recovered(
      const segment_recovery& recovery,
      std::optional<local_wal_cursor> head_start) {
        assert_current();
        if (closing_ || closed_) return failed(errc::closed);
        const auto& context = recovery.target.descriptor.segment;
        if (find(context) || waiting_adoption(context))
            return failed(errc::already_exists);
        if (!recovery.set_aside && !recovery.target.placement)
            return failed(errc::invalid_argument);
        const auto* on = store(recovery.device);
        if (!on) return failed(errc::wrong_context);
        auto place = runtime::try_get_units(adoptable_, 1);
        if (place) {
            auto* made = insert(context, *on, segment_life::recovering);
            if (!made) return failed(errc::resource_exhausted);
            recovered_as(*made, recovery, head_start);
            made->held.adoptable = std::move(*place);
            settle(*made);
            told_recovered(*made);
            return true;
        }
        // Kept in the reservation the kept ones share. A lent row comes back as
        // a checkpoint passes its mark.
        if (rows_lent_ != 0) ask_release();
        const auto each = owner_charge(writing_);
        if (!each) return failed(each.error().code());
        if (
          auto held = detail::hold_more(adopting_held_, writing_, *each); !held)
            return runtime::failure(held.error());
        try {
            auto made = std::make_unique<owner>(
              context, *on, segment_life::recovering);
            made->sessions.watch(&reads_ended, this);
            recovered_as(*made, recovery, head_start);
            adoptions_.push_back(std::move(made));
        } catch (const std::bad_alloc&) {
            return failed(errc::resource_exhausted);
        }
        // Once it is in the list: the task looks at the list before it
        // first waits.
        if (!taking_in_) {
            runtime::result<void> spawned;
            try {
                spawned = tasks_.spawn([this] { return take_in(); });
            } catch (...) {
                spawned = failed(errc::resource_exhausted);
            }
            if (!spawned) {
                adoptions_.pop_back();
                return runtime::failure(spawned.error());
            }
            taking_in_ = true;
        }
        return false;
    }
    [[nodiscard]] std::optional<segment_recovered_boundary>
    recovered_boundary(const segment_context& context) const noexcept {
        assert_current();
        const auto* found = find(context);
        if (
          !found || found->life != segment_life::recovering || !found->recovered
          || found->set_aside)
            return std::nullopt;
        return segment_recovered_boundary{
          recovered_end(*found), found->recovered_end, found->recovered_times};
    }
    // A data device the start set aside: nothing is placed on it, and sessions,
    // lookups and seals of segments taken in there stop unavailable, as do
    // removals there when it is not there (is_gone()); one that failed keeps
    // its latched failure. Told before the first segment is taken in or
    // created.
    void set_aside(
      device_store_id device, const runtime::operation_error& why) noexcept {
        assert_current();
        const bool gone = device_verdict_of(why).cause == device_failure::gone;
        for (std::size_t i = 0; i != devices_.size(); ++i)
            if (devices_[i].owner.device() == device) {
                aside_[i] = true;
                gone_[i] = gone;
            }
    }
    [[nodiscard]] bool is_set_aside(device_store_id device) const noexcept {
        assert_current();
        for (std::size_t i = 0; i != devices_.size(); ++i)
            if (devices_[i].owner.device() == device) return aside_[i];
        return false;
    }
    // Whether the start set `device` aside as not there.
    [[nodiscard]] bool is_gone(device_store_id device) const noexcept {
        assert_current();
        for (std::size_t i = 0; i != devices_.size(); ++i)
            if (devices_[i].owner.device() == device) return gone_[i];
        return false;
    }

    // A writable segment's writer failed: no appends or new sessions from here.
    // What it accepted settles, then it detaches and its writer lets go.
    // Answers the failure's kind; nothing for a segment in any other state.
    std::optional<segment_failure_kind> fail(
      const segment_context& context,
      const runtime::first_failure& why) noexcept {
        assert_current();
        auto* found = find(context);
        if (!found || found->life != segment_life::writable)
            return std::nullopt;
        if (!found->failure.failed()) found->failure = why;
        found->life = segment_life::failed;
        found->kind = classify_segment_failure(found->failure);
        retire(*found);
        settle(*found);
        release(*found);
        return found->kind;
    }
    [[nodiscard]] std::optional<segment_failed_boundary>
    failed_boundary(const segment_context& context) const noexcept {
        assert_current();
        const auto* found = find(context);
        if (!found || found->life != segment_life::failed || !found->kind)
            return std::nullopt;
        return segment_failed_boundary{
          *found->kind,
          found->reported,
          found->durable,
          found->quiet,
          found->released,
          sealable_end(*found)};
    }

    // Creates and attaches a segment from a whole descriptor; already_exists
    // for a known context. Waits, in arrival order, while creation, recovering
    // or writable places are full; `abort` ends a wait with nothing made. Its
    // files made, it waits for its slot of the append owner while the segment
    // that held it last is still leaving it; `abort` ends that wait too. A
    // creation that fails after making files leaves a failed owner. It seals
    // nothing: a successor may be appended to while its predecessor still is.
    [[nodiscard]] seastar::future<runtime::result<local_append_target>> create(
      segment_creation request,
      codec::cooperative_work& work,
      seastar::abort_source* abort = nullptr) {
        using output = runtime::result<local_append_target>;
        assert_current();
        const visit called{*this};
        if (closing_) co_return output{failed(errc::closed)};
        const auto context = request.descriptor.segment;
        if (find(context)) co_return output{failed(errc::already_exists)};
        if (request.writer.policy != config_.policy)
            co_return output{failed(errc::invalid_argument)};
        // Its places, in the table's one order; each taken at once when
        // nobody waits for one.
        acquisition order;
        std::optional<acquiring> taking{std::in_place, *this};
        order.next(rank::creation);
        auto creation = runtime::try_get_units(creations_, 1);
        if (!creation) {
            if (auto granted = co_await creations_.wait(1, abort); !granted)
                co_return output{runtime::failure(granted.error())};
            creation.emplace(creations_, 1);
        }
        order.next(rank::adoptable);
        auto adoptable = runtime::try_get_units(adoptable_, 1);
        if (!adoptable) {
            if (rows_lent_ != 0) ask_release();
            if (auto granted = co_await adoptable_.wait(1, abort); !granted)
                co_return output{runtime::failure(granted.error())};
            adoptable.emplace(adoptable_, 1);
        }
        order.next(rank::writable);
        auto writable = runtime::try_get_units(writable_, 1);
        if (!writable) {
            if (auto granted = co_await writable_.wait(1, abort); !granted)
                co_return output{runtime::failure(granted.error())};
            writable.emplace(writable_, 1);
        }
        // What it waited for may have closed the table, or brought an owner
        // of the same context.
        if (closing_) co_return output{failed(errc::closed)};
        if (find(context)) co_return output{failed(errc::already_exists)};
        // Its device: the one its caller named, or the one the device
        // table chooses, where its first promise fits the shard's share.
        byte_count bound;
        if (placement_) {
            const auto window = request.writer.preallocation_bytes;
            for (;;) {
                request.writer.preallocation_bytes = window;
                auto granted = co_await grant(
                  request.descriptor, request.writer, request.device, abort);
                if (!granted)
                    co_return output{runtime::failure(granted.error())};
                if (closing_) co_return output{failed(errc::closed)};
                if (find(context))
                    co_return output{failed(errc::already_exists)};
                bound = *granted;
                // From here to the owner nothing waits: the share and the
                // window are read again as they are now, so no creation or
                // step between them promises the same bytes, and the bound
                // is placed as the owner that owes it is made. Short of it,
                // another took some meanwhile: the step is cut again.
                const auto chosen = request.writer.space.device;
                if (
                  placement_->offers(chosen, bound, Clock::now())
                  && placement_->fits_window(chosen, bound)) {
                    request.device = chosen;
                    break;
                }
            }
        }
        if (!request.device) co_return output{failed(errc::invalid_argument)};
        const auto* device = store(*request.device);
        if (!device) co_return output{failed(errc::wrong_context)};
        if (!written_whole(request.descriptor, *device))
            co_return output{failed(errc::invalid_argument)};
        auto* made = insert(context, *device, segment_life::creating);
        if (!made) co_return output{failed(errc::resource_exhausted)};
        if (placement_) {
            placement_->placed(*request.device, bound);
            made->bound = bound;
            made->placed = true;
        }
        std::optional<stay> inside{std::in_place, *this, *made};
        runtime::result<void> created = failed(errc::resource_exhausted);
        made->making = true;
        made->held.creation = std::move(*creation);
        made->held.adoptable = std::move(*adoptable);
        made->held.writable = std::move(*writable);
        taking.reset();
        settle(*made);
        try {
            created = co_await create_owned(
              *made, std::move(request), work, abort);
        } catch (...) {
            created = runtime::failure(detail::answer_thrown(made->failure));
        }
        made->making = false;
        settle(*made);
        // Its device may have failed while it was made: it fails with it,
        // as the segments that were written there did.
        if (created && placement_)
            if (
              const auto cause = placement_->cause(
                made->device->owner.device());
              cause != device_failure::none)
                created = runtime::failure(device_failure_error(cause));
        if (made->writer && placement_)
            // What a spare held of its extent was space taken before; its
            // seal's bytes were not.
            placement_->given(
              made->device->owner.device(),
              std::min(
                {made->bound,
                 made->writer->granted_extent(),
                 made->writer->spare_bytes()}));
        if (created) {
            made->life = segment_life::writable;
            settle(*made);
            co_return output{*made->target};
        }
        made->failure.observe(created.error());
        made->life = segment_life::failed;
        settle(*made);
        told(*made, made->failure);
        if (made->writer && created.error().code() != errc::already_exists) {
            // It may have left files; they are not removed here.
            retire(*made);
            hush(*made);
            co_return output{runtime::failure(created.error())};
        }
        // Nothing was made: no owner is left, its share is given back, and the
        // same request may be made again.
        inside.reset();
        unplace(*made, true);
        if (!made->closing) {
            if (made->writer) {
                static_cast<void>(co_await close_segment(context));
            } else {
                made->feeding.reset();
                erase(*made);
            }
        }
        co_return output{runtime::failure(created.error())};
    }

    // Prepares a segment ahead of activation: its files are made and closed,
    // and it holds nothing else and no origin. Refusals and waits are as for
    // create(), on the creation and prepared places. A later failure leaves a
    // failed owner whose files go by an authorized removal.
    [[nodiscard]] seastar::future<runtime::result<void>> prepare(
      segment_creation request,
      codec::cooperative_work& work,
      seastar::abort_source* abort = nullptr) {
        assert_current();
        const visit called{*this};
        if (closing_) co_return failed(errc::closed);
        const auto context = request.descriptor.segment;
        if (find(context)) co_return failed(errc::already_exists);
        if (
          request.writer.policy != config_.policy
          || config_.maximum_prepared == 0)
            co_return failed(errc::invalid_argument);
        acquisition order;
        std::optional<acquiring> taking{std::in_place, *this};
        order.next(rank::creation);
        auto creation = runtime::try_get_units(creations_, 1);
        if (!creation) {
            if (auto granted = co_await creations_.wait(1, abort); !granted)
                co_return runtime::failure(granted.error());
            creation.emplace(creations_, 1);
        }
        order.next(rank::prepared);
        auto prepared_place = runtime::try_get_units(prepared_, 1);
        if (!prepared_place) {
            ask_owed();
            if (auto granted = co_await prepared_.wait(1, abort); !granted)
                co_return runtime::failure(granted.error());
            prepared_place.emplace(prepared_, 1);
        }
        if (closing_) co_return failed(errc::closed);
        if (find(context)) co_return failed(errc::already_exists);
        // Its files take their header and their window.
        const auto whole_files = writer_type::first_extent(
          request.descriptor,
          request.writer,
          request.writer.preallocation_bytes);
        if (!whole_files) co_return runtime::failure(whole_files.error());
        // A spare as large as the files, on a device with no room left,
        // covers them: they need no new space.
        byte_count taken = *whole_files;
        if (placement_) {
            const auto configured = request.writer.preallocation_bytes;
            for (;;) {
                request.writer.preallocation_bytes = configured;
                auto granted = co_await grant(
                  request.descriptor, request.writer, request.device, abort);
                if (
                  !granted
                  && granted.error().code() == errc::resource_exhausted)
                    if (
                      const auto covered = covering_spare(
                        *whole_files, request.device)) {
                        request.writer.preallocation_bytes = configured;
                        request.writer.space = {};
                        request.device = *covered;
                        taken = {};
                        break;
                    }
                if (!granted) co_return runtime::failure(granted.error());
                if (closing_) co_return failed(errc::closed);
                if (find(context)) co_return failed(errc::already_exists);
                taken = steps(request.writer) ? request.writer.space.granted
                                              : *whole_files;
                // As a creation: read again with nothing waiting until the
                // files are taken as the owner is made.
                const auto chosen = request.writer.space.device;
                if (
                  placement_->offers(chosen, *granted, Clock::now())
                  && placement_->fits_window(chosen, taken)) {
                    request.device = chosen;
                    break;
                }
            }
        }
        if (closing_) co_return failed(errc::closed);
        if (find(context)) co_return failed(errc::already_exists);
        if (!request.device) co_return failed(errc::invalid_argument);
        const auto* device = store(*request.device);
        if (!device) co_return failed(errc::wrong_context);
        if (!written_whole(request.descriptor, *device))
            co_return failed(errc::invalid_argument);
        auto* made = insert(context, *device, segment_life::prepared);
        if (!made) co_return failed(errc::resource_exhausted);
        if (placement_ && taken.value() != 0)
            placement_->taken(*request.device, taken);
        made->making = true;
        made->bound = taken;
        made->held.creation = std::move(*creation);
        made->held.prepared = std::move(*prepared_place);
        taking.reset();
        settle(*made);
        std::optional<stay> inside{std::in_place, *this, *made};
        runtime::result<prepared_files> prepared = failed(
          errc::resource_exhausted);
        bool touched = false;
        try {
            prepared = co_await prepare_owned(
              *made, std::move(request), work, touched);
        } catch (...) {
            prepared = runtime::failure(detail::answer_thrown(made->failure));
            touched = true;
        }
        // Its files hold what it took, or it makes none: it owes nothing now.
        made->making = false;
        made->bound = {};
        settle(*made);
        inside.reset();
        if (prepared) {
            // What a spare held of it was space taken before.
            if (placement_)
                placement_->given(
                  made->device->owner.device(),
                  std::min(taken, prepared->spare));
            made->prepared_bytes = prepared->bytes;
            co_return runtime::result<void>{};
        }
        if (!touched || prepared.error().code() == errc::already_exists) {
            if (placement_)
                placement_->given(made->device->owner.device(), taken);
            if (!made->closing) erase(*made);
            co_return runtime::failure(prepared.error());
        }
        made->failure.observe(prepared.error());
        made->life = segment_life::failed;
        made->descriptor.reset();
        made->unactivated = true;
        settle(*made);
        told(*made, made->failure);
        co_return runtime::failure(prepared.error());
    }
    // Activates a prepared segment at `activation`'s origin, writing nothing,
    // and attaches it as a creation is; not_found or closed when not prepared.
    // Waits for recovering and writable places, and for its slot as a
    // creation does. A refusal or a failure not of its device leaves it
    // prepared.
    [[nodiscard]] seastar::future<runtime::result<local_append_target>>
    activate(
      segment_context context,
      segment_activation activation,
      codec::cooperative_work& work,
      seastar::abort_source* abort = nullptr) {
        using output = runtime::result<local_append_target>;
        assert_current();
        const visit called{*this};
        if (closing_) co_return output{failed(errc::closed)};
        auto* found = find(context);
        const auto activatable = [&found] {
            return !found->closing && found->life == segment_life::prepared
                   && !found->making && found->descriptor;
        };
        if (!found) co_return output{failed(errc::not_found)};
        if (!activatable()) co_return output{failed(errc::closed)};
        // Its owner holds its prepared place.
        acquisition order{rank::prepared};
        std::optional<acquiring> taking{std::in_place, *this};
        order.next(rank::adoptable);
        auto adoptable = runtime::try_get_units(adoptable_, 1);
        if (!adoptable) {
            if (rows_lent_ != 0) ask_release();
            if (auto granted = co_await adoptable_.wait(1, abort); !granted)
                co_return output{runtime::failure(granted.error())};
            adoptable.emplace(adoptable_, 1);
        }
        order.next(rank::writable);
        auto writable = runtime::try_get_units(writable_, 1);
        if (!writable) {
            if (auto granted = co_await writable_.wait(1, abort); !granted)
                co_return output{runtime::failure(granted.error())};
            writable.emplace(writable_, 1);
        }
        // What it waited for may have closed, removed or activated it.
        if (closing_) co_return output{failed(errc::closed)};
        found = find(context);
        if (!found) co_return output{failed(errc::not_found)};
        if (!activatable()) co_return output{failed(errc::closed)};
        // What its files took is placed already: the rest of its first
        // promise must fit now, within the shard's window.
        byte_count rest;
        if (placement_) {
            const auto device = found->device->owner.device();
            for (;;) {
                auto promised = activation_promise(*found);
                if (!promised)
                    co_return output{runtime::failure(promised.error())};
                rest = promised->checked_sub(found->prepared_bytes)
                         .value_or(byte_count{});
                const auto chosen = placement_->choose(
                  rest, Clock::now(), device);
                if (!chosen) co_return output{runtime::failure(chosen.error())};
                if (placement_->fits_window(device, rest)) break;
                runtime::waiter<void> waiting;
                if (
                  auto ended = co_await placement_->await_window(
                    waiting, abort);
                  !ended)
                    co_return output{runtime::failure(ended.error())};
                if (closing_) co_return output{failed(errc::closed)};
                found = find(context);
                if (!found) co_return output{failed(errc::not_found)};
                if (!activatable()) co_return output{failed(errc::closed)};
            }
            placement_->placed(device, rest);
            found->bound = rest;
            found->placed = true;
        }
        found->life = segment_life::creating;
        found->held.adoptable = std::move(*adoptable);
        found->held.writable = std::move(*writable);
        taking.reset();
        settle(*found);
        std::optional<stay> inside{std::in_place, *this, *found};
        runtime::result<void> activated = failed(errc::resource_exhausted);
        try {
            activated = co_await activate_owned(
              *found, activation, work, abort);
        } catch (...) {
            activated = runtime::failure(detail::answer_thrown(found->failure));
        }
        if (activated && placement_)
            if (
              const auto cause = placement_->cause(
                found->device->owner.device());
              cause != device_failure::none)
                activated = runtime::failure(device_failure_error(cause));
        if (activated) {
            found->life = segment_life::writable;
            found->descriptor.reset();
            settle(*found);
            co_return output{*found->target};
        }
        // Nothing was written: what it opened closes, and it is prepared
        // again, unless its device failed.
        if (found->target) {
            if (co_await append_.quiesce(*found->target))
                if (append_.detach(*found->target)) found->target.reset();
        }
        runtime::first_failure kept;
        if (found->runs)
            co_await joined(kept, [found] { return found->runs->close(); });
        if (found->writer && !found->target) {
            co_await joined(kept, [found] { return found->writer->close(); });
            found->writer.reset();
            settle(*found);
        }
        if (!found->writer) {
            found->runs.reset();
            found->feeding.reset();
        }
        inside.reset();
        if (found->writer || fails_device(activated.error())) {
            found->failure.observe(activated.error());
            found->life = segment_life::failed;
            found->descriptor.reset();
            retire(*found);
            settle(*found);
            told(*found, found->failure);
            co_return output{runtime::failure(activated.error())};
        }
        unplace(*found, true);
        found->life = segment_life::prepared;
        settle(*found);
        co_return output{runtime::failure(activated.error())};
    }
    // Takes in each data device's spares at a start; see local_spares::adopt().
    [[nodiscard]] seastar::future<runtime::result<local_spares_found>>
    adopt_spares(codec::cooperative_work& work) {
        assert_current();
        local_spares_found found;
        for (std::size_t i = 0; i != spares_.size(); ++i) {
            auto& pool = spares_[i];
            if (!pool || aside_[i]) continue;
            const auto turn = co_await pool->turn();
            auto adopted = co_await pool->adopt(
              [](byte_count bytes) { return bytes.value() != 0; }, work);
            if (!adopted) co_return runtime::failure(adopted.error());
            found.adopted += adopted->adopted;
            found.removed += adopted->removed;
            found.other += adopted->other;
        }
        co_return found;
    }
    // Takes in a segment a restart found prepared and never activated, as
    // it was left: see prepare(). Refused as adopt_recovered() is.
    [[nodiscard]] runtime::result<void> adopt_prepared(
      const local_segment_descriptor& descriptor,
      device_store_id device,
      segment_writer_config writer) {
        assert_current();
        if (closing_ || closed_) return failed(errc::closed);
        if (find(descriptor.segment)) return failed(errc::already_exists);
        const auto* on = store(device);
        if (!on) return failed(errc::wrong_context);
        auto place = runtime::try_get_units(prepared_, 1);
        if (!place) return failed(errc::queue_full);
        auto* made = insert(descriptor.segment, *on, segment_life::prepared);
        if (!made) return failed(errc::resource_exhausted);
        writer.retry_object.reset();
        made->descriptor = descriptor;
        made->config = writer;
        made->held.prepared = std::move(*place);
        settle(*made);
        return {};
    }

    // Seals a writable segment, as one attempt run to the end whoever stops
    // waiting: cuts end, admission closes and accepted groups drain to their
    // one durability barrier, then it detaches and its writer seals. The
    // publication covers the checkpoint's entries and releases pinned PREPAREs.
    // A failed seal leaves it failed; one that failed while publishing may be
    // sealed on disk.
    [[nodiscard]] seastar::future<segment_sealed>
    seal(segment_context context) {
        assert_current();
        segment_sealed refused;
        auto* found = find(context);
        if (closing_ || !found || found->closing) {
            refused.failure.observe(
              detail::path_error(found ? errc::closed : errc::not_found));
            co_return refused;
        }
        if (found->sealing)
            co_return co_await found->sealing->get_shared_future();
        if (!segment_admits(found->life, segment_transition::seal)) {
            refused.failure = found->failure;
            refused.failure.observe(detail::path_error(errc::closed));
            co_return refused;
        }
        found->sealing.emplace();
        auto joined = found->sealing->get_shared_future();
        runtime::result<void> spawned;
        try {
            spawned = tasks_.spawn([this, found] { return run_seal(*found); });
        } catch (...) {
            spawned = runtime::failure(
              detail::path_error(errc::resource_exhausted));
        }
        if (!spawned) {
            // Nothing began: the next request is a new attempt.
            found->sealing.reset();
            refused.failure.observe(spawned.error());
            co_return refused;
        }
        co_return co_await std::move(joined);
    }

    // Seals a failed segment while running, at `end`: a complete-object
    // boundary within failed_boundary().sealable, after its release. The layout
    // below `end` is proved against the WAL from a held cutoff, a seal_at
    // decision is made durable, and PREPAREs above `end` are discarded with it.
    // For a space or own failure the seal is carried out at once; for a device
    // failure only the decision is made, and the next start carries it out.
    [[nodiscard]] seastar::future<segment_failed_seal> seal_failed(
      segment_context context,
      runtime::file_position end,
      std::uint64_t owner_decision_id) {
        return seal_unwritten(
          context, end, owner_decision_id, segment_life::failed);
    }
    // Seals a segment a restart found unsealed at `end` within [data start, R].
    // R's footer certifies everything below, so nothing is read from the WAL. A
    // failed attempt leaves the decision durable for a retry or the next start.
    [[nodiscard]] seastar::future<segment_failed_seal> seal_recovered(
      segment_context context,
      runtime::file_position end,
      std::uint64_t owner_decision_id) {
        return seal_unwritten(
          context, end, owner_decision_id, segment_life::recovering);
    }

    // A session on a segment in any state; `reader` outlives what it returns.
    // An unowned sealed segment opens from `sealed`, evicting an idle sealed
    // owner or waiting in arrival order. A failed, removed or closing segment
    // is refused with closed; `abort` ends a wait.
    [[nodiscard]] seastar::future<runtime::result<segment_reader>> open_session(
      segment_context context,
      segment_session_request request,
      workload_budget& reader,
      codec::cooperative_work& work,
      const sealed_segment_expectation* sealed = nullptr,
      seastar::abort_source* abort = nullptr) {
        using output = runtime::result<segment_reader>;
        assert_current();
        const visit called{*this};
        for (;;) {
            auto entered = co_await arrive(context, sealed, abort);
            if (!entered) co_return output{runtime::failure(entered.error())};
            auto& found = entered->inside.entered();
            if (!admits(found)) continue;
            std::optional<stay> inside{
              std::in_place, std::move(entered->inside)};
            auto opened = co_await open_owned(
              found, request, reader, work, abort, entered->order);
            // An owner made for a reader that could not be let in is unmade.
            const bool unused = !opened && entered->cold
                                && found.sessions.size() == 0 && !found.pin;
            inside.reset();
            if (unused) static_cast<void>(co_await close_segment(context));
            co_return opened;
        }
    }

    // Looks up a batch identity, or a stream's newest batch, in a generation's
    // completed results, from whichever holder has them: memory answers without
    // waiting, the sealed summary reads through the page cache. `abort`
    // releases only its caller.
    [[nodiscard]] seastar::future<runtime::result<retry_answer>> find_retry(
      segment_context context,
      model::batch_id id,
      const sealed_segment_expectation* sealed = nullptr,
      seastar::abort_source* abort = nullptr) {
        return retries(
          context,
          sealed,
          abort,
          [id](const retry_facts& facts) { return facts.find(id); },
          [this, id](
            seastar::lw_shared_ptr<cached_retry_summary> held,
            const retry_root& root,
            seastar::abort_source& caller) {
              return sealed_retry_lookup::find(
                cache_,
                reading_,
                config_.policy,
                std::move(held),
                root,
                id,
                caller);
          });
    }
    [[nodiscard]] seastar::future<runtime::result<retry_answer>>
    find_stream_last(
      segment_context context,
      retry_prefix prefix,
      const sealed_segment_expectation* sealed = nullptr,
      seastar::abort_source* abort = nullptr) {
        return retries(
          context,
          sealed,
          abort,
          [prefix](const retry_facts& facts) { return facts.last(prefix); },
          [this, prefix](
            seastar::lw_shared_ptr<cached_retry_summary> held,
            const retry_root& root,
            seastar::abort_source& caller) {
              return sealed_retry_lookup::find_stream_last(
                cache_,
                reading_,
                config_.policy,
                std::move(held),
                root,
                prefix,
                caller);
          });
    }
    // The facts kept in memory and their holder; none once sealed. Borrowed
    // until the next call into the table or append owner. Allocates nothing.
    [[nodiscard]] retained_retry_facts
    retained_retries(const segment_context& context) noexcept {
        assert_current();
        const auto* found = find(context);
        return found ? retained(*found) : retained_retry_facts{};
    }

    // A durable checkpoint with this cut and cutoff: sealed segments whose
    // marks it passes are named by no later start, freeing their places. No
    // throw.
    void checkpointed(const checkpoint_mark& told) noexcept {
        assert_current();
        const bool moved = told_cutoff_ != told.cutoff;
        told_cutoff_ = told.cutoff;
        if (!wal_owner_) return;
        const auto passed = marks_.drop(
          [this, &told](const restart_mark& mark) noexcept {
              return told.passes(mark, *wal_owner_);
          });
        // A release that passed nothing: what keeps the cutoff may be an
        // attached segment's WAL-placed group, so the append owner is asked
        // once per release for those syncs; asking at every checkpoint would
        // write one per group.
        if (
          passed == 0 && release_asked_ && !holders_asked_ && checkpoint_
          && !checkpoint_->kept())
            holders_asked_ = append_.sync_holders();
        if (passed != 0 || moved) release_asked_ = holders_asked_ = false;
        // Rows a start owed leave its owner's catalog with their mark: the
        // places they held are places again, first.
        for (auto& owed : owed_)
            if (owed && told.passes(owed->mark, *wal_owner_)) {
                prepared_.signal(owed->prepared);
                deleting_.signal(owed->deleting);
                owed.reset();
            }
        if (passed != 0) {
            // Rows seals lent go back among the recovering first, so the
            // catalog's split returns; the rest become places again.
            const auto back = std::min(passed, rows_lent_);
            rows_lent_ -= back;
            for (std::uint32_t i = 0; i != back; ++i) {
                runtime::unit_queue::units row{adoptable_, 1};
                hand_over(row);
            }
            if (passed != back) named_.signal(passed - back);
        }
        check_places();
        tell_places();
    }
    // The prepared and removal places a start's rows seeded under `mark`
    // hold until a checkpoint passes it (seed_restart_marks()).
    struct owed_places final {
        std::uint32_t prepared{0}, removals{0};
    };
    [[nodiscard]] owed_places
    owed_under(const restart_mark& mark) const noexcept {
        assert_current();
        for (const auto& owed : owed_)
            if (owed && owed->mark == mark)
                return {owed->prepared, owed->deleting};
        return {};
    }
    // A start's catalog besides its sealed segments.
    struct restart_listing final {
        std::uint32_t unsealed{0}, prepared{0}, removing{0};
    };
    // At a start, before any seal: marks the catalog's sealed segments with
    // `mark`, each taking a sealed place, then free recovering rows; rows
    // beyond those are owed, holding prepared or removal places until a
    // checkpoint passes `mark`. Answers how many rows nothing could hold.
    std::uint32_t seed_restart_marks(
      std::uint32_t count,
      const restart_mark& mark,
      restart_listing listed) noexcept {
        assert_current();
        const auto named = static_cast<std::uint32_t>(
          std::min<std::size_t>(count, named_.available_units()));
        if (named != 0 && !named_.try_wait(named)) return count;
        const auto beside = [](std::size_t free, std::uint32_t kept) {
            return free - std::min<std::size_t>(free, kept);
        };
        auto rows = static_cast<std::uint32_t>(std::min<std::size_t>(
          count - named,
          beside(adoptable_.available_units(), listed.unsealed)));
        if (rows != 0 && !adoptable_.try_wait(rows)) rows = 0;
        rows_lent_ += rows;
        for (std::uint32_t i = 0; i != named + rows; ++i)
            marks_.push(mark);
        auto left = count - named - rows;
        owed_rows owed{mark, 0, 0};
        owed.prepared = static_cast<std::uint32_t>(std::min<std::size_t>(
          left, beside(prepared_.available_units(), listed.prepared)));
        if (owed.prepared != 0 && !prepared_.try_wait(owed.prepared))
            owed.prepared = 0;
        left -= owed.prepared;
        owed.deleting = static_cast<std::uint32_t>(std::min<std::size_t>(
          left, beside(deleting_.available_units(), listed.removing)));
        if (owed.deleting != 0 && !deleting_.try_wait(owed.deleting))
            owed.deleting = 0;
        left -= owed.deleting;
        if (owed.prepared + owed.deleting != 0) {
            // One entry for each mark a start seeds with: its sealed rows
            // and those on a device it set aside.
            auto slot = std::find_if(
              owed_.begin(), owed_.end(), [&mark](const auto& value) {
                  return !value || value->mark == mark;
              });
            KWAQUE_INVARIANT(
              invariant_id{"KQ-SEGMENT-TABLE-OWED"},
              slot != owed_.end(),
              "a start seeded owed rows under more marks than it has");
            if (*slot) {
                (*slot)->prepared += owed.prepared;
                (*slot)->deleting += owed.deleting;
            } else {
                *slot = owed;
            }
        }
        check_places();
        return left;
    }

    // Removes a segment its owner authorized (checked as check_deletion()
    // does), as one attempt run to its end. The segment is deleting from the
    // first step; once its directory's deleting name is synced the removal only
    // goes forward and a restart resumes it. The directory stays, and the
    // segment is not gone, while the durable checkpoint still names it. A
    // failed step leaves it deleting; the same request resumes. `abort` ends a
    // wait, doing nothing.
    [[nodiscard]] seastar::future<segment_removal> remove(
      deletion_authorization authorization,
      const sealed_segment_expectation* sealed = nullptr,
      seastar::abort_source* abort = nullptr) {
        assert_current();
        const visit called{*this};
        segment_removal refused;
        std::optional<acquiring> taking;
        std::optional<runtime::unit_queue::units> place;
        for (;;) {
            auto* found = find(authorization.segment);
            // Its place, if it holds one, is checked again each time round.
            acquisition order;
            if (place) order.next(rank::deleting);
            if (closing_ || (found && found->closing)) {
                refused.failure.observe(detail::path_error(errc::closed));
                co_return refused;
            }
            if (!found) {
                // Its own copy first: nothing of the caller's is needed after.
                place.reset();
                taking.reset();
                std::optional<sealed_segment_expectation> held;
                try {
                    if (sealed) held.emplace(*sealed);
                } catch (const std::bad_alloc&) {
                    refused.failure.observe(
                      detail::path_error(errc::resource_exhausted));
                    co_return refused;
                }
                if (
                  auto unowned = co_await remove_unowned(
                    authorization, std::move(held), abort))
                    co_return std::move(*unowned);
                // Another caller brought it meanwhile: its owner says the
                // rest, found again.
                continue;
            }
            // An owner made for a reader holds its caller's word until the
            // device has borne it out: waited for until it has, or until
            // the owner is unmade.
            if (found->unproved) {
                // Nothing is held across it: a place is taken after.
                place.reset();
                taking.reset();
                order = acquisition{};
                order.next(rank::state);
                runtime::waiter<void> proved;
                if (
                  auto told = co_await proved.enlist(
                    found->waiters, abort, no_wheel(), std::nullopt);
                  !told) {
                    refused.failure.observe(told.error());
                    co_return refused;
                }
                continue;
            }
            refused.verdict = check_deletion(authorization);
            if (
              refused.verdict != authorization_verdict::authorized
              && refused.verdict != authorization_verdict::repeated)
                co_return refused;
            if (
              found->life != segment_life::deleting
              && found->life != segment_life::failed && !place) {
                // A place among those being removed; a failed segment keeps
                // the one it held.
                if (!taking) taking.emplace(*this);
                order.next(rank::deleting);
                place = runtime::try_get_units(deleting_, 1);
                if (!place) {
                    ask_owed();
                    if (
                      auto granted = co_await deleting_.wait(1, abort);
                      !granted) {
                        refused.failure.observe(granted.error());
                        co_return refused;
                    }
                    place.emplace(deleting_, 1);
                    continue;
                }
            }
            if (found->life != segment_life::deleting) {
                retire(*found);
                if (found->life == segment_life::failed)
                    found->discarding = true;
                else
                    found->held.deleting = std::move(*place);
                found->life = segment_life::deleting;
                found->surplus = false;
                found->sessions.revoke();
                settle(*found);
            }
            place.reset();
            taking.reset();
            // Also the first authorization of a segment a restart found
            // under its deleting name.
            found->accepted = std::move(authorization);
            co_return co_await attempted(found, refused.verdict);
        }
    }

    // Resumes a removal a restart found, under its deleting name or marked
    // expiring and found whole, from where it stopped. `accepted` is the
    // re-supplied authorization; none leaves the decision to the device's mark.
    [[nodiscard]] seastar::future<segment_removal> resume_removal(
      segment_context segment,
      device_store_id device,
      std::optional<deletion_authorization> accepted,
      seastar::abort_source* abort = nullptr) {
        assert_current();
        const visit called{*this};
        segment_removal refused;
        refused.verdict = accepted ? authorization_verdict::authorized
                                   : authorization_verdict::repeated;
        if (closing_) {
            refused.failure.observe(detail::path_error(errc::closed));
            co_return refused;
        }
        if (accepted && accepted->segment != segment) {
            refused.verdict = authorization_verdict::wrong_context;
            co_return refused;
        }
        auto* found = find(segment);
        if (found && found->closing) {
            refused.failure.observe(detail::path_error(errc::closed));
            co_return refused;
        }
        if (found && found->life != segment_life::deleting) {
            refused.failure.observe(detail::path_error(errc::already_exists));
            co_return refused;
        }
        if (!found) {
            const auto* on = store(device);
            if (!on) {
                refused.failure.observe(
                  detail::path_error(errc::wrong_context));
                co_return refused;
            }
            acquisition order;
            std::optional<acquiring> taking{std::in_place, *this};
            order.next(rank::deleting);
            auto place = runtime::try_get_units(deleting_, 1);
            if (!place) {
                ask_owed();
                if (
                  auto granted = co_await deleting_.wait(1, abort); !granted) {
                    refused.failure.observe(granted.error());
                    co_return refused;
                }
                place.emplace(deleting_, 1);
            }
            // What it waited for may have closed the table or brought the
            // segment.
            if (closing_) {
                refused.failure.observe(detail::path_error(errc::closed));
                co_return refused;
            }
            if (find(segment)) {
                refused.failure.observe(
                  detail::path_error(errc::already_exists));
                co_return refused;
            }
            found = insert(segment, *on, segment_life::deleting);
            if (!found) {
                refused.failure.observe(
                  detail::path_error(errc::resource_exhausted));
                co_return refused;
            }
            found->held.deleting = std::move(*place);
            taking.reset();
            settle(*found);
            found->accepted = accepted;
            found->brought = true;
        }
        co_return co_await attempted(found, refused.verdict);
    }

    // Closes one owner and takes it out: readers drain and what is open closes.
    // Nothing is removed from any device. An attachment the append owner will
    // not release keeps the owner, failed; the call may be made again.
    [[nodiscard]] seastar::future<runtime::result<void>>
    close_segment(segment_context context) {
        assert_current();
        auto* found = find(context);
        if (!found) co_return failed(errc::not_found);
        if (found->closing)
            co_return co_await found->closing->get_shared_future();
        found->closing.emplace();
        // Taken first: an owner with nothing open is closed and gone by
        // the time the attempt has been started.
        auto joined = found->closing->get_shared_future();
        if (auto begun = start_close(*found); !begun) co_return begun;
        co_return co_await std::move(joined);
    }

    // The most owners a close closes at once. Each writable one writes its
    // open run's footer, so a close of many waits on as many writes, which
    // the devices serve together; the bound keeps what they hold at once,
    // and what the reactor runs at once, to this many closes.
    static constexpr std::uint32_t parallel_closes = 128;

    // Refuses everything new, joins every attempt and closes every owner, at
    // most parallel_closes at once. An owner that could not close (one the
    // append owner still holds) stays, failed, while the rest close: the
    // table is then left open, and the close may be retried.
    [[nodiscard]] seastar::future<runtime::result<void>> close() {
        assert_current();
        if (closed_) co_return runtime::result<void>{};
        if (ending_) co_return co_await ending_->get_shared_future();
        ending_.emplace();
        closing_ = true;
        while (!room_.empty())
            static_cast<void>(room_.front().tell(
              runtime::failure(
                runtime::operation_error{
                  errc::closed, runtime::operation_kind::runtime})));
        runtime::first_failure kept;
        co_await close_owners(kept);
        if (owners_.empty()) {
            // With the owners gone no checkpoint passes a mark, so every place
            // is free and every waiting caller is told.
            named_.broken(errc::closed);
            adoptions_.clear();
            granted_ = taken_ = 0;
            adopting_held_.reset();
            adoptable_.signal(std::exchange(rows_lent_, 0));
            for (auto& owed : owed_)
                if (owed) {
                    prepared_.signal(owed->prepared);
                    deleting_.signal(owed->deleting);
                    owed.reset();
                }
            while (callers_ != 0) {
                runtime::waiter<void> left;
                static_cast<void>(co_await left.enlist(
                  callers_left_, nullptr, no_wheel(), std::nullopt));
            }
            // Nothing is left to tell of: the telling ends, and its sleep;
            // so does the taking in of kept segments.
            untelling_ = true;
            stir();
            tell(adopting_);
            try {
                co_await tasks_.close();
            } catch (...) {
                kept.observe(std::current_exception());
            }
            closed_ = true;
        } else {
            closing_ = false;
            // The taking in of kept segments may have ended with the
            // attempt: it goes on, for the places handed meanwhile.
            if (!taking_in_ && taken_ != adoptions_.size()) {
                try {
                    if (tasks_.spawn([this] { return take_in(); }))
                        taking_in_ = true;
                } catch (...) {
                }
            }
        }
        auto ended = std::move(*ending_);
        ending_.reset();
        ended.set_value(detail::settled(kept));
        co_return detail::settled(kept);
    }

private:
    friend class segment_table_test_access;

    // Begins each owner's close, the last in canonical order first, with at
    // most parallel_closes running, and returns once every one begun has
    // ended; what each ends with is kept. Each owner is begun once: one that
    // stays is not begun again by this call. A close whose frame or
    // continuation cannot be made begins no more, and the owners not begun
    // stay. Allocates each close's frame and continuation and nothing else:
    // no list of the owners.
    seastar::future<> close_owners(runtime::first_failure& kept) {
        struct running_closes final {
            runtime::first_failure* kept;
            std::uint32_t running{0};
            std::optional<seastar::promise<>> freed;

            void ended(seastar::future<runtime::result<void>> closed) noexcept {
                try {
                    kept->observe(closed.get());
                } catch (...) {
                    kept->observe(std::current_exception());
                }
                --running;
                if (freed) {
                    freed->set_value();
                    freed.reset();
                }
            }
        };
        running_closes closes{&kept};
        std::optional<segment_context> below;
        for (;;) {
            if (closes.running == parallel_closes) {
                closes.freed.emplace();
                co_await closes.freed->get_future();
                continue;
            }
            const auto at = below ? position(*below) : owners_.end();
            if (at == owners_.begin()) break;
            const auto context = (*std::prev(at))->context;
            below = context;
            ++closes.running;
            try {
                static_cast<void>(close_segment(context).then_wrapped(
                  [&closes](
                    seastar::future<runtime::result<void>> closed) noexcept {
                      closes.ended(std::move(closed));
                  }));
            } catch (...) {
                --closes.running;
                kept.observe(std::current_exception());
                break;
            }
        }
        while (closes.running != 0) {
            closes.freed.emplace();
            co_await closes.freed->get_future();
        }
    }
    // Callers that wait on one owner's state, or for a place among the
    // sealed: each a node in its caller's frame.
    using waiter_list = boost::intrusive::
      list<runtime::waiter<void>, boost::intrusive::constant_time_size<false>>;
    // A seal that waits for a place among the sealed segments a restart
    // names, linked to its owner while it waits: a node in its frame.
    struct place_wait final
      : boost::intrusive::list_base_hook<
          boost::intrusive::link_mode<boost::intrusive::auto_unlink>> {
        runtime::deadline_abort_source ended;
    };
    using place_waits = boost::intrusive::
      list<place_wait, boost::intrusive::constant_time_size<false>>;
    struct owner;
    // A writable segment's lifetime on the shard's deadlines; allocates
    // nothing.
    struct lifetime_entry final : runtime::wheel_entry {
        lifetime_entry() noexcept
          : wheel_entry(&lifetime_ended) {}
        lifetime_entry(const lifetime_entry&) = delete;
        lifetime_entry& operator=(const lifetime_entry&) = delete;
        lifetime_entry(lifetime_entry&&) = delete;
        lifetime_entry& operator=(lifetime_entry&&) = delete;
        ~lifetime_entry() = default;

        segment_table* table{nullptr};
        owner* of{nullptr};
    };
    struct owner final {
        owner(
          segment_context named,
          const local_device_spec& store,
          segment_life begun) noexcept
          : context(named)
          , device(&store)
          , life(begun) {}
        owner(const owner&) = delete;
        owner& operator=(const owner&) = delete;

        segment_context context;
        const local_device_spec* device;
        segment_life life;
        // One transition at a time: whoever runs one holds the unit. A seal
        // takes it after its seal slot.
        runtime::unit_queue turn{1};
        // Callers that are inside across a wait: its close waits for them.
        std::uint32_t inside{0};
        seastar::condition_variable left;
        // Told by settle() at each transition and before it leaves the table.
        waiter_list waiters;
        // Its places among the table's bounds, which settle() gives back
        // once its state no longer counts in them.
        struct places final {
            runtime::unit_queue::units writable, adoptable, creation, prepared,
              deleting;
        } held;
        // It was published sealed: a failure after that is not one a
        // restart takes in as recovering.
        bool published{false};
        // A failed or recovering segment's seal holds this from finding it so
        // to its sealed publication, so a removal finds it still written.
        bool unwritten_sealing{false};
        // Such a seal of it failed after it began to publish its sealed
        // pointer, which may be durable: see maybe_sealed().
        bool unwritten_published{false};
        // Its seal lent its recovering row to its restart mark; the row comes
        // back as a told checkpoint passes marks.
        bool row_lent{false};
        // It failed while prepared: it keeps its place among the prepared.
        bool unactivated{false};
        // It is removed from failed: it keeps the place it held then, and
        // takes none among those being removed.
        bool discarding{false};
        // The release fail() started has not ended.
        bool releasing{false};
        // An open or a seal let it go for its place among the sealed: told
        // when it leaves the table, or stops being sealed.
        bool* freed_for{nullptr};
        // When a session was last opened on it, among the table's uses.
        std::uint64_t used{0};
        runtime::first_failure failure, debt;

        // While it is written: the index its writer feeds. Its writer's
        // observer refers to it, so it stays where it is until that writer
        // has closed. `keeps_fed`: its seal could not publish it, and it
        // waits, frozen, for the sealed form to adopt it.
        std::unique_ptr<active_sparse_index> feeding;
        bool keeps_fed{false};
        std::unique_ptr<writer_type> writer;
        std::optional<local_append_target> target;
        // Its own share of the handle its writer opened for readers, from
        // the first reader on: a session opened while the segment seals
        // reads through a share of it, up to `sealing_bound`.
        std::optional<segment_data_pin> reading;
        std::optional<runtime::file_position> sealing_bound;

        std::optional<segment_immutable_expectation> extent;
        std::optional<sealed_segment_expectation> expected;
        // Its caller's word, not yet borne out by the device: an owner made for
        // a reader, until its generation is open.
        bool unproved{false};
        std::unique_ptr<local_generation_owner> generation;
        std::optional<local_generation_pin> pin;
        std::unique_ptr<index_type> index;
        seastar::lw_shared_ptr<cached_retry_summary> retries;

        std::unique_ptr<segment_runs> runs;
        segment_sessions sessions;
        // Its seal found no place for it among the sealed: it closes when
        // that seal is done.
        bool surplus{false};
        std::optional<seastar::shared_promise<segment_sealed>> sealing;
        std::optional<seastar::shared_promise<runtime::result<void>>> closing;
        // Seals waiting for a sealed place; its close or removal ends them.
        place_waits placing;
        // Its place among sealed owners whose index the table still publishes.
        boost::intrusive::list_member_hook<> unpublished;
        // What ends the publication of its index in flight: its close or
        // removal.
        runtime::deadline_abort_source* publication_ended{nullptr};

        unsealed_share unsealed;
        segment_roll_reasons told, untold;
        boost::intrusive::list_member_hook<> telling;
        lifetime_entry lifetime;
        // What it took of its device's share for what its files do not hold
        // yet: its first promise, what its prepared files left of it, or,
        // while they are made, what they take.
        byte_count bound;
        bool placed{false};
        // A prepared segment's descriptor and config, and what its files take
        // on its device; `making`: files being made.
        std::optional<local_segment_descriptor> descriptor;
        segment_writer_config config;
        byte_count prepared_bytes;
        bool making{false};

        // Once it left the append owner: where the WAL ended then, which is
        // above every PREPARE of it. For one a restart found unsealed, where
        // that restart's WAL began.
        std::optional<local_wal_cursor> quiet;
        // What a restart left of an unsealed segment; its seal is proved
        // against it.
        std::optional<recovery_target> recovered;
        model::range_logical_end recovered_end{};
        std::optional<boundary_times> recovered_times;
        bool set_aside{false};
        // While a WAL-reading seal decision may be durable and is not carried
        // out: its cutoff, held until sealed publication or removal, so every
        // later attempt and the next start prove from the same cutoff.
        std::optional<checkpoint_hold> cutoff;
        // Once it failed: of what kind, and, once released, what it left:
        // its reported prefix, newest durable footer and completed facts.
        std::optional<segment_failure_kind> kind;
        std::optional<local_reported_boundary> reported;
        std::optional<local_durable_boundary> durable;
        std::optional<retry_summary_builder> facts;
        bool released{false};
        // From its seal's detach until its writer closed: the facts its seal
        // reads and lookups are answered from.
        std::optional<retry_summary_source> seal_facts;
        // While removed: its accepted authorization and attempt; `brought`:
        // made for an unowned segment's removal, leaving when the attempt ends.
        std::optional<deletion_authorization> accepted;
        std::optional<seastar::shared_promise<segment_removal>> removing;
        bool drained{false}, resolved{false}, brought{false};
    };
    // A prepared segment's first promise: the extent its files were made to,
    // and the seal's bytes for it; its whole bound when it takes no steps.
    // Sets its writer's grant to match.
    runtime::result<byte_count> activation_promise(owner& found) {
        auto& config = found.config;
        const auto& descriptor = *found.descriptor;
        if (!steps(config)) {
            config.space = {};
            return writer_type::disk_bound(descriptor, config);
        }
        auto first = writer_type::first_extent(
          descriptor, config, config.preallocation_bytes);
        if (!first) return runtime::failure(first.error());
        const auto extent = std::max(*first, found.prepared_bytes);
        config.space = segment_space_grant{
          placement_, found.device->owner.device(), extent};
        return writer_type::promise(descriptor, config, extent);
    }

    // A segment that left the append owner, and where the WAL ended then.
    struct quiet_mark final {
        segment_context segment;
        local_wal_cursor below;
    };

    using told_list = boost::intrusive::list<
      owner,
      boost::intrusive::member_hook<
        owner,
        boost::intrusive::list_member_hook<>,
        &owner::telling>>;
    // A caller inside an owner across a wait, or a load of it in flight:
    // its close waits for each. A copy is one more inside. A sealed owner
    // nobody is in any more may be one an open that waits may let go.
    class stay final {
    public:
        stay(segment_table& table, owner& entered) noexcept
          : table_(&table)
          , owner_(&entered) {
            ++owner_->inside;
        }
        stay(const stay& other) noexcept
          : table_(other.table_)
          , owner_(other.owner_) {
            if (owner_) ++owner_->inside;
        }
        stay(stay&& other) noexcept
          : table_(other.table_)
          , owner_(std::exchange(other.owner_, nullptr)) {}
        stay& operator=(const stay&) = delete;
        stay& operator=(stay&&) = delete;
        ~stay() {
            if (owner_ && --owner_->inside == 0) {
                owner_->left.broadcast();
                if (owner_->life == segment_life::sealed) table_->tell_room();
            }
        }
        [[nodiscard]] owner& entered() const noexcept { return *owner_; }

    private:
        segment_table* table_;
        owner* owner_;
    };
    // A caller of the table that may wait in it: its close returns once
    // each has left.
    class visit final {
    public:
        explicit visit(segment_table& table) noexcept
          : table_(table) {
            ++table_.callers_;
        }
        visit(const visit&) = delete;
        visit& operator=(const visit&) = delete;
        ~visit() {
            if (--table_.callers_ == 0)
                while (!table_.callers_left_.empty())
                    static_cast<void>(table_.callers_left_.front().tell({}));
        }

    private:
        segment_table& table_;
    };
    // A caller that takes places for an owner it has not made or changed
    // yet: they are lent and nobody holds them until it gives them to the
    // owner, or drops them.
    class acquiring final {
    public:
        explicit acquiring(segment_table& table) noexcept
          : table_(table) {
            ++table_.acquiring_;
        }
        acquiring(const acquiring&) = delete;
        acquiring& operator=(const acquiring&) = delete;
        ~acquiring() {
            --table_.acquiring_;
            table_.check_places();
        }

    private:
        segment_table& table_;
    };
    class marking final {
    public:
        explicit marking(segment_table& table) noexcept
          : table_(table) {
            ++table_.marking_;
        }
        marking(const marking&) = delete;
        marking& operator=(const marking&) = delete;
        ~marking() {
            --table_.marking_;
            table_.check_places();
        }

    private:
        segment_table& table_;
    };
    static runtime::no_deadlines* no_wheel() noexcept { return nullptr; }
    // The table's one acquisition order. A caller that holds one of these
    // waits only for a later one, so no two callers wait for each other: a
    // wait on an owner's state, or for a place among the sealed, holds
    // none; then a place among those being removed; a creation; a prepared
    // place; a place among what a restart would take in; a writable place;
    // a seal slot; an owner's turn; a held cutoff, which waits only for a
    // checkpoint's head replacement; a removal's turn; one of the cache's load
    // slots, whose holders wait for nothing of the table.
    enum class rank : std::uint8_t {
        state,
        room,
        deleting,
        creation,
        prepared,
        adoptable,
        writable,
        named,
        seal_slot,
        turn,
        hold,
        removal_turn,
        load_slot,
    };
    // One caller's waits, checked against that order where debug
    // assertions are built: each later than what it holds. Waits on an
    // owner's state may follow one another, holding nothing.
    class acquisition final {
    public:
        acquisition() noexcept = default;
        explicit acquisition(rank held) noexcept
          : last_(held) {}
        void next(rank waited) noexcept {
            KWAQUE_DEBUG_ASSERT(
              invariant_id{"KQ-SEGMENT-TABLE-ORDER"},
              !last_ || *last_ < waited
                || (waited == rank::state && *last_ == rank::state),
              "a segment table wait was taken out of the table's order");
            last_ = waited;
        }

    private:
        std::optional<rank> last_;
    };

    // Segments that left the append owner are remembered for as many as
    // the table opens (see quieted()); each of them may hold a run feed and
    // a sealed index.
    [[nodiscard]] static std::size_t
    recent_owners(const segment_table_config& config) noexcept {
        return std::size_t{config.maximum_writable}
               + config.maximum_open_sealed;
    }
    [[nodiscard]] static std::size_t
    owner_capacity(const segment_table_config& config) noexcept {
        return recent_owners(config) + config.maximum_writable
               + config.maximum_prepared + config.maximum_deleting;
    }
    // What make() charges of each budget, before the reservations' own
    // state; the seal slots' grants are reserved apart.
    [[nodiscard]] static runtime::result<table_charge> owned_charge(
      const workload_budget& writing,
      const workload_budget& reading,
      const segment_table_config& config) {
        const auto recent = recent_owners(config);
        const auto capacity = owner_capacity(config);
        const auto instance = writing.allocation_charge(
          byte_count{sizeof(segment_table)});
        const auto slots = writing.allocation_charge(
          byte_count{capacity * sizeof(std::unique_ptr<owner>)});
        const auto each = owner_charge(writing);
        const auto marks = chunked_allocation_charge(
          writing, recent, sizeof(std::optional<quiet_mark>));
        const auto grants = writing.allocation_charge(
          byte_count{config.maximum_seals * sizeof(segment_seal_grants)});
        const auto unpassed = marks_charge(writing, config);
        const auto runs = segment_runs::object_charge(reading);
        const auto index = index_type::object_charge(reading);
        if (!instance) return runtime::failure(instance.error());
        if (!slots) return runtime::failure(slots.error());
        if (!each) return runtime::failure(each.error());
        if (!marks) return runtime::failure(marks.error());
        if (!grants) return runtime::failure(grants.error());
        if (!unpassed) return runtime::failure(unpassed.error());
        if (!runs) return runtime::failure(runs.error());
        if (!index) return runtime::failure(index.error());
        return table_charge{
          byte_count{
            instance->value() + slots->value() + capacity * each->value()
            + marks->value() + grants->value() + unpassed->value()},
          byte_count{recent * (runs->value() + index->value())}};
    }
    // Not noexcept: the task scope, made last, allocates. If it cannot,
    // nothing made before it needs closing and make() answers the failure.
    segment_table(
      providers given,
      segment_table_config config,
      workload_reservation held,
      workload_reservation companions,
      std::vector<std::unique_ptr<owner>> owners,
      seastar::chunked_vector<std::optional<quiet_mark>> quiet,
      std::vector<segment_seal_grants> sealing,
      unpassed_restart_marks marks)
      : held_(std::move(held))
      , companions_(std::move(companions))
      , files_(given.files)
      , ownership_(given.ownership)
      , devices_(given.devices)
      , shard_(given.shard)
      , append_(given.append)
      , checkpoint_(given.checkpoint)
      , control_(given.control)
      , decisions_(given.decisions)
      , zeros_(std::move(given.zeros))
      , ids_(given.ids)
      , cache_(given.cache)
      , residency_(given.residency)
      , rebuilds_(given.rebuilds)
      , writing_(given.writing)
      , reading_(given.reading)
      , rebuilding_(given.rebuilding)
      , placement_(given.placement)
      , config_(config)
      , unsealed_(config.unsealed_target, minimum_restart_roll_bytes)
      , owners_(std::move(owners))
      , seals_(config.maximum_seals)
      , removals_(config.maximum_deletions)
      , writable_(config.maximum_writable)
      , adoptable_(std::size_t{2} * config.maximum_writable)
      , creations_(config.maximum_creations)
      , prepared_(config.maximum_prepared)
      , deleting_(config.maximum_deleting)
      , named_(config.restart_headroom())
      , marks_(std::move(marks))
      , quiet_(std::move(quiet))
      , sealing_(std::move(sealing)) {
        sealing_free_ = (std::uint32_t{1} << config.maximum_seals) - 1U;
        if (checkpoint_) {
            wal_owner_ = checkpoint_->owner();
        } else {
            for (const auto& spec : devices_)
                if (spec.controls())
                    if (const auto owner = spec.shard_owner(shard_))
                        wal_owner_ = *owner;
        }
        // No segment of this shard is attached yet: every PREPARE there is
        // lies below where the WAL ends now.
        if (const auto end = append_.wal_end())
            quiet_floor_ = *end;
        else
            quiet_lost_ = true;
        for (std::size_t i = 0; i != devices_.size(); ++i)
            if (devices_[i].stores_data())
                spares_[i].emplace(
                  files_, devices_[i], shard_, config_.maximum_spares);
    }

    [[nodiscard]] static auto failed(errc code) noexcept {
        return runtime::failure(detail::path_error(code));
    }

    [[nodiscard]] const local_device_spec*
    store(device_store_id device) const noexcept {
        for (const auto& spec : devices_)
            if (spec.owner.device() == device && spec.stores_data())
                return &spec;
        return nullptr;
    }
    [[nodiscard]] auto position(const segment_context& context) const noexcept {
        return std::lower_bound(
          owners_.begin(),
          owners_.end(),
          context,
          [](const auto& held, const segment_context& wanted) {
              return held->context.canonical_less(wanted);
          });
    }
    [[nodiscard]] owner* find(const segment_context& context) const noexcept {
        const auto at = position(context);
        return at != owners_.end() && (*at)->context == context ? at->get()
                                                                : nullptr;
    }
    [[nodiscard]] std::size_t count(segment_life life) const noexcept {
        return static_cast<std::size_t>(std::count_if(
          owners_.begin(), owners_.end(), [life](const auto& held) {
              return held->life == life;
          }));
    }
    // What each bound counts, from an owner's state; settle() gives back the
    // rest. Writable: being created, a writer open that has not failed, or,
    // whatever its life, a slot of the append owner still attached: the
    // append owner has a slot for each writable place.
    [[nodiscard]] static bool counts_writable(const owner& of) noexcept {
        return of.life == segment_life::creating
               || (of.writer && of.life != segment_life::failed && !of.discarding)
               || of.target;
    }
    // Recovering: created, written or sealed, found unsealed, or failed and not
    // published sealed. A seal that lent its row counts as sealed; one sealed
    // with no sealed place keeps its row, so owners never outnumber rows.
    [[nodiscard]] static bool counts_adoptable(const owner& of) noexcept {
        if (of.row_lent) return false;
        switch (of.life) {
        case segment_life::creating:
        case segment_life::writable:
        case segment_life::sealing:
        case segment_life::recovering:
            return true;
        case segment_life::failed:
            return !of.published && !of.unactivated;
        case segment_life::deleting:
            return of.discarding && !of.published && !of.unactivated;
        case segment_life::sealed:
            return of.surplus;
        case segment_life::prepared:
            return false;
        }
        return false;
    }
    // Among the prepared: prepared, being activated, or failed while
    // prepared, and so also while such a failed one is removed.
    [[nodiscard]] static bool counts_prepared(const owner& of) noexcept {
        return of.life == segment_life::prepared
               || (of.life == segment_life::creating && of.descriptor)
               || (of.unactivated && (of.life == segment_life::failed || (of.life == segment_life::deleting && of.discarding)));
    }
    // Among those being removed: one that did not fail first.
    [[nodiscard]] static bool counts_deleting(const owner& of) noexcept {
        return of.life == segment_life::deleting && !of.discarding;
    }
    // What its file holds unsealed, and among the untold while appending.
    void count_unsealed(owner& of) noexcept {
        const bool counted = counts_adoptable(of)
                             && of.life != segment_life::deleting
                             && of.life != segment_life::sealed;
        const bool untold = of.life == segment_life::writable && !of.closing
                            && !of.told.has(segment_roll_reason::restart_bound)
                            && !of.untold.has(
                              segment_roll_reason::restart_bound);
        if (unsealed_.count(of.unsealed, counted, untold) && told_) {
            restart_due_ = true;
            stir();
        }
    }
    void wrote(owner& of, std::uint64_t bytes) noexcept {
        if (unsealed_.wrote(of.unsealed, bytes) && told_) {
            restart_due_ = true;
            stir();
        }
    }
    // Tells restart_bound to the largest untold appending segment over the
    // floor; true when the turn should tell the next. Never suspends.
    bool tell_restart_bound() noexcept {
        if (!unsealed_.over()) return false;
        auto* chosen = unsealed_.largest(
          owners_,
          [](const std::unique_ptr<owner>& of) -> const unsealed_share* {
              return of->life == segment_life::writable && !of->closing
                       ? &of->unsealed
                       : nullptr;
          });
        if (!chosen) return false;
        auto& told = **chosen;
        const bool kept = keep(
          told, segment_roll_reasons{segment_roll_reason::restart_bound});
        count_unsealed(told);
        return kept && unsealed_.over();
    }
    // Every life change, writer reset and detach passes here: places the state
    // no longer counts in go back, granting waiters, and state waiters are
    // told. It never takes a place.
    void settle(owner& of) noexcept {
        count_unsealed(of);
        if (!counts_writable(of)) of.held.writable.return_all();
        if (!counts_adoptable(of)) hand_over(of.held.adoptable);
        if (!of.making) of.held.creation.return_all();
        if (!counts_prepared(of)) of.held.prepared.return_all();
        if (!counts_deleting(of)) of.held.deleting.return_all();
        tell(of.waiters);
        check_places();
    }
    static void tell(waiter_list& waiting) noexcept {
        while (!waiting.empty())
            static_cast<void>(waiting.front().tell({}));
    }
    // A freed recovering place goes first to the longest-waiting kept segment,
    // ahead of every waiting creation and activation.
    void hand_over(runtime::unit_queue::units& place) noexcept {
        if (place.count() != 0 && granted_ != adoptions_.size()) {
            adoptions_[granted_++]->held.adoptable = std::move(place);
            tell(adopting_);
            return;
        }
        place.return_all();
    }
    [[nodiscard]] bool
    waiting_adoption(const segment_context& context) const noexcept {
        for (auto i = taken_; i != adoptions_.size(); ++i)
            if (adoptions_[i]->context == context) return true;
        return false;
    }
    static void recovered_as(
      owner& made,
      const segment_recovery& recovery,
      const std::optional<local_wal_cursor>& head_start) noexcept {
        made.recovered = recovery.target;
        made.config = recovery.writer;
        made.config.retry_object.reset();
        made.quiet = head_start;
        made.recovered_end = recovery.end;
        made.recovered_times = recovery.times;
        made.set_aside = recovery.set_aside;
        // Its recovered seal walks data start to R; on a set-aside device,
        // none.
        if (made.recovered && made.recovered->placement)
            made.unsealed.bytes
              = recovered_end(made).value()
                - made.recovered->placement->data_start.value();
    }
    void told_recovered(owner& made) noexcept {
        if (!told_) return;
        made.untold.add(segment_roll_reasons{segment_roll_reason::recovered});
        untold_.push_back(made);
        stir();
    }
    // Takes in kept segments in order as places are handed; allocates nothing.
    seastar::future<> take_in() {
        for (;;) {
            while (!closing_ && taken_ != granted_
                   && owners_.size() != owners_.capacity()) {
                auto* made = adoptions_[taken_].get();
                owners_.insert(
                  position(made->context), std::move(adoptions_[taken_]));
                ++taken_;
                settle(*made);
                told_recovered(*made);
            }
            if (closing_ || taken_ == adoptions_.size()) {
                // A segment kept later starts this again.
                taking_in_ = false;
                co_return;
            }
            runtime::waiter<void> granted;
            static_cast<void>(co_await granted.enlist(
              adopting_, nullptr, no_wheel(), std::nullopt));
        }
    }
    // In a build with debug assertions: each owner holds exactly the places
    // its state counts in, and each bound has lent exactly what its owners
    // hold, beside what callers take for owners they have not changed yet.
    void check_places() const noexcept {
#if KWAQUE_ENABLE_DEBUG_ASSERTIONS
        std::array<std::size_t, 5> held{};
        for (const auto& of : owners_) {
            const std::array<std::pair<bool, std::size_t>, 5> each{
              {{counts_writable(*of), of->held.writable.count()},
               {counts_adoptable(*of), of->held.adoptable.count()},
               {of->making, of->held.creation.count()},
               {counts_prepared(*of), of->held.prepared.count()},
               {counts_deleting(*of), of->held.deleting.count()}}};
            for (std::size_t i = 0; i != each.size(); ++i) {
                KWAQUE_INVARIANT(
                  invariant_id{"KQ-SEGMENT-TABLE-PLACES"},
                  each[i].second == (each[i].first ? 1U : 0U),
                  "a segment owner holds other places than its state "
                  "counts in");
                held[i] += each[i].second;
            }
        }
        const std::array<std::pair<const runtime::unit_queue*, std::size_t>, 5>
          bounds{
            {{&writable_, config_.maximum_writable},
             {&adoptable_, std::size_t{2} * config_.maximum_writable},
             {&creations_, config_.maximum_creations},
             {&prepared_, config_.maximum_prepared},
             {&deleting_, config_.maximum_deleting}}};
        // Places handed to segments kept to be taken in are theirs, rows
        // seals lent are their marks', and places a start's owed rows hold
        // are theirs.
        held[1] += granted_ - taken_ + rows_lent_;
        for (const auto& owed : owed_)
            if (owed) {
                held[3] += owed->prepared;
                held[4] += owed->deleting;
            }
        for (std::size_t i = 0; i != bounds.size(); ++i) {
            const auto lent = bounds[i].second
                              - bounds[i].first->available_units();
            KWAQUE_INVARIANT(
              invariant_id{"KQ-SEGMENT-TABLE-LENT"},
              acquiring_ == 0 ? lent == held[i] : lent >= held[i],
              "a bound of the segment table lent other than its owners "
              "hold");
        }
        // Each place among the sealed a restart names is a kept mark's or a
        // seal's that waits for its own, and a seal holds one at most; the
        // marks beyond those places are kept in lent rows.
        const auto named = config_.restart_headroom()
                           - named_.available_units();
        const auto placed = marks_.size() - std::min(marks_.size(), rows_lent_);
        KWAQUE_INVARIANT(
          invariant_id{"KQ-SEGMENT-TABLE-NAMED"},
          named_.is_broken()
            || (rows_lent_ <= marks_.size() && placed <= named && named <= placed + marking_),
          "a place among the sealed segments a restart names was lent to "
          "no mark and no seal");
#endif
    }
    // Whether a seal failed at or after publishing its sealed pointer, which
    // may be durable though the seal reported none.
    [[nodiscard]] static bool maybe_sealed(const owner& failed) noexcept {
        return failed.unwritten_published
               || (failed.writer && failed.writer->seal_progress().pointer.disposition != local_publication_disposition::untouched);
    }
    // Whether what a caller holds a sealed segment to be is of `context`,
    // as far as it says so itself. The device says the rest.
    [[nodiscard]] static bool names(
      const sealed_segment_expectation& held,
      const segment_context& context) noexcept {
        return held.publication.segment == context
               && held.descriptor.segment == context
               && held.history.segment == context
               && held.publication.state == local_object_state::sealed
               && held.roots.size() == held.publication.roots.size();
    }
    // The table was reserved for as many owners as it may hold.
    [[nodiscard]] owner* insert(
      const segment_context& context,
      const local_device_spec& device,
      segment_life life) {
        if (owners_.size() == owners_.capacity()) return nullptr;
        try {
            auto made = std::make_unique<owner>(context, device, life);
            made->sessions.watch(&reads_ended, this);
            return owners_.insert(position(context), std::move(made))->get();
        } catch (const std::bad_alloc&) {
            return nullptr;
        }
    }
    // An owner leaves the table: whoever waits on it is told first, and
    // finds it gone; its places go with it.
    void erase(owner& gone) noexcept {
        // An undone WAL-reading decision is carried out by the next start from
        // its cutoff, which stays kept until the last checkpoint unless it is
        // removed.
        if (gone.cutoff && checkpoint_ && gone.life != segment_life::deleting) {
            checkpoint_->keep_cutoff();
            // Seals waiting for a place now wait for one no checkpoint can
            // free.
            tell_places();
        }
        static_cast<void>(unsealed_.count(gone.unsealed, false, false));
        retire(gone);
        end_publication(gone);
        if (gone.freed_for) *gone.freed_for = true;
        tell(gone.waiters);
        hand_over(gone.held.adoptable);
        owners_.erase(position(gone.context));
        tell_room();
        tell(adopting_);
        check_places();
    }
    static void reads_ended(void* table) noexcept {
        static_cast<segment_table*>(table)->tell_room();
    }

    // Noted inside writer or append-owner steps, so it is told from the table's
    // own turn. Nothing already told or waiting is noted again.
    bool keep(owner& of, segment_roll_reasons why) noexcept {
        if (!told_ || of.life != segment_life::writable || of.closing)
            return false;
        const auto fresh = why.without(of.told).without(of.untold);
        if (fresh.empty()) return false;
        of.untold.add(fresh);
        if (!of.telling.is_linked()) untold_.push_back(of);
        return true;
    }
    void note(owner& of, segment_roll_reasons why) noexcept {
        if (keep(of, why)) stir();
    }
    // Arms a segment's lifetime at its first accepted group.
    void aged(owner& begun, runtime::monotonic_time deadline) noexcept {
        if (
          !told_ || !deadlines_ || begun.life != segment_life::writable
          || begun.closing || begun.lifetime.linked())
            return;
        begun.lifetime.table = this;
        begun.lifetime.of = &begun;
        if (
          deadlines_->arm(
            begun.lifetime, deadline, runtime::deadline_wheel::precision::exact)
          == runtime::deadline_wheel::insertion::due) {
            note(begun, segment_roll_reasons{segment_roll_reason::age});
            return;
        }
        ++aging_;
    }
    // Runs between tasks from the deadlines; allocates and waits for nothing.
    static void lifetime_ended(runtime::wheel_entry& entry) noexcept {
        auto& ended = static_cast<lifetime_entry&>(entry);
        auto& table = *ended.table;
        --table.aging_;
        table.note(*ended.of, segment_roll_reasons{segment_roll_reason::age});
    }
    void end_lifetime(owner& gone) noexcept {
        if (gone.lifetime.cancel()) --aging_;
    }
    void retire(owner& gone) noexcept {
        end_lifetime(gone);
        if (gone.telling.is_linked()) untold_.erase(untold_.iterator_to(gone));
        gone.untold = {};
        unplace(gone);
    }
    // One that made nothing gives its share back.
    void unplace(owner& gone, bool unused = false) noexcept {
        if (!gone.placed || !placement_) return;
        placement_->unplaced(
          gone.device->owner.device(), unused ? gone.bound : byte_count{});
        gone.placed = false;
    }
    void stir() noexcept {
        stirred_ = true;
        wake_.broadcast();
    }

    // The table's one telling task; it waits only for a note.
    seastar::future<> tell_loop() {
        for (;;) {
            stirred_ = false;
            if (restart_due_) {
                restart_due_ = false;
                while (tell_restart_bound())
                    co_await seastar::coroutine::maybe_yield();
            }
            while (!untold_.empty()) {
                auto& next = untold_.front();
                untold_.pop_front();
                const segment_roll_report report{next.context, next.untold};
                next.told.add(next.untold);
                next.untold = {};
                // Its receiver may call back and close this owner: nothing
                // of it is used from here on.
                told_(report);
            }
            if (untelling_) break;
            while (!stirred_)
                co_await wake_.when();
        }
    }
    [[nodiscard]] segment_runs_config runs_config(owner& read) {
        segment_runs_config made{
          config_.runs,
          config_.feed_bytes,
          config_.feed_linger_nanoseconds,
          []() noexcept { return Clock::now(); },
          [this, context = read.context, device = read.device->owner.device()](
            const runtime::operation_error& why) noexcept {
              told(context, device, why);
          }};
        made.tail_device_reads = &tail_device_reads_;
        made.wrote = [this, &read](std::uint64_t bytes) noexcept {
            wrote(read, bytes);
        };
        return made;
    }
    // A segment's own failure, told: see report_failures(). Anything else
    // is its caller's alone.
    void told(
      const segment_context& context,
      device_store_id device,
      const runtime::operation_error& why) noexcept {
        if (!failures_) return;
        auto path = local_storage_path::damage;
        if (
          why.code() != errc::corrupt_data
          && why.code() != errc::malformed_data) {
            if (device_verdict_of(why).state == device_state::healthy) return;
            path = local_storage_path::segment;
        }
        runtime::first_failure failure;
        failure.observe(why);
        failures_(local_storage_failure{path, context, failure, device});
    }
    void told(const owner& of, const runtime::first_failure& why) noexcept {
        if (const auto& error = why.error())
            told(of.context, of.device->owner.device(), *error);
    }

    // Starts closing an owner whose `closing` its caller made; it may be gone
    // on return. An attempt that could not start leaves it as it was.
    [[nodiscard]] runtime::result<void> start_close(owner& closed) {
        runtime::result<void> spawned;
        try {
            spawned = tasks_.spawn(
              [this, &closed] { return run_close(closed); });
        } catch (...) {
            spawned = runtime::failure(
              detail::path_error(errc::resource_exhausted));
        }
        if (!spawned) closed.closing.reset();
        return spawned;
    }
    // One step of a close: what it fails with is kept, and the next step
    // runs all the same.
    template<typename Step>
    static seastar::future<> joined(runtime::first_failure& kept, Step step) {
        try {
            kept.observe(co_await step());
        } catch (...) {
            kept.observe(std::current_exception());
        }
    }

    // `on`'s latch, shared with the WAL writer and every writer there, and with
    // the table's spares there.
    runtime::result<device_latch_ptr> latch_for(const local_device_spec& on) {
        auto latch = append_.device_latch_of(on.owner.device());
        if (!latch) return runtime::failure(latch.error());
        if (auto* pool = spares_on(on)) pool->share_device_latch(*latch);
        return latch;
    }
    // A writer made here shares the latch of its device with the WAL
    // writer and every other writer there, from before its first write, and
    // the shard's zeros with them all.
    runtime::result<void>
    lend(segment_writer_config& config, const local_device_spec& on) {
        auto latch = latch_for(on);
        if (!latch) return runtime::failure(latch.error());
        config.device_latch = std::move(*latch);
        config.zeros = zeros_;
        return {};
    }
    // A removal step's outcome, kept in its device's latch (latched()).
    template<typename T>
    runtime::result<T>
    latched(const local_device_spec& on, runtime::result<T> outcome) {
        const auto latch = latch_for(on);
        return storage::latched(
          latch ? *latch : device_latch_ptr{}, std::move(outcome));
    }
    // What a prepared segment's files take on its device, and a spare's part.
    struct prepared_files final {
        byte_count bytes, spare;
    };
    seastar::future<runtime::result<prepared_files>> prepare_owned(
      owner& made,
      segment_creation request,
      codec::cooperative_work& work,
      bool& touched) {
        const auto reserved = co_await ids_.allocate_object(work);
        if (!reserved) co_return runtime::failure(reserved.error());
        request.writer.retry_object = *reserved;
        if (auto shared = lend(request.writer, *made.device); !shared)
            co_return runtime::failure(shared.error());
        made.descriptor = request.descriptor;
        made.config = request.writer;
        auto writer = writer_type::make_new(
          files_,
          ownership_,
          *made.device,
          shard_,
          request.descriptor,
          model::range_logical_end{},
          writing_,
          request.writer);
        if (!writer) co_return runtime::failure(writer.error());
        touched = true;
        auto files = co_await (*writer)->prepare_files(
          work, spares_on(*made.device));
        const auto spare = (*writer)->spare_bytes();
        runtime::first_failure kept;
        co_await joined(kept, [&writer] { return (*writer)->close(); });
        if (!files) co_return runtime::failure(files.error());
        if (auto closed = detail::settled(kept); !closed)
            co_return runtime::failure(closed.error());
        co_return prepared_files{*files, spare};
    }
    // Whether a new segment's writes are whole units of its device: below the
    // device's segment alignment they would share its blocks, or leave direct
    // I/O.
    [[nodiscard]] static bool written_whole(
      const local_segment_descriptor& descriptor,
      const local_device_spec& on) noexcept {
        return descriptor.alignment.bytes() >= on.segment_alignment.bytes();
    }
    // A data device with no room left whose oldest spare is at least
    // `bytes`, among those `named` allows.
    [[nodiscard]] std::optional<device_store_id> covering_spare(
      byte_count bytes, std::optional<device_store_id> named) noexcept {
        for (std::size_t i = 0; i != devices_.size(); ++i) {
            const auto id = devices_[i].owner.device();
            if (!spares_[i] || (named && *named != id)) continue;
            const auto oldest = spares_[i]->oldest();
            if (
              oldest && *oldest >= bytes
              && placement_->state(id, Clock::now()) == device_state::low)
                return id;
        }
        return std::nullopt;
    }
    seastar::future<runtime::result<void>> activate_owned(
      owner& made,
      const segment_activation& activation,
      codec::cooperative_work& work,
      seastar::abort_source* abort) {
        if (!made.config.retry_object) {
            const auto reserved = co_await ids_.allocate_object(work);
            if (!reserved) co_return runtime::failure(reserved.error());
            made.config.retry_object = *reserved;
        }
        try {
            auto fed = active_sparse_index::make(
              config_.stride,
              sparse_index_capacity(
                config_.stride,
                made.descriptor->maximum_data_bytes,
                made.config.admission.maximum_blocks),
              writing_);
            if (!fed) co_return runtime::failure(fed.error());
            made.feeding = std::make_unique<active_sparse_index>(
              std::move(*fed));
        } catch (const std::bad_alloc&) {
            co_return failed(errc::resource_exhausted);
        }
        if (auto shared = lend(made.config, *made.device); !shared)
            co_return shared;
        auto writer = writer_type::make_new(
          files_,
          ownership_,
          *made.device,
          shard_,
          *made.descriptor,
          activation.logical_origin,
          writing_,
          made.config,
          activation.append_floor);
        if (!writer) co_return runtime::failure(writer.error());
        made.writer = std::move(*writer);
        co_return co_await attach_owned(
          made,
          activation.readers,
          [&made, &work] { return made.writer->activate_prepared(work); },
          abort);
    }
    // What follows a writer's making for a creation and an activation.
    template<typename Open>
    seastar::future<runtime::result<void>> attach_owned(
      owner& made,
      std::uint32_t readers,
      Open open,
      seastar::abort_source* abort) {
        // Before the first group, so that the lifetime's beginning is not
        // missed.
        if (told_) {
            auto watched = made.writer->observe_roll(
              {[this, &made](runtime::monotonic_time deadline) noexcept {
                   aged(made, deadline);
               },
               [this, &made](segment_roll_reasons why) noexcept {
                   note(made, why);
               }});
            if (!watched) co_return watched;
        }
        if (auto opened = co_await open(); !opened) co_return opened;
        const auto boundary = made.writer->capture();
        if (!boundary) co_return runtime::failure(boundary.error());
        auto runs = segment_runs::make(
          cache_, reading_, boundary->history(), runs_config(made));
        if (!runs) co_return runtime::failure(runs.error());
        made.runs = std::move(*runs);
        // Before the first group, which is then fed: a segment's first
        // block is an anchor.
        made.runs->establish(readers);
        // Before the first group, so that no block is missed.
        if (
          auto observed = made.writer->observe_blocks(
            made.runs->observer(*made.feeding));
          !observed)
            co_return observed;
        // Every attached segment holds a writable place, and the append
        // owner has a slot for each place: this one, holding its place,
        // finds a slot free, or one still leaving the segment that last
        // held it, and waits for that one under its caller's abort.
        auto target = append_.attach(*made.writer);
        while (!target && target.error().code() == errc::queue_full) {
            const auto vacant = co_await append_.vacancy(abort);
            if (!vacant) co_return runtime::failure(vacant.error());
            if (!*vacant) break;
            target = append_.attach(*made.writer);
        }
        if (!target) co_return runtime::failure(target.error());
        made.target = *target;
        co_return runtime::result<void>{};
    }
    seastar::future<runtime::result<void>> create_owned(
      owner& made,
      segment_creation request,
      codec::cooperative_work& work,
      seastar::abort_source* abort) {
        const auto reserved = co_await ids_.allocate_object(work);
        if (!reserved) co_return runtime::failure(reserved.error());
        request.writer.retry_object = *reserved;
        if (auto shared = lend(request.writer, *made.device); !shared)
            co_return shared;
        try {
            auto fed = active_sparse_index::make(
              config_.stride,
              sparse_index_capacity(
                config_.stride,
                request.descriptor.maximum_data_bytes,
                request.writer.admission.maximum_blocks),
              writing_);
            if (!fed) co_return runtime::failure(fed.error());
            made.feeding = std::make_unique<active_sparse_index>(
              std::move(*fed));
        } catch (const std::bad_alloc&) {
            co_return failed(errc::resource_exhausted);
        }
        auto writer = writer_type::make_new(
          files_,
          ownership_,
          *made.device,
          shard_,
          request.descriptor,
          request.logical_origin,
          writing_,
          request.writer,
          request.append_floor);
        if (!writer) co_return runtime::failure(writer.error());
        made.writer = std::move(*writer);
        auto* spares = spares_on(*made.device);
        co_return co_await attach_owned(
          made,
          request.readers,
          [&made, &work, spares] {
              return made.writer->create_new(work, spares);
          },
          abort);
    }

    // seal_failed() and seal_recovered() share this body; they differ in layout
    // source, quiet mark, held cutoff and the device-failure stop.
    seastar::future<segment_failed_seal> seal_unwritten(
      segment_context context,
      runtime::file_position end,
      std::uint64_t owner_decision_id,
      segment_life from) {
        assert_current();
        const visit called{*this};
        segment_failed_seal output;
        const auto control = std::find_if(
          devices_.begin(), devices_.end(), [](const auto& spec) {
              return spec.controls();
          });
        auto* found = find(context);
        acquisition order;
        for (;;) {
            if (closing_ || !found || found->closing) {
                output.failure.observe(
                  detail::path_error(found ? errc::closed : errc::not_found));
                co_return output;
            }
            if (from == segment_life::recovering) {
                if (found->set_aside) {
                    output.failure.observe(
                      detail::path_error(errc::unavailable));
                    co_return output;
                }
                if (
                  found->life != segment_life::recovering || !found->recovered
                  || !control_ || !decisions_ || control == devices_.end()) {
                    output.failure.observe(
                      detail::path_error(errc::wrong_context));
                    co_return output;
                }
                break;
            }
            if (
              found->life != segment_life::failed || !found->kind
              || *found->kind == segment_failure_kind::internal
              || !found->writer || !control_ || !decisions_
              || control == devices_.end()) {
                output.failure.observe(detail::path_error(errc::wrong_context));
                co_return output;
            }
            if (found->released && found->quiet) break;
            if (!found->releasing) {
                output.failure = found->debt.failed() ? found->debt
                                                      : found->failure;
                co_return output;
            }
            order.next(rank::state);
            runtime::waiter<void> ended;
            static_cast<void>(co_await ended.enlist(
              found->waiters, nullptr, no_wheel(), std::nullopt));
            // It may have left the table meanwhile.
            found = find(context);
        }
        const auto target = unwritten_target(*found);
        const auto& descriptor = target.descriptor;
        const auto data_start = found->writer
                                  ? found->writer->header_end()
                                  : std::optional{target.placement->data_start};
        const auto sealable = found->writer
                                ? sealable_end(*found)
                                : std::optional{recovered_end(*found)};
        if (!data_start || !sealable || end < *data_start || end > *sealable) {
            output.failure.observe(detail::path_error(errc::invalid_argument));
            co_return output;
        }
        // A failure seal above its data start reads the WAL from a held cutoff;
        // a recovered seal ends within R, so its plan is empty.
        const bool reads_wal = found->writer && end > *data_start;
        const stay inside{*this, *found};
        // Sealed place, then seal slot, then turn: a seal of the same owner
        // queued first never waits on this one's turn. A segment listed as
        // recovering holds its row and waits for no place, unless a kept
        // segment waits for that row.
        const marking placing{*this};
        const bool own_row = found->held.adoptable.count() == 1
                             && !(
                               granted_ != adoptions_.size()
                               && named_.available_units() != 0
                               && named_.waiters() == 0);
        std::optional<runtime::unit_queue::units> place;
        if (!own_row) {
            auto taken = co_await named_place(*found, order);
            if (!taken) {
                output.failure.observe(taken.error());
                co_return output;
            }
            place.emplace(std::move(*taken));
        }
        const auto held = co_await slot_then_turn(*found, order);
        const auto slot = held.slot();
        if (closing_ || found->closing || found->life != from) {
            output.failure.observe(detail::path_error(errc::closed));
            co_return output;
        }
        // From here until it makes the segment sealed, or ends, a removal
        // is refused as one of a segment still written.
        found->unwritten_sealing = true;
        const auto unflagged = seastar::defer(
          [found] noexcept { found->unwritten_sealing = false; });
        seastar::abort_source abort;
        codec::cooperative_work work{config_.policy, abort};
        // The cutoff its plan is classified from, held until sealed
        // publication; a hold this attempt took is let go when no decision can
        // be durable.
        bool holding = false, decided_maybe = false;
        if (reads_wal && checkpoint_ && !found->cutoff) {
            order.next(rank::hold);
            auto taken = co_await checkpoint_->hold_cutoff(&abort);
            if (!taken) {
                output.failure.observe(taken.error());
                co_return output;
            }
            found->cutoff.emplace(std::move(*taken));
            holding = true;
        }
        const auto undecided = seastar::defer(
          [found, &holding, &decided_maybe] noexcept {
              if (holding && !decided_maybe) found->cutoff.reset();
          });
        const auto snapshot = control_->snapshot();
        if (!snapshot) {
            output.failure.observe(snapshot.error());
            co_return output;
        }
        auto wal = config_.wal_scan;
        wal.metadata = config_.metadata;
        auto limits = config_.scan;
        limits.metadata = config_.metadata;
        const recovery_suffix_source source{
          devices_,
          snapshot->fields,
          found->cutoff ? found->cutoff->from() : control_->checkpoint_end(),
          target,
          wal,
          found->quiet};
        // Refused for space, by its device or a control publication that
        // changed nothing: the same seal, asked again once a sample shows room,
        // goes on.
        const auto control_room = [&](const runtime::operation_error& why) {
            return refuses_space(why) && !decisions_->fenced()
                   && !control_->fenced();
        };
        // From here a decision may be durable, though the resolution fail.
        decided_maybe = true;
        auto decided = co_await resolve_recovered_seal(
          *decisions_,
          files_,
          ownership_,
          *control,
          *found->device,
          shard_,
          source,
          {context, end, owner_decision_id},
          writing_,
          limits,
          work);
        if (!decided) {
            output.room_wanted = control_room(decided.error());
            output.failure.observe(decided.error());
            co_return output;
        }
        output.decided = decided->decided;
        output.gap = decided->gap;
        output.at = decided->at;
        if (!decided->decided) {
            // The layout could not be proved: nothing was decided.
            decided_maybe = false;
            co_return output;
        }
        if (decided->decided->status == recovery_decision_status::conflict) {
            output.failure.observe(detail::path_error(errc::wrong_context));
            co_return output;
        }
        // A device set aside takes no write: the next start seals it, from
        // the cutoff its plan was classified from.
        if (found->kind && *found->kind == segment_failure_kind::device) {
            if (found->cutoff) {
                checkpoint_->keep_cutoff();
                tell_places();
            }
            co_return output;
        }
        auto config = found->writer ? found->writer->config() : found->config;
        const auto reserved = co_await ids_.allocate_object(work);
        if (!reserved) {
            output.room_wanted = control_room(reserved.error());
            output.failure.observe(reserved.error());
            co_return output;
        }
        config.retry_object = *reserved;
        if (auto shared = lend(config, *found->device); !shared) {
            output.failure.observe(shared.error());
            co_return output;
        }
        // With the index its walk builds, charged as its writable index was
        // and held while this seal runs.
        std::unique_ptr<active_sparse_index> indexed;
        bool pointer = false;
        auto executed = co_await execute_recovered_seal_indexed<Clock>(
          files_,
          ownership_,
          *control,
          *found->device,
          shard_,
          source,
          decided->decided->record.pin,
          writing_,
          config,
          limits,
          config_.stride,
          ids_,
          indexed,
          work,
          &sealing_[slot],
          &walks_,
          config_.seal_write_bytes,
          &pointer);
        // An attempt that began to publish the sealed pointer may have left
        // the segment sealed on its device, whatever it answers.
        if (pointer) found->unwritten_published = true;
        if (!executed) {
            output.room_wanted = refuses_space(executed.error());
            output.failure.observe(executed.error());
            co_return output;
        }
        output.sealed = *executed;
        if (executed->unresolved != recovered_seal_gap::none) {
            output.gap = executed->unresolved;
            output.at = executed->at;
            co_return output;
        }
        if (executed->seal.failure.failed()) {
            if (const auto& why = executed->seal.failure.error())
                output.room_wanted = refuses_space(*why);
            output.failure = executed->seal.failure;
            co_return output;
        }
        if (!executed->seal.extent || !executed->publication) co_return output;
        // Sealed on its device: the publication takes over from the
        // checkpoint's entries and pinned PREPAREs; its decision's cutoff is
        // held no more.
        found->cutoff.reset();
        output.sealed->mark = own_row ? covered(
                                          *executed->publication,
                                          found->quiet,
                                          found->held.adoptable,
                                          found->debt,
                                          found)
                                      : covered(
                                          *executed->publication,
                                          found->quiet,
                                          *place,
                                          found->debt);
        if (
          const auto released = append_.discharge_pinned(
            *executed->publication);
          !released && released.error().code() != errc::not_found)
            found->debt.observe(released.error());
        // What its pinned PREPAREs held of the cutoff is held no more.
        tell_places();
        try {
            found->extent = *executed->seal.extent;
            found->expected.emplace(
              sealed_segment_expectation{
                found->device->owner.device(),
                *executed->generation,
                *executed->publication,
                descriptor,
                executed->roots,
                segment_history_context{
                  context,
                  descriptor.alignment,
                  *data_start,
                  target.logical_origin,
                  descriptor.physical_origin,
                  descriptor.profile},
                *executed->seal.extent});
            output.expected
              = seastar::make_lw_shared<const sealed_segment_expectation>(
                *found->expected);
        } catch (const std::bad_alloc&) {
            found->debt.observe(detail::path_error(errc::resource_exhausted));
        }
        found->sessions.revoke();
        if (found->writer) {
            co_await joined(
              found->debt, [found] { return found->writer->close(); });
            found->writer.reset();
        }
        forget_facts(*found);
        found->feeding.reset();
        // An unnamed index answers from memory, frozen, until it is named.
        if (indexed && !executed->seal.index && !indexed->empty()) {
            if (!indexed->frozen()) {
                indexed->durable(executed->seal.extent->coverage.bytes().end());
                indexed->freeze();
            }
            found->feeding = std::move(indexed);
            found->keeps_fed = true;
        }
        // Its place among the sealed, as a live seal takes one: a try,
        // never a wait. With none its owner goes once this seal has left.
        bool room = false;
        try {
            room = co_await make_room();
        } catch (...) {
            found->debt.observe(std::current_exception());
        }
        // One step from here to the sealed state, where the place is its
        // own.
        if (found->runs) found->runs->seal();
        found->life = segment_life::sealed;
        found->unwritten_sealing = false;
        found->published = true;
        found->used = ++uses_;
        found->surplus = !room;
        if (room) --arriving_;
        settle(*found);
        owe_index(*found);
        // An index its device failed to publish fails the device, as a
        // write of the segment's own there would (see told()); the seal
        // stands, and the index is owed.
        if (!executed->seal.index) told(*found, executed->index_failure);
        // Its durable sealed publication retires its decision; a failed
        // retirement changes nothing here, and the next start retires the file.
        try {
            static_cast<void>(co_await decisions_->retire_superseded(context));
        } catch (...) {
        }
        // Its close waits for this seal to leave.
        if (found->surplus && !found->closing) {
            found->closing.emplace();
            found->debt.observe(start_close(*found));
        }
        co_return output;
    }

    // What a failed or recovered segment's seal is proved against.
    [[nodiscard]] static recovery_target unwritten_target(const owner& of) {
        if (!of.writer) return *of.recovered;
        const auto& writer = *of.writer;
        return recovery_target{
          writer.descriptor(),
          writer.header(),
          writer.logical_origin(),
          local_object_state::active,
          local_publication_generation::make(1).value(),
          std::nullopt,
          std::nullopt};
    }
    [[nodiscard]] static runtime::file_position
    recovered_end(const owner& of) noexcept {
        const auto& pin = of.recovered->pin;
        return pin
                 ? runtime::
                     file_position{pin->position().value() + pin->bytes().value()}
                 : of.recovered->placement->data_start;
    }

    seastar::future<> run_seal(owner& sealed) {
        const stay inside{*this, sealed};
        segment_sealed outcome;
        bool attempted = false;
        acquisition order;
        const marking placing{*this};
        try {
            // A sealed place before its slot, waiting for a checkpoint to pass
            // a mark.
            auto place = co_await named_place(sealed, order);
            if (place) {
                co_await sealed_in_slot(
                  sealed, *place, order, outcome, attempted);
            } else {
                outcome.failure = sealed.failure;
                outcome.failure.observe(place.error());
            }
        } catch (...) {
            outcome.failure.observe(std::current_exception());
            sealed.failure.observe(std::current_exception());
            if (sealed.life == segment_life::sealing) {
                sealed.life = segment_life::failed;
                settle(sealed);
            }
        }
        // What the sealed segment is opened against goes with the answer:
        // the owner may be let go before whoever asked comes for it.
        if (sealed.life == segment_life::sealed && sealed.expected) {
            try {
                outcome.expected
                  = seastar::make_lw_shared<const sealed_segment_expectation>(
                    *sealed.expected);
            } catch (const std::bad_alloc&) {
                sealed.debt.observe(
                  detail::path_error(errc::resource_exhausted));
            }
        }
        if (attempted) {
            sealed.sealing->set_value(std::move(outcome));
        } else {
            // Nothing was tried: the next request is a new attempt.
            auto ended = std::move(*sealed.sealing);
            sealed.sealing.reset();
            ended.set_value(std::move(outcome));
        }
        // Its close waits for this attempt to leave, so the owner is here
        // until this returns.
        if (sealed.surplus && !sealed.closing) {
            sealed.closing.emplace();
            sealed.debt.observe(start_close(sealed));
        }
    }

    // In arrival order; the owner's or the table's close ends it as closed.
    seastar::future<runtime::result<runtime::unit_queue::units>>
    named_place(owner& sealed, acquisition& order) {
        using output = runtime::result<runtime::unit_queue::units>;
        const auto leaving = [this, &sealed] {
            return closing_ || sealed.closing || sealed.removing;
        };
        if (leaving()) co_return output{failed(errc::closed)};
        order.next(rank::named);
        // None free: a checkpoint that may pass a mark is asked for.
        if (named_.available_units() == 0) ask_release();
        place_wait waiting;
        sealed.placing.push_back(waiting);
        const bool waits = named_.available_units() == 0
                           || named_.waiters() != 0;
        if (waits) {
            ++place_waiting_;
            tell_places();
        }
        auto placed = co_await named_.wait(1, &waiting.ended);
        if (waits) {
            --place_waiting_;
            tell_places();
        }
        waiting.unlink();
        if (!placed)
            co_return output{
              leaving() ? failed(errc::closed)
                        : runtime::failure(placed.error())};
        co_return output{runtime::unit_queue::units{named_, 1}};
    }
    // Ends every wait of a seal of `leaving` for a place: each resumes in a
    // later task and unlinks itself there.
    static void end_place_waits(owner& leaving) noexcept {
        for (auto& waiting : leaving.placing)
            waiting.ended.request_abort();
    }
    // The restart mark of a sealed segment whose publication covers its pins;
    // one the cover failed for is passed by no checkpoint of this process.
    restart_mark covered(
      const local_object_publication& publication,
      const std::optional<local_wal_cursor>& quiet,
      runtime::unit_queue::units& place,
      runtime::first_failure& debt,
      owner* lending = nullptr) {
        if (!checkpoint_)
            return kept_mark(restart_mark{0, quiet}, place, lending);
        const auto cut = checkpoint_->cover(publication);
        if (!cut) {
            debt.observe(cut.error());
            return kept_mark(restart_mark{0, std::nullopt}, place, lending);
        }
        return kept_mark(restart_mark{*cut, quiet}, place, lending);
    }
    // Keeps the mark until a told checkpoint passes it, asking for a checkpoint
    // once a quarter of the room holds marks or a lent row is awaited.
    restart_mark kept_mark(
      const restart_mark& mark,
      runtime::unit_queue::units& place,
      owner* lending = nullptr) noexcept {
        if (place.count() == 1) {
            static_cast<void>(place.release());
            if (lending) {
                lending->row_lent = true;
                ++rows_lent_;
            }
            marks_.push(mark);
            if (
              marks_.size()
              >= std::max<std::uint32_t>(1, config_.restart_headroom() / 4))
                ask_release();
            else if (lending)
                ask_rows();
            check_places();
        }
        return mark;
    }
    // A lent row returns only as a checkpoint passes marks: ask for one.
    void ask_rows() noexcept {
        if (
          rows_lent_ != 0
          && (granted_ != adoptions_.size() || adoptable_.waiters() != 0))
            ask_release();
    }
    // See sealed_places_pressure; from the table's own steps.
    void tell_places() noexcept {
        if (!places_told_) return;
        const bool pressed = place_waiting_ != 0 && checkpoint_
                             && (checkpoint_->kept() || append_.holds_pinned());
        if (pressed == places_pressed_) return;
        places_pressed_ = pressed;
        places_told_(
          sealed_places_pressure{
            pressed ? place_waiting_ : 0, config_.restart_headroom()});
    }
    // Owed rows' places return only as a checkpoint passes their mark: ask.
    void ask_owed() noexcept {
        if (std::ranges::any_of(owed_, [](const auto& owed) {
                return owed.has_value();
            }))
            ask_release();
    }
    // Asked once until a told checkpoint makes progress, so a standing cutoff
    // is not written again for each seal.
    void ask_release() noexcept {
        if (!checkpoint_ || release_asked_) return;
        release_asked_ = true;
        checkpoint_->release_marks();
    }

    // A seal slot, then its owner's turn, taken in the table's order and given
    // back in the other, so a seal granted next always finds a free slot.
    class held_slot final {
    public:
        held_slot(
          segment_table& table,
          runtime::unit_queue::units bound,
          std::size_t slot) noexcept
          : table_(&table)
          , bound_(std::move(bound))
          , slot_(slot) {}
        held_slot(held_slot&& other) noexcept
          : table_(std::exchange(other.table_, nullptr))
          , bound_(std::move(other.bound_))
          , turn_(std::move(other.turn_))
          , slot_(other.slot_) {}
        held_slot(const held_slot&) = delete;
        held_slot& operator=(const held_slot&) = delete;
        held_slot& operator=(held_slot&&) = delete;
        ~held_slot() {
            turn_.return_all();
            if (!table_) return;
            // What its bundle used went with it: reserved again, or by the
            // next seal that runs in this slot.
            try {
                static_cast<void>(table_->sealing_[slot_].fill(
                  table_->writing_, table_->config_.metadata));
            } catch (const std::bad_alloc&) {
            }
            table_->sealing_free_ |= std::uint32_t{1} << slot_;
        }
        [[nodiscard]] std::size_t slot() const noexcept { return slot_; }
        void take_turn(runtime::unit_queue::units turn) noexcept {
            turn_ = std::move(turn);
        }
        void end_turn() noexcept { turn_.return_all(); }

    private:
        segment_table* table_;
        runtime::unit_queue::units bound_;
        runtime::unit_queue::units turn_;
        std::size_t slot_;
    };
    seastar::future<held_slot>
    slot_then_turn(owner& sealed, acquisition& order) {
        order.next(rank::seal_slot);
        static_cast<void>(co_await seals_.wait(1));
        // A unit of the bound is a slot no seal holds.
        const auto slot = static_cast<std::size_t>(
          std::countr_zero(sealing_free_));
        sealing_free_ &= ~(std::uint32_t{1} << slot);
        held_slot held{*this, runtime::unit_queue::units{seals_, 1}, slot};
        order.next(rank::turn);
        static_cast<void>(co_await sealed.turn.wait(1));
        held.take_turn(runtime::unit_queue::units{sealed.turn, 1});
        co_return held;
    }
    seastar::future<> sealed_in_slot(
      owner& sealed,
      runtime::unit_queue::units& place,
      acquisition& order,
      segment_sealed& outcome,
      bool& attempted) {
        auto held = co_await slot_then_turn(sealed, order);
        // What it waited for may have closed or failed the segment.
        if (
          closing_ || sealed.closing
          || !segment_admits(sealed.life, segment_transition::seal)) {
            outcome.failure = sealed.failure;
            outcome.failure.observe(detail::path_error(errc::closed));
        } else {
            attempted = true;
            static_cast<segment_seal_outcome&>(outcome) = co_await seal_owned(
              sealed, sealing_[held.slot()], place, outcome.mark);
        }
        held.end_turn();
        // The writer goes once the segment is sealed and its sessions
        // read elsewhere. A reader that comes meanwhile opens the
        // sealed form and does not wait for this.
        if (sealed.life == segment_life::sealed && sealed.writer) {
            co_await joined(
              sealed.debt, [&sealed] { return sealed.writer->close(); });
            sealed.writer.reset();
            forget_facts(sealed);
            drop_fed(sealed);
            settle(sealed);
        }
        if (attempted) owe_index(sealed);
    }

    seastar::future<segment_seal_outcome> seal_owned(
      owner& sealed,
      segment_seal_grants& grants,
      runtime::unit_queue::units& place,
      std::optional<restart_mark>& mark) {
        segment_seal_outcome outcome;
        const auto fail = [&](const runtime::operation_error& why) {
            outcome.failure.observe(why);
            sealed.failure.observe(why);
            sealed.life = segment_life::failed;
            settle(sealed);
        };
        sealed.life = segment_life::sealing;
        retire(sealed);
        settle(sealed);
        seastar::abort_source abort;
        codec::cooperative_work work{config_.policy, abort};
        // The sequence its index bundle is published under. Without one the
        // segment is sealed all the same, and its index is owed.
        std::optional<local_object_sequence> object;
        if (auto reserved = co_await ids_.allocate_object(work))
            object = *reserved;
        if (auto quiet = co_await append_.quiesce(*sealed.target); !quiet) {
            fail(quiet.error());
            co_return outcome;
        }
        auto detached = append_.detach(*sealed.target);
        if (!detached) {
            fail(detached.error());
            co_return outcome;
        }
        sealed.target.reset();
        const auto leaf = detached->leaf;
        // The facts of every batch it published are its own from here, in
        // the same step: what asks for them is answered while they are
        // sorted and sealed, and after the seal failed.
        sealed.seal_facts.emplace(
          retry_summary_source::take(std::move(detached->retry)));
        sealed.quiet = quieted(sealed.context);
        const auto& progress = sealed.writer->progress();
        if (
          !progress
          || sealed.seal_facts->completed()
               > progress->reserved.retry_entries) {
            fail(detail::path_error(errc::wrong_context));
            co_return outcome;
        }
        // Everything accepted is durable: a session opened while the
        // writer seals reads up to here.
        sealed.sealing_bound = progress->durable.bytes;
        if (auto sorted = co_await sealed.seal_facts->sort(work); !sorted) {
            fail(sorted.error());
            co_return outcome;
        }
        // Lent to the writer, which reads it until its seal returns: the
        // owner keeps it until its writer has closed.
        const lent_retry_source summary{&*sealed.seal_facts};
        const auto completed = summary.completed();
        if (object)
            outcome = co_await sealed.writer->seal(
              summary,
              completed,
              work,
              sparse_index_seal{sealed.feeding.get(), *object},
              &grants);
        else
            outcome = co_await sealed.writer->seal(
              summary, completed, work, segment_no_index{}, &grants);
        if (outcome.failure.failed() || !outcome.extent) {
            // Failed here whatever its device holds (maybe_sealed()); a seal
            // with neither an extent nor a failure is no fact of the device.
            if (!outcome.failure.failed())
                outcome.failure.observe(
                  detail::path_error(errc::invariant_violation));
            sealed.failure = outcome.failure;
            sealed.life = segment_life::failed;
            settle(sealed);
            told(sealed, outcome.failure);
            co_return outcome;
        }
        outcome.leaf = leaf;
        bool known = false;
        try {
            if (const auto published = sealed.writer->published()) {
                mark = covered(
                  published->publication, sealed.quiet, place, sealed.debt);
                // Nothing pinned is nothing to release.
                if (
                  const auto released = append_.discharge_pinned(
                    published->publication);
                  !released && released.error().code() != errc::not_found)
                    sealed.debt.observe(released.error());
                sealed.extent = *outcome.extent;
                sealed.expected.emplace(
                  sealed_segment_expectation{
                    sealed.device->owner.device(),
                    published->generation,
                    published->publication,
                    published->descriptor,
                    std::vector<local_bundle_context>(
                      published->roots.begin(), published->roots.end()),
                    sealed.runs->history(),
                    *outcome.extent});
                known = true;
            }
        } catch (const std::bad_alloc&) {
        }
        if (!known)
            sealed.debt.observe(detail::path_error(errc::resource_exhausted));
        // Sealed all the same: nothing covered it here, so nothing says when
        // no start names it, and no checkpoint of this process passes it.
        if (!mark) mark = kept_mark(restart_mark{0, std::nullopt}, place);
        // From here the segment is sealed whatever else fails: what cannot be
        // done for its readers ends them, and is not the seal's failure.
        bool room = false;
        bool opened = false;
        if (known) {
            try {
                room = co_await make_room();
            } catch (...) {
                sealed.debt.observe(std::current_exception());
            }
            // Its place, kept until this owner is among the sealed itself.
            const auto arrived = seastar::defer([this, room] noexcept {
                if (room) --arriving_;
            });
            if (room && sealed.sessions.size() != 0)
                opened = (co_await open_sealed(sealed, work)).has_value();
            // One step to the sealed state, nothing waited for; an unpublished
            // index answers from memory, frozen.
            const bool owed = !outcome.index && !sealed.feeding->empty();
            if (owed && !sealed.feeding->frozen()) {
                sealed.feeding->durable(outcome.extent->coverage.bytes().end());
                sealed.feeding->freeze();
            }
            sealed.keeps_fed = owed;
            std::optional<segment_data_source> through;
            if (opened) {
                adopt_fed(sealed);
                if (auto shared = sealed.pin->share())
                    through.emplace(std::move(*shared));
            }
            if (through)
                sealed.sessions.move(
                  *through,
                  [&sealed] { return sealed_read_index(*sealed.index); },
                  outcome.extent->coverage.bytes().end(),
                  outcome.extent->coverage.logical().end());
            else
                sealed.sessions.revoke();
        } else {
            sealed.sessions.revoke();
        }
        sealed.reading.reset();
        sealed.sealing_bound.reset();
        sealed.life = segment_life::sealed;
        sealed.published = true;
        // Among the sealed it is as new as one a reader just came for.
        sealed.used = ++uses_;
        sealed.runs->seal();
        if (room && outcome.retry) seed_retries(sealed, *outcome.retry);
        // With no place among the sealed its owner goes once its writer
        // has: nothing of it is open then but its runs.
        sealed.surplus = !room;
        // Sessions that waited past its writer's pin point open it now.
        settle(sealed);
        if (!outcome.index) told(sealed, sealed.writer->seal_progress().index);
        co_return outcome;
    }

    // The writer's frozen index answers for an unindexed sealed form.
    void adopt_fed(owner& sealed) {
        if (!sealed.keeps_fed || !sealed.index) return;
        static_cast<void>(sealed.index->adopt(std::move(*sealed.feeding)));
        sealed.keeps_fed = false;
        drop_fed(sealed);
    }
    void drop_fed(owner& sealed) noexcept {
        if (!sealed.writer && !sealed.keeps_fed) sealed.feeding.reset();
    }

    [[nodiscard]] static bool
    names_index(const sealed_segment_expectation& expected) noexcept {
        return std::ranges::any_of(
          expected.publication.roots, [](const local_root_reference& root) {
              return root.kind() == local_root_kind::index;
          });
    }
    // Owes a sealed owner's index, named later in the table's task, one at a
    // time; not for one closing, removed or already named.
    void owe_index(owner& sealed) noexcept {
        if (
          closing_ || sealed.closing || sealed.removing || sealed.surplus
          || sealed.unpublished.is_linked() || sealed.publication_ended
          || !segment_admits(sealed.life, segment_transition::index_publication)
          || !sealed.expected || !sealed.extent
          || sealed.extent->coverage.physical().empty()
          || names_index(*sealed.expected))
            return;
        unpublished_.push_back(sealed);
        if (publishing_) return;
        publishing_ = true;
        runtime::result<void> spawned = runtime::failure(
          detail::path_error(errc::resource_exhausted));
        try {
            spawned = tasks_.spawn([this] {
                return seastar::with_scheduling_group(
                  rebuilding_.scheduling_group(),
                  [this] { return publish_owed(); });
            });
        } catch (...) {
        }
        // Still owed: the next owner found owing starts it.
        if (!spawned) publishing_ = false;
    }
    // Its index is published no more: taken off those waiting, and the
    // publication in flight ended, which then leaves the owner.
    void end_publication(owner& leaving) noexcept {
        if (leaving.unpublished.is_linked())
            unpublished_.erase(unpublished_.iterator_to(leaving));
        if (leaving.publication_ended)
            leaving.publication_ended->request_abort();
    }
    // Publishes owed indexes in order, telling each changed publication.
    seastar::future<> publish_owed() {
        const auto ended = seastar::defer(
          [this] noexcept { publishing_ = false; });
        while (!closing_ && !unpublished_.empty()) {
            auto& next = unpublished_.front();
            unpublished_.pop_front();
            // Inside the owner until what changed is told: an owner let go
            // before that would be brought back from the expectation its
            // publication replaced, which opens nothing any more.
            const stay inside{*this, next};
            seastar::lw_shared_ptr<const sealed_segment_expectation> replaced;
            try {
                replaced = co_await publish_owed_index(next);
            } catch (...) {
                // The segment stays as the table holds it, its index owed;
                // a defect leaves as itself.
                static_cast<void>(detail::recognized_or_rethrown());
            }
            if (replaced && expectations_)
                expectations_({next.context, std::move(replaced)});
        }
    }
    // Names a sealed owner's index at its next generation, rebuilding it from
    // the data if needed. Close or removal ends it; any failure leaves the
    // segment as it was. A named index is never replaced. Its caller is inside
    // `sealed`.
    seastar::future<seastar::lw_shared_ptr<const sealed_segment_expectation>>
    publish_owed_index(owner& sealed) {
        runtime::deadline_abort_source ended;
        sealed.publication_ended = &ended;
        ++publications_in_flight_;
        // Before the owner's close may go on: see stay.
        const auto done = seastar::defer([this, &sealed] noexcept {
            sealed.publication_ended = nullptr;
            --publications_in_flight_;
        });
        const auto gone = [this, &sealed, &ended] {
            return closing_ || sealed.closing || sealed.removing
                   || ended.abort_requested()
                   || !segment_admits(
                     sealed.life, segment_transition::index_publication)
                   || !sealed.expected || names_index(*sealed.expected);
        };
        if (gone()) co_return nullptr;
        acquisition order;
        order.next(rank::turn);
        if (const auto turned = co_await sealed.turn.wait(1, &ended); !turned)
            co_return nullptr;
        const runtime::unit_queue::units turn{sealed.turn, 1};
        if (gone()) co_return nullptr;
        codec::cooperative_work work{config_.policy, ended};
        if (!sealed.pin) {
            order.next(rank::load_slot);
            if (
              const auto opened = co_await open_in_slot(sealed, work, &ended);
              !opened)
                co_return nullptr;
            settle(sealed);
            if (gone()) co_return nullptr;
        }
        adopt_fed(sealed);
        if (sealed.index->source() == sparse_index_source::owed) {
            if (
              const auto rebuilt = co_await sealed.index->rebuild(ended);
              !rebuilt)
                co_return nullptr;
            if (gone()) co_return nullptr;
        }
        if (sealed.index->source() != sparse_index_source::memory)
            co_return nullptr;
        const auto object = co_await ids_.allocate_object(work);
        if (!object || gone()) co_return nullptr;
        // What the segment is opened against once its index is named, room
        // for its roots made first: nothing is allocated after the pointer
        // moved.
        seastar::lw_shared_ptr<sealed_segment_expectation> replaced;
        try {
            replaced = seastar::make_lw_shared<sealed_segment_expectation>(
              *sealed.expected);
            for (auto* held : {&*replaced, &*sealed.expected}) {
                held->publication.roots.reserve(
                  sealed_expectation_maximum_roots);
                held->roots.reserve(sealed_expectation_maximum_roots);
            }
        } catch (const std::bad_alloc&) {
            co_return nullptr;
        }
        const auto& expected = *sealed.expected;
        const local_generation_expectation against{
          expected.generation,
          expected.publication,
          expected.descriptor,
          expected.history.logical_origin,
          expected.roots};
        segment_writer_config publishing;
        publishing.metadata = config_.metadata;
        publishing.policy = config_.policy;
        if (!lend(publishing, *sealed.device)) co_return nullptr;
        auto opened = co_await writer_type::open_existing(
          files_,
          ownership_,
          *sealed.device,
          shard_,
          against,
          rebuilding_,
          publishing,
          work,
          expected.extent,
          sealed_extent_proof::root);
        if (!opened) co_return nullptr;
        auto writer = std::move(*opened);
        bool named = false;
        try {
            if (!gone()) {
                const auto indexed = co_await sealed.index->publish(
                  *writer, *object, work);
                if (indexed) {
                    const auto published = writer->published();
                    replaced->generation = published->generation;
                    replaced->publication = published->publication;
                    replaced->roots.assign(
                      published->roots.begin(), published->roots.end());
                    named = true;
                } else {
                    told(
                      sealed.context,
                      sealed.device->owner.device(),
                      indexed.error());
                }
            }
        } catch (...) {
            // Named or not, as its writer's failure says: nothing here
            // says which, and the segment stays as the table holds it.
        }
        // A writer that left its pointer uncertain fails, and its close
        // says so: the owner's debt, which its close or removal reports,
        // as a seal's writer's close is.
        co_await joined(sealed.debt, [&writer] { return writer->close(); });
        writer.reset();
        if (!named) co_return nullptr;
        *sealed.expected = *replaced;
        ++index_publications_;
        co_return replaced;
    }

    // Takes a sealed place: a free one, or, all taken, that of the least
    // recently used owner nobody is in and no transition or session uses, whose
    // close is begun here; the place is free once that close returns.
    struct room_claim final {
        bool taken{false};
        owner* evicted{nullptr};
    };
    room_claim claim_room() {
        if (
          count(segment_life::sealed) + arriving_
          < config_.maximum_open_sealed) {
            ++arriving_;
            return {true, nullptr};
        }
        owner* victim = nullptr;
        for (const auto& held : owners_)
            if (
              held->life == segment_life::sealed && !held->closing
              && held->inside == 0 && held->sessions.in_use() == 0
              && (!victim || held->used < victim->used))
                victim = held.get();
        if (!victim) return {};
        ++arriving_;
        return {true, victim};
    }
    // The chosen owner's close: false when it could not begin and the place is
    // given up. Another caller may bring the segment back meanwhile.
    seastar::future<bool> evicted(owner& victim) {
        bool freed = false;
        victim.freed_for = &freed;
        const auto context = victim.context;
        const auto given_up = seastar::defer([this, &freed, context] noexcept {
            if (freed) return;
            if (
              auto* still = find(context); still && still->freed_for == &freed)
                still->freed_for = nullptr;
            --arriving_;
            tell_room();
        });
        try {
            static_cast<void>(co_await close_segment(context));
        } catch (...) {
            static_cast<void>(detail::recognized_or_rethrown());
        }
        co_return freed;
    }
    // A seal's own place among the sealed: a try, never a wait, so no
    // seal waits on a reader; with none its owner closes after its writer.
    seastar::future<bool> make_room() {
        const auto claim = claim_room();
        if (!claim.taken) co_return false;
        co_return !claim.evicted || co_await evicted(*claim.evicted);
    }
    // The place an open of a sealed owner waits for: as make_room() takes
    // it, and while it cannot, in arrival order. A waiter told it may have
    // one goes first again when it finds none; `abort` ends its wait.
    seastar::future<runtime::result<void>>
    sealed_place(seastar::abort_source* abort) {
        // Nobody waiting, nobody told: as a native semaphore's try.
        bool turn = room_.empty() && room_told_ == 0;
        bool again = false;
        for (;;) {
            if (closing_) co_return failed(errc::closed);
            if (turn) {
                const auto claim = claim_room();
                if (claim.taken) {
                    // The next one may have one too.
                    tell_room();
                    if (!claim.evicted || co_await evicted(*claim.evicted))
                        co_return runtime::result<void>{};
                    // The owner chosen could not be let go.
                    co_return failed(errc::resource_exhausted);
                }
            }
            runtime::waiter<void> waiting;
            auto told = waiting.enlist(room_, abort, no_wheel(), std::nullopt);
            // Told before and found none: it stays first.
            if (again && waiting.is_linked()) {
                room_.erase(room_.iterator_to(waiting));
                room_.push_front(waiting);
            }
            auto outcome = co_await std::move(told);
            if (!outcome) co_return runtime::failure(outcome.error());
            --room_told_;
            turn = true;
            again = true;
        }
    }
    // Something may have freed a place among the sealed, or made an owner
    // there one that may go: the first open that waits looks.
    void tell_room() noexcept {
        if (!room_.empty() && room_.front().tell({})) ++room_told_;
    }

    // Opens a sealed owner's generation and index against what its owner
    // of segments, or its own seal, holds it to be.
    seastar::future<runtime::result<void>>
    open_sealed(owner& sealed, codec::cooperative_work& work) {
        if (!sealed.expected) co_return failed(errc::wrong_context);
        const auto& expected = *sealed.expected;
        const local_generation_expectation against{
          expected.generation,
          expected.publication,
          expected.descriptor,
          expected.history.logical_origin,
          expected.roots};
        // Replaced on every path below.
        runtime::result<std::unique_ptr<local_generation_owner>> generation
          = failed(errc::invariant_violation);
        try {
            generation = co_await local_generation_owner::open(
              files_,
              ownership_,
              *sealed.device,
              shard_,
              against,
              reading_,
              config_.metadata,
              work,
              config_.readers);
        } catch (...) {
            // A seal opens it one step from the sealed state: nothing here
            // may throw.
            generation = runtime::failure(detail::answer_thrown(sealed.debt));
        }
        if (!generation) {
            told(
              sealed.context,
              sealed.device->owner.device(),
              generation.error());
            co_return runtime::failure(generation.error());
        }
        runtime::result<void> made{};
        std::optional<local_generation_pin> pin;
        std::unique_ptr<index_type> index;
        std::unique_ptr<segment_runs> runs;
        try {
            auto pinned = (*generation)->pin();
            const auto context = sparse_index_context::make(
              expected.descriptor.segment,
              expected.extent.coverage,
              expected.extent.digest,
              expected.descriptor.alignment);
            // The publication pins the extent its owner expects.
            if (!pinned) {
                made = runtime::failure(pinned.error());
            } else if (!context || !pinned_as(*pinned, expected)) {
                made = failed(errc::wrong_context);
            } else {
                std::optional<local_root_reference> named;
                for (const auto& root : expected.publication.roots)
                    if (root.kind() == local_root_kind::index) named = root;
                auto opened = index_type::make(
                  files_,
                  ownership_,
                  *sealed.device,
                  shard_,
                  expected.history,
                  *context,
                  config_.stride,
                  named,
                  pinned->index_rebuild_reason(),
                  residency_,
                  rebuilds_,
                  reading_,
                  rebuilding_,
                  config_.metadata,
                  config_.scan,
                  config_.policy,
                  &cache_);
                if (!opened) {
                    made = runtime::failure(opened.error());
                } else {
                    index = std::move(*opened);
                    pin.emplace(std::move(*pinned));
                }
            }
            if (made && !sealed.runs) {
                auto cached = segment_runs::make(
                  cache_, reading_, expected.history, runs_config(sealed));
                if (cached)
                    runs = std::move(*cached);
                else
                    made = runtime::failure(cached.error());
            }
        } catch (const std::bad_alloc&) {
            made = failed(errc::resource_exhausted);
        }
        if (!made) {
            runtime::first_failure unkept;
            pin.reset();
            if (index)
                co_await joined(unkept, [&index] { return index->close(); });
            co_await joined(
              unkept, [&generation] { return (*generation)->close(); });
            co_return made;
        }
        if (runs) sealed.runs = std::move(runs);
        sealed.generation = std::move(*generation);
        sealed.pin.emplace(std::move(*pin));
        sealed.index = std::move(index);
        sealed.unproved = false;
        co_return made;
    }

    // The same in one of the cache's load slots, whose working set funds the
    // opening (reads_charge()). A seal's own open takes none: no seal waits on
    // readers.
    seastar::future<runtime::result<void>> open_in_slot(
      owner& sealed,
      codec::cooperative_work& work,
      seastar::abort_source* abort) {
        const auto turn = co_await cache_.take_turn(abort);
        if (!turn) co_return runtime::failure(turn.error());
        if (sealed.closing) co_return failed(errc::closed);
        co_return co_await open_sealed(sealed, work);
    }

    // Its caller is inside `read`, which stays in the table across every
    // wait here.
    seastar::future<runtime::result<segment_reader>> open_owned(
      owner& read,
      segment_session_request request,
      workload_budget& reader,
      codec::cooperative_work& work,
      seastar::abort_source* abort,
      acquisition& order) {
        using output = runtime::result<segment_reader>;
        if (read.life != segment_life::sealed) {
            std::optional<runtime::operation_error> refused;
            {
                // Joining its writer's open of the read handle holds
                // nothing of the table.
                order.next(rank::state);
                auto view = co_await read.writer->pin_data(work, abort);
                if (read.closing || !segment_admits_readers(read.life))
                    co_return output{failed(errc::closed)};
                if (!view) refused = view.error();
                // A seal that moved its sessions while the writer was
                // asked leaves this pin unused: the session is opened on
                // the sealed form, and the writer's close is not held.
                if (view && read.life != segment_life::sealed) {
                    if (!read.reading) read.reading.emplace(view->pin.share());
                    // What is durable in at least one place; unwritten bytes
                    // come from the writer's memory. The writer's close waits
                    // for the session's pin.
                    co_return segment_reader::open(
                      *read.runs,
                      segment_data_source{std::move(view->pin)},
                      {.durable = std::max(view->durable, view->reported),
                       .sealed = std::nullopt,
                       .visible = request.visible,
                       .short_of_visibility = request.short_of_visibility},
                      active_read_index(*read.feeding),
                      reader,
                      request.config,
                      &read.sessions,
                      [writer = read.writer.get()](
                        runtime::file_position position,
                        runtime::file_position end) {
                          return writer->held_bytes(position, end);
                      });
                }
            }
            if (read.life == segment_life::sealing) {
                // Its writer is sealing, and refused the pin for it; what
                // else it refused for is the session's answer.
                if (refused && refused->code() != errc::closed)
                    co_return output{runtime::failure(*refused)};
                // With a reader's handle in hand the session reads what was
                // durable when the seal began.
                if (read.reading && read.sealing_bound && read.feeding)
                    co_return segment_reader::open(
                      *read.runs,
                      segment_data_source{read.reading->share()},
                      {.durable = *read.sealing_bound,
                       .sealed = std::nullopt,
                       .visible = request.visible,
                       .short_of_visibility = request.short_of_visibility},
                      active_read_index(*read.feeding),
                      reader,
                      request.config,
                      &read.sessions);
                // Past the point where its writer gives a reader a pin: the
                // session waits for the seal to publish or fail, and is
                // opened as the segment then is.
                while (read.life == segment_life::sealing && !read.closing) {
                    order.next(rank::state);
                    runtime::waiter<void> published;
                    if (
                      auto told = co_await published.enlist(
                        read.waiters, abort, no_wheel(), std::nullopt);
                      !told)
                        co_return output{runtime::failure(told.error())};
                }
                refused.reset();
                if (read.closing || !segment_admits_readers(read.life))
                    co_return output{failed(errc::closed)};
            }
            // Sealed while its writer was asked: as a sealed segment.
            if (read.life != segment_life::sealed)
                co_return output{runtime::failure(
                  refused.value_or(detail::path_error(errc::closed)))};
        }
        if (!read.pin) {
            order.next(rank::turn);
            if (auto turned = co_await read.turn.wait(1, abort); !turned)
                co_return output{runtime::failure(turned.error())};
            const runtime::unit_queue::units turn{read.turn, 1};
            if (read.closing || read.life != segment_life::sealed)
                co_return output{failed(errc::closed)};
            if (!read.pin) {
                order.next(rank::load_slot);
                if (
                  auto opened = co_await open_in_slot(read, work, abort);
                  !opened)
                    co_return output{runtime::failure(opened.error())};
                adopt_fed(read);
                // Its caller's word is borne out: a removal that waited
                // for that goes on.
                settle(read);
                owe_index(read);
            }
        }
        auto shared = read.pin->share();
        if (!shared) co_return output{runtime::failure(shared.error())};
        co_return segment_reader::open(
          *read.runs,
          segment_data_source{std::move(*shared)},
          {.durable = read.extent->coverage.bytes().end(),
           .sealed = read.extent->coverage.logical().end(),
           .visible = request.visible,
           .short_of_visibility = request.short_of_visibility},
          sealed_read_index(*read.index),
          reader,
          request.config,
          &read.sessions);
    }

    // An entered owner, and whether the table made it for this caller.
    struct arrival final {
        stay inside;
        bool cold{false};
        acquisition order;
    };
    // Enters the owner `context` names, as open_session() describes; a close
    // may begin before the caller resumes, which admits() then says.
    seastar::future<runtime::result<arrival>> arrive(
      const segment_context& context,
      const sealed_segment_expectation* sealed,
      seastar::abort_source* abort) {
        using output = runtime::result<arrival>;
        std::optional<sealed_segment_expectation> expected;
        for (;;) {
            if (closing_) co_return output{failed(errc::closed)};
            auto* found = find(context);
            bool cold = false;
            acquisition order;
            // Nothing of a segment the start took in on a device it set
            // aside is read, nor anything on a device that is not there.
            if (
              (found && found->set_aside)
              || (!found && sealed && is_gone(sealed->device)))
                co_return output{failed(errc::unavailable)};
            if (!found) {
                if (!sealed) co_return output{failed(errc::not_found)};
                const auto* device = store(sealed->device);
                if (!device || !names(*sealed, context))
                    co_return output{failed(errc::wrong_context)};
                try {
                    if (!expected) expected.emplace(*sealed);
                } catch (const std::bad_alloc&) {
                    co_return output{failed(errc::resource_exhausted)};
                }
                order.next(rank::room);
                if (auto placed = co_await sealed_place(abort); !placed)
                    co_return output{runtime::failure(placed.error())};
                // Its place is held from here to its insert, or to its
                // refusal, when the next waiter may have it.
                bool inserted = false;
                const auto arrived = seastar::defer([this, &inserted] noexcept {
                    --arriving_;
                    if (!inserted) tell_room();
                });
                if (closing_) co_return output{failed(errc::closed)};
                // Another caller may have brought it meanwhile.
                found = find(context);
                if (!found) {
                    found = insert(context, *device, segment_life::sealed);
                    if (!found)
                        co_return output{failed(errc::resource_exhausted)};
                    inserted = true;
                    found->extent = expected->extent;
                    found->expected = std::move(expected);
                    expected.reset();
                    found->unproved = true;
                    found->published = true;
                    cold = true;
                    settle(*found);
                }
            }
            // A place taken for an owner another caller brought went back.
            if (!cold) order = acquisition{};
            // A sealed owner being let go: waited for, then opened again.
            if (
              found->closing && sealed && found->life == segment_life::sealed) {
                order.next(rank::state);
                runtime::waiter<void> gone;
                if (
                  auto told = co_await gone.enlist(
                    found->waiters, abort, no_wheel(), std::nullopt);
                  !told)
                    co_return output{runtime::failure(told.error())};
                continue;
            }
            // Nobody enters an owner that lets no reader in: whoever ends it
            // need not wait for them. One being created is waited for, and
            // found again by its context once it settles or goes.
            if (found->life == segment_life::creating && !found->closing) {
                // Its place among the sealed, if it took one, went back.
                order = acquisition{};
                order.next(rank::state);
                runtime::waiter<void> settled;
                if (
                  auto told = co_await settled.enlist(
                    found->waiters, abort, no_wheel(), std::nullopt);
                  !told)
                    co_return output{runtime::failure(told.error())};
                continue;
            }
            if (found->closing || !segment_admits_readers(found->life))
                co_return output{failed(errc::closed)};
            found->used = ++uses_;
            // Entered in the step it was found in: whatever closes it waits
            // for the caller to leave, but may begin before the caller
            // resumes, which then looks at the owner again (admits()).
            co_return output{arrival{stay{*this, *found}, cold, order}};
        }
    }

    // Whether an owner a caller entered still lets it in: a close may have
    // begun before the caller resumed, and the caller then leaves and
    // enters again, as arrive() then finds it.
    [[nodiscard]] static bool admits(const owner& entered) noexcept {
        return !entered.closing && segment_admits_readers(entered.life)
               && entered.life != segment_life::creating;
    }

    // Reaches the root through the owner's generation, kept open while inside.
    struct retry_root final {
        stay inside;
        [[nodiscard]] runtime::result<local_root_pin> pin() const {
            const auto& sealed = inside.entered();
            if (!sealed.pin) return failed(errc::closed);
            return sealed.pin->root(local_root_kind::sealed_retry);
        }
    };
    static_assert(retry_root_source<retry_root>);

    [[nodiscard]] retained_retry_facts retained(const owner& kept) noexcept {
        if (kept.life == segment_life::sealed) return {};
        if (kept.target)
            if (const auto fed = append_.completed_retries(*kept.target); fed)
                return {retry_holder::appending, retry_facts{**fed}};
        // A seal that failed after its detach leaves its source with the
        // failed generation.
        if (kept.seal_facts)
            return {
              kept.life == segment_life::failed ? retry_holder::failed
                                                : retry_holder::sealing,
              retry_facts{*kept.seal_facts}};
        if (kept.facts) return {retry_holder::failed, retry_facts{*kept.facts}};
        return {};
    }
    static retry_answer
    answered(retry_holder from, std::optional<completed_retry> fact) noexcept {
        if (!fact) return {retry_answer_state::absent, std::nullopt, from};
        return {retry_answer_state::fact, fact, from};
    }

    // Memory answers in the step it is found; otherwise the caller enters the
    // owner and asks the sealed root. Kept facts are rechecked after every
    // wait.
    template<typename Kept, typename Ask>
    seastar::future<runtime::result<retry_answer>> retries(
      segment_context context,
      const sealed_segment_expectation* sealed,
      seastar::abort_source* abort,
      Kept kept,
      Ask ask) {
        using output = runtime::result<retry_answer>;
        assert_current();
        const visit called{*this};
        for (;;) {
            if (const auto* found = find(context))
                if (const auto held = retained(*found); held.facts)
                    co_return output{answered(held.from, kept(held.facts))};
            auto entered = co_await arrive(context, sealed, abort);
            if (!entered) co_return output{runtime::failure(entered.error())};
            auto& found = entered->inside.entered();
            if (!admits(found)) continue;
            // It may have changed while the caller waited.
            if (const auto held = retained(found); held.facts)
                co_return output{answered(held.from, kept(held.facts))};
            std::optional<stay> inside{
              std::in_place, std::move(entered->inside)};
            auto summary = co_await sealed_summary(
              found, *inside, abort, entered->order, ask);
            // An owner made for a lookup that could not be answered is
            // unmade.
            const bool unused = !summary && entered->cold
                                && found.sessions.size() == 0 && !found.pin;
            inside.reset();
            if (unused) static_cast<void>(co_await close_segment(context));
            co_return summary;
        }
    }
    // Its caller is inside `read` through `inside`, which stays in the table
    // across every wait here.
    template<typename Ask>
    seastar::future<runtime::result<retry_answer>> sealed_summary(
      owner& read,
      const stay& inside,
      seastar::abort_source* abort,
      acquisition& order,
      Ask ask) {
        using output = runtime::result<retry_answer>;
        // A segment not sealed has no sealed summary, and kept none of its
        // facts in memory: retained() found none.
        if (read.life != segment_life::sealed) co_return output{retry_answer{}};
        if (!read.pin) {
            order.next(rank::turn);
            if (auto turned = co_await read.turn.wait(1, abort); !turned)
                co_return output{runtime::failure(turned.error())};
            const runtime::unit_queue::units turn{read.turn, 1};
            if (read.closing || read.life != segment_life::sealed)
                co_return output{failed(errc::closed)};
            if (!read.pin) {
                seastar::abort_source unused;
                codec::cooperative_work work{
                  config_.policy, abort != nullptr ? *abort : unused};
                order.next(rank::load_slot);
                if (
                  auto opened = co_await open_in_slot(read, work, abort);
                  !opened)
                    co_return output{runtime::failure(opened.error())};
                adopt_fed(read);
                settle(read);
            }
        }
        if (read.closing) co_return output{failed(errc::closed)};
        std::optional<local_root_reference> named;
        for (const auto& root : read.pin->publication().roots)
            if (root.kind() == local_root_kind::sealed_retry) named = root;
        if (!named) co_return output{retry_answer{}};
        auto held = retries_of(read, *named);
        if (!held) co_return output{failed(errc::resource_exhausted)};
        seastar::abort_source never;
        auto& caller = abort != nullptr ? *abort : never;
        co_return co_await ask(std::move(held), retry_root{inside}, caller);
    }
    // The cache's entry for `named`, made when first asked; nothing if it
    // cannot.
    [[nodiscard]] seastar::lw_shared_ptr<cached_retry_summary>
    retries_of(owner& read, const local_root_reference& named) noexcept {
        if (!read.retries || read.retries->reference != named) {
            forget_retries(read);
            try {
                read.retries = seastar::make_lw_shared<cached_retry_summary>(
                  named);
            } catch (const std::bad_alloc&) {
                return nullptr;
            }
        }
        return read.retries;
    }
    // What a segment kept in memory of its completed facts goes once its
    // writer, which its seal lent them to, has closed.
    static void forget_facts(owner& kept) noexcept {
        kept.seal_facts.reset();
        kept.facts.reset();
    }
    static void forget_retries(owner& read) noexcept {
        if (!read.retries) return;
        read.retries->drop();
        read.retries = nullptr;
    }
    // Seeds the directory a live seal wrote, when there is room.
    void
    seed_retries(owner& sealed, const local_root_reference& named) noexcept {
        auto directory = sealed.writer->take_retry_directory();
        if (!directory) return;
        auto held = retries_of(sealed, named);
        if (!held || !held->directory.empty()) return;
        const auto charge = sealed_retry_lookup::directory_charge(
          cache_, named.pages().value());
        if (!charge) return;
        auto led = held->directory.lead(cache_, *charge);
        if (!led) return;
        directory->unadmit();
        std::move(*led).publish(std::move(*directory));
    }

    // A segment left the append owner: every PREPARE of it lies below where the
    // WAL ends now. Remembered for as many segments as the table opens; older
    // ones share the floor.
    std::optional<local_wal_cursor>
    quieted(const segment_context& context) noexcept {
        const auto end = append_.wal_end();
        if (!end) {
            // Nothing says where: no segment's place is known from here on.
            quiet_lost_ = true;
            return std::nullopt;
        }
        // A ring of them: the oldest gives way to the newest.
        if (quiet_size_ == quiet_.size()) {
            quiet_floor_ = quiet_[quiet_first_]->below;
            quiet_first_ = (quiet_first_ + 1) % quiet_.size();
            --quiet_size_;
        }
        quiet_[(quiet_first_ + quiet_size_) % quiet_.size()].emplace(
          quiet_mark{context, *end});
        ++quiet_size_;
        return *end;
    }
    [[nodiscard]] std::optional<local_wal_cursor>
    quiet_below(const segment_context& context) const noexcept {
        if (quiet_lost_) return std::nullopt;
        for (auto at = quiet_size_; at-- != 0;) {
            const auto& mark = quiet_[(quiet_first_ + at) % quiet_.size()];
            if (mark->segment == context) return mark->below;
        }
        return quiet_floor_;
    }

    // Ends a segment's readers and closes what is open of it, in an order where
    // nothing waits for what closes after it, so the wait is bounded by the
    // reads in flight. A failed step is kept in `kept` and the drain goes on.
    // Refused, leaving things open, when the append owner will not release the
    // attachment.
    seastar::future<runtime::result<void>>
    drain(owner& closed, runtime::first_failure& kept) {
        std::optional<runtime::operation_error> held;
        try {
            closed.sessions.revoke();
            if (closed.target) {
                // Nothing accepted is abandoned: the attachment drains,
                // then lets go. An append owner that closed first has
                // drained it already and holds nothing of it.
                if (co_await append_.quiesce(*closed.target)) {
                    if (auto gone = append_.detach(*closed.target); !gone) {
                        kept.observe(gone.error());
                        held = gone.error();
                    } else {
                        closed.quiet = quieted(closed.context);
                    }
                } else {
                    // Let go without a detach: nothing says where the WAL
                    // ended for it, nor for any segment after it. The append
                    // owner is closing, and attaches nothing more.
                    quiet_lost_ = true;
                }
                if (!held) {
                    closed.target.reset();
                    settle(closed);
                }
            }
        } catch (...) {
            kept.observe(std::current_exception());
        }
        if (held) co_return runtime::failure(*held);
        forget_retries(closed);
        if (closed.index)
            co_await joined(kept, [&closed] { return closed.index->close(); });
        closed.pin.reset();
        if (closed.generation)
            co_await joined(
              kept, [&closed] { return closed.generation->close(); });
        if (closed.runs)
            co_await joined(kept, [&closed] { return closed.runs->close(); });
        closed.reading.reset();
        if (closed.writer) {
            // A failed segment's writer reports its failure again.
            runtime::first_failure again;
            co_await joined(
              closed.life == segment_life::failed ? again : kept,
              [&closed] { return closed.writer->close(); });
            closed.writer.reset();
        }
        forget_facts(closed);
        closed.feeding.reset();
        closed.index.reset();
        closed.generation.reset();
        closed.runs.reset();
        settle(closed);
        co_return runtime::result<void>{};
    }

    struct removal_paths final {
        runtime::file_path above, live, deleting;
    };
    [[nodiscard]] runtime::result<removal_paths>
    where(const owner& removed) const {
        const auto paths = local_paths::make(removed.device->root);
        if (!paths) return runtime::failure(paths.error());
        const local_segment_name name{
          removed.context.segment(), removed.context.generation()};
        auto above = paths->segment_bucket(shard_, name.segment);
        if (!above) return runtime::failure(above.error());
        auto live = paths->segment(shard_, name);
        if (!live) return runtime::failure(live.error());
        auto deleting = paths->deleting(shard_, name);
        if (!deleting) return runtime::failure(deleting.error());
        return removal_paths{
          std::move(*above), std::move(*live), std::move(*deleting)};
    }
    // Trims spares beyond what concurrent creations take, in the table's task.
    void trim_spares(device_store_id device) noexcept {
        for (std::size_t i = 0; i != devices_.size(); ++i) {
            if (devices_[i].owner.device() != device || !spares_[i]) continue;
            if (spares_[i]->size() <= config_.maximum_creations) return;
            // Its unlinks keep a device failure in the device's latch; one
            // whose spares cannot share it is left for the next report.
            if (!latch_for(devices_[i])) return;
            try {
                static_cast<void>(
                  tasks_.spawn([this, i] { return trimmed(*spares_[i]); }));
            } catch (...) {
            }
            return;
        }
    }
    seastar::future<> trimmed(local_spares<Backend, local_segment_name>& pool) {
        seastar::abort_source abort;
        codec::cooperative_work work{config_.policy, abort};
        try {
            const auto turn = co_await pool.turn();
            static_cast<void>(
              co_await pool.trim(config_.maximum_creations, work));
        } catch (...) {
            // Only room depends on it; the next report tries again.
            static_cast<void>(detail::recognized_or_rethrown());
        }
    }
    [[nodiscard]] local_spares<Backend, local_segment_name>*
    spares_on(const local_device_spec& on) noexcept {
        auto& pool = spares_[static_cast<std::size_t>(&on - devices_.data())];
        return pool ? &*pool : nullptr;
    }
    // Where a seal keeping a failed segment's whole reported prefix ends; a
    // prefix inside a held run ends where its closing footer pads to.
    [[nodiscard]] std::optional<runtime::file_position>
    sealable_end(const owner& found) const noexcept {
        if (!found.writer) return std::nullopt;
        const auto start = found.writer->header_end();
        if (!start) return std::nullopt;
        if (!found.reported) return *start;
        const auto end = found.reported->covered.bytes().end();
        if (found.reported->footer) return end;
        const auto alignment = found.writer->descriptor().alignment;
        const auto footer = aligned_envelope_layout::make(
          {byte_count{codec::envelope_prefix_bytes},
           durable_footer_fixed_bytes,
           {}},
          end,
          envelope_placement::ends_span,
          alignment,
          config_.policy,
          durable_footer_limits);
        if (!footer) return std::nullopt;
        return runtime::file_position{
          end.value() + footer->encoded_bytes().value()};
    }
    // Keeps a removed segment's data file as a spare while its device is
    // healthy and within share: moved in, both directories synced under one
    // turn. A failed move leaves the file to the sweep.
    seastar::future<runtime::result<void>> recycle(
      const owner& removed,
      const removal_paths& at,
      segment_removal& outcome,
      codec::cooperative_work& work) {
        auto* pool = spares_on(*removed.device);
        if (!pool || !placement_) co_return runtime::result<void>{};
        const auto device = removed.device->owner.device();
        if (placement_->state(device, Clock::now()) != device_state::healthy)
            co_return runtime::result<void>{};
        const auto data = local_child_path(
          at.deleting, runtime::file_name::make("data").value());
        if (!data) co_return runtime::failure(data.error());
        if (const auto latch = latch_for(*removed.device); !latch)
            co_return runtime::failure(latch.error());
        const auto turn = co_await pool->turn();
        // A move that failed keeps nothing: the sweep removes what is left.
        const auto kept = co_await pool->move_in(
          *data,
          {removed.context.segment(), removed.context.generation()},
          work,
          placement_->share(device));
        if (!kept || !*kept) co_return runtime::result<void>{};
        ++outcome.removed;
        ++outcome.recycled;
        if (auto settled = co_await pool->settle(work); !settled) {
            unsynced(removed) = settled.error();
            co_return settled;
        }
        co_return runtime::result<void>{};
    }
    // Whether its close, or the table's, asks a removal to stop where it
    // stands. What it did is on the device, and a restart goes on from it.
    [[nodiscard]] bool stopped(const owner& removed) const noexcept {
        return closing_ || removed.closing.has_value();
    }
    // Whether a restart would still look for it (local_checkpoint::names()).
    [[nodiscard]] bool named(const owner& removed) const {
        // What was not covered or released may be in a checkpoint still.
        return checkpoint_
               && (!removed.resolved || named_below(removed.context, removed.quiet));
    }
    // The same for an unattached segment whose PREPAREs lie below `below`.
    [[nodiscard]] bool named_below(
      const segment_context& context,
      const std::optional<local_wal_cursor>& below) const {
        if (!checkpoint_) return false;
        if (!below) return true;
        const auto still = checkpoint_->names(context, *below);
        return !still || *still;
    }
    // A removal directory sync failed on this device in this process: nothing
    // more is done to removal directories there. Kept for any error, since a
    // sync that failed for space lost what it covered too (fsync(2)).
    [[nodiscard]] std::optional<runtime::operation_error>&
    unsynced(const owner& on) noexcept {
        return unsynced_[static_cast<std::size_t>(on.device - devices_.data())];
    }
    // Whether a removal on `on`'s device may go on and answer from it: not on
    // a device the start set aside as not there, which this process holds no
    // lock on and whose segments wait for a start that has it (unavailable,
    // as a session there is); not once a removal's directory sync failed
    // there (unsynced()), nor once its latch holds a failure of the device
    // (latch_proof()).
    runtime::result<void> removable(const owner& on) {
        if (gone_[static_cast<std::size_t>(on.device - devices_.data())])
            return runtime::failure(detail::path_error(errc::unavailable));
        if (const auto& failed = unsynced(on)) return runtime::failure(*failed);
        const auto latch = latch_for(*on.device);
        if (!latch) return runtime::failure(latch.error());
        return latch_proof(*latch);
    }
    // Closes a failed segment's admission: what it accepted settles.
    void hush(owner& quieted) noexcept {
        if (!quieted.target) return;
        try {
            static_cast<void>(tasks_.spawn(
              [this, target = *quieted.target] { return hushed(target); }));
        } catch (...) {
        }
    }
    seastar::future<> hushed(local_append_target target) {
        try {
            static_cast<void>(co_await append_.quiesce(target));
        } catch (...) {
        }
    }
    // Starts a failed owner's release (see fail()), left to a begun close or
    // removal. One that cannot start keeps why in its debt.
    void release(owner& failed) noexcept {
        if (failed.closing || failed.removing) return;
        failed.releasing = true;
        runtime::result<void> spawned = runtime::failure(
          detail::path_error(errc::resource_exhausted));
        try {
            spawned = tasks_.spawn(
              [this, &failed] { return released(failed); });
        } catch (...) {
        }
        if (!spawned) {
            failed.releasing = false;
            failed.debt.observe(spawned.error());
            settle(failed);
        }
    }
    // Whoever waits for the release is told however it ends.
    seastar::future<> released(owner& failed) {
        const stay inside{*this, failed};
        const auto ended = seastar::defer([this, &failed] noexcept {
            failed.releasing = false;
            settle(failed);
        });
        try {
            if (failed.target) {
                if (
                  const auto quiet = co_await append_.quiesce(*failed.target);
                  quiet) {
                    // Everything it accepted settled: its prefix is final.
                    if (auto at = append_.reported(*failed.target); at)
                        failed.reported = *at;
                    if (auto gone = append_.detach(*failed.target); gone) {
                        failed.facts.emplace(std::move(gone->retry));
                        failed.durable = gone->boundary;
                        failed.target.reset();
                        failed.quiet = quieted(failed.context);
                        settle(failed);
                    } else {
                        failed.debt.observe(gone.error());
                    }
                } else {
                    failed.debt.observe(quiet.error());
                }
            }
            if (!failed.target && failed.writer) {
                co_await failed.writer->release_writing(failed.failure);
                failed.released = true;
            }
        } catch (...) {
            failed.debt.observe(detail::recognized_or_rethrown());
        }
    }
    // Whether the generation's pinned root matches the held extent and history.
    [[nodiscard]] static bool pinned_as(
      const local_generation_pin& pinned,
      const sealed_segment_expectation& expected) {
        const auto& boundary = pinned.boundary();
        const auto* root = boundary ? std::get_if<sealed_footer>(&*boundary)
                                    : nullptr;
        return root && root->coverage() == expected.extent.coverage
               && root->extent_digest() == expected.extent.digest
               && root->encoded_extent().end() == expected.extent.file_end
               && pinned.data_end()
                    == std::optional{expected.extent.coverage.bytes().end()};
    }
    // Checks a caller's word about a sealed segment against its device: reads
    // its publication and root in one of the cache's load slots (see
    // open_in_slot()); nothing stays open.
    seastar::future<runtime::result<void>> prove_sealed(
      const local_device_spec& device,
      const sealed_segment_expectation& expected,
      codec::cooperative_work& work,
      seastar::abort_source* abort) {
        const auto turn = co_await cache_.take_turn(abort);
        if (!turn) co_return runtime::failure(turn.error());
        const local_generation_expectation against{
          expected.generation,
          expected.publication,
          expected.descriptor,
          expected.history.logical_origin,
          expected.roots};
        // Replaced on every path below.
        runtime::result<std::unique_ptr<local_generation_owner>> generation
          = failed(errc::invariant_violation);
        try {
            generation = co_await local_generation_owner::open(
              files_,
              ownership_,
              device,
              shard_,
              against,
              reading_,
              config_.metadata,
              work,
              config_.readers);
        } catch (...) {
            generation = runtime::failure(detail::recognized_or_rethrown());
        }
        if (!generation) co_return runtime::failure(generation.error());
        runtime::result<void> proved{};
        try {
            const auto pinned = (*generation)->pin();
            if (!pinned)
                proved = runtime::failure(pinned.error());
            else if (!pinned_as(*pinned, expected))
                proved = failed(errc::wrong_context);
        } catch (const std::bad_alloc&) {
            proved = failed(errc::resource_exhausted);
        }
        runtime::first_failure unkept;
        co_await joined(
          unkept, [&generation] { return (*generation)->close(); });
        co_return proved;
    }
    // Nothing when another caller brought the segment meanwhile.
    seastar::future<std::optional<segment_removal>> remove_unowned(
      const deletion_authorization& authorization,
      std::optional<sealed_segment_expectation> held,
      seastar::abort_source* caller) {
        segment_removal refused;
        const auto segment = authorization.segment;
        const auto* claimed = held && names(*held, segment) ? &*held : nullptr;
        seastar::abort_source abort;
        codec::cooperative_work work{config_.policy, abort};
        // Replaced on every path below.
        runtime::result<std::optional<segment_directory>> place = failed(
          errc::invariant_violation);
        // A device a start set aside is not looked at: its root may not be
        // there.
        std::array<device_store_id, maximum_local_devices> aside{};
        std::size_t asides = 0;
        for (std::size_t i = 0; i != devices_.size(); ++i)
            if (aside_[i]) aside[asides++] = devices_[i].owner.device();
        try {
            place = co_await find_segment_directory(
              files_,
              ownership_,
              devices_,
              shard_,
              segment,
              work,
              std::span<const device_store_id>{aside.data(), asides});
        } catch (...) {
            place = runtime::failure(detail::answer_thrown(refused.failure));
        }
        if (!place) {
            refused.failure.observe(place.error());
            co_return refused;
        }
        // Another caller may have brought the segment while its directory
        // was looked for: its owner says the rest.
        if (closing_) {
            refused.failure.observe(detail::path_error(errc::closed));
            co_return refused;
        }
        if (find(segment)) co_return std::nullopt;
        const local_device_spec* on = nullptr;
        auto verdict = authorization_verdict::repeated;
        if (*place && !(*place)->marked) {
            // Whole under its own name: only as the sealed segment its
            // caller holds it to be, where it is, and as the device says.
            refused.verdict = check_deletion(authorization, claimed);
            if (refused.verdict != authorization_verdict::authorized)
                co_return refused;
            on = store((*place)->device);
            if (!on || claimed->device != (*place)->device) {
                refused.verdict = authorization_verdict::wrong_identity;
                co_return refused;
            }
            if (
              const auto proved = co_await prove_sealed(
                *on, *claimed, work, caller);
              !proved) {
                if (proved.error().code() == errc::wrong_context)
                    refused.verdict = authorization_verdict::wrong_identity;
                else
                    refused.failure.observe(proved.error());
                co_return refused;
            }
            verdict = authorization_verdict::authorized;
        } else if (*place) {
            on = store((*place)->device);
        } else {
            // On no device: any one of them shows that, and where the
            // removal looks is of no account, but for one set aside.
            for (std::size_t i = 0; i != devices_.size(); ++i)
                if (!on && devices_[i].stores_data() && !aside_[i])
                    on = &devices_[i];
        }
        refused.verdict = verdict;
        if (!on) {
            refused.failure.observe(detail::path_error(errc::wrong_context));
            co_return refused;
        }
        // Its place among those being removed, while its attempt runs.
        acquisition order;
        std::optional<acquiring> taking{std::in_place, *this};
        order.next(rank::deleting);
        auto removal = runtime::try_get_units(deleting_, 1);
        if (!removal) {
            ask_owed();
            if (auto granted = co_await deleting_.wait(1, caller); !granted) {
                refused.failure.observe(granted.error());
                co_return refused;
            }
            removal.emplace(deleting_, 1);
        }
        // After the waits: the table may be closing, and another caller
        // may have brought the segment.
        if (closing_) {
            refused.failure.observe(detail::path_error(errc::closed));
            co_return refused;
        }
        if (find(segment)) co_return std::nullopt;
        auto* made = insert(segment, *on, segment_life::deleting);
        if (!made) {
            refused.failure.observe(
              detail::path_error(errc::resource_exhausted));
            co_return refused;
        }
        made->held.deleting = std::move(*removal);
        taking.reset();
        settle(*made);
        if (claimed) made->extent = claimed->extent;
        made->accepted = authorization;
        made->brought = true;
        co_return co_await attempted(made, verdict);
    }
    // Whether `name` is one a segment's directory holds of the segment: one
    // of its three files, or what an interrupted publication of one left.
    [[nodiscard]] static bool own_file(std::string_view name) {
        for (const std::string_view file :
             {"descriptor", "data", "published"}) {
            if (name == file) return true;
            const auto target = runtime::file_name::make(file);
            if (target && parse_local_temporary_name(name, *target))
                return true;
        }
        return false;
    }
    // The same of the directory of its bundles.
    [[nodiscard]] static bool own_object(std::string_view name) {
        if (parse_local_sequence_name(name, false)) return true;
        if (name.size() <= 24) return false;
        const auto target = runtime::file_name::make(
          name.substr(0, name.size() - 24));
        return target && parse_local_temporary_name(name, *target)
               && parse_local_sequence_name(target->value(), false);
    }

    // Renames the segment's directory to its deleting name and syncs the parent
    // before touching anything inside: a crash leaves it whole under one name.
    // Says whether a deleting directory is there.
    seastar::future<runtime::result<bool>> mark(
      const owner& removed,
      const removal_paths& at,
      codec::cooperative_work& work) {
        using output = runtime::result<bool>;
        if (
          const auto valid = co_await ownership_.validate(*removed.device);
          !valid)
            co_return output{runtime::failure(valid.error())};
        if (
          const auto inspected = co_await inspect_local_path(
            files_,
            removed.device->root,
            at.above,
            runtime::file_kind::directory,
            work,
            true);
          !inspected)
            co_return output{runtime::failure(inspected.error())};
        auto opened = co_await files_.open_directory(at.above);
        if (!opened) {
            if (opened.error().code() == errc::not_found)
                co_return output{false};
            co_return output{runtime::failure(opened.error())};
        }
        auto above = std::move(*opened);
        runtime::first_failure failed;
        bool present = true;
        try {
            const auto renamed = latched(
              *removed.device,
              co_await files_.rename(
                at.live, at.deleting, runtime::file_rename_policy::no_replace));
            if (!renamed && renamed.error().code() != errc::not_found) {
                failed.observe(renamed);
            } else if (!renamed) {
                // Nothing under its own name: an attempt before this one
                // marked it, or it is gone.
                const auto status = co_await files_.stat(at.deleting);
                if (status) {
                    if (status->kind != runtime::file_kind::directory)
                        failed.observe(detail::path_error(errc::wrong_context));
                } else if (status.error().code() == errc::not_found) {
                    present = false;
                } else {
                    failed.observe(status);
                }
            }
            if (!failed.failed()) {
                const auto synced = latched(
                  *removed.device, co_await above.sync());
                if (!synced) {
                    unsynced(removed) = synced.error();
                    failed.observe(synced);
                }
            }
        } catch (...) {
            failed.observe(std::current_exception());
        }
        try {
            failed.observe(co_await above.close());
        } catch (...) {
            failed.observe(std::current_exception());
        }
        if (const auto done = detail::settled(failed); !done)
            co_return output{runtime::failure(done.error())};
        co_return output{present};
    }

    // Removes `own`'s files one call at a time, no sync between; other names
    // are left and counted. Missing files and directories count as removed.
    template<typename Own>
    seastar::future<runtime::result<void>> sweep(
      const owner& removed,
      const runtime::file_path& directory,
      bool whole,
      Own own,
      segment_removal& outcome,
      codec::cooperative_work& work) {
        if (
          const auto inspected = co_await inspect_local_path(
            files_,
            removed.device->root,
            directory,
            runtime::file_kind::directory,
            work,
            true);
          !inspected)
            co_return inspected;
        auto opened = co_await files_.open_directory(directory);
        if (!opened) {
            if (opened.error().code() == errc::not_found)
                co_return runtime::result<void>{};
            co_return runtime::failure(opened.error());
        }
        auto names = std::move(*opened);
        runtime::first_failure failed;
        try {
            bool end = false;
            while (!end && !failed.failed()) {
                if (stopped(removed)) {
                    failed.observe(detail::path_error(errc::closed));
                    break;
                }
                if (
                  const auto ready = co_await detail::path_checkpoint(work);
                  !ready) {
                    failed.observe(ready);
                    break;
                }
                auto page = co_await names.next(
                  {.maximum_entries = item_count{16},
                   .maximum_name_bytes = byte_count{4_KiB}});
                if (!page) {
                    failed.observe(page);
                    break;
                }
                end = page->end();
                for (const auto& entry : page->entries()) {
                    const auto& name = entry.name.value();
                    // The directory of its bundles is swept by itself.
                    if (
                      whole && entry.kind == runtime::file_kind::directory
                      && name == "objects")
                        continue;
                    if (
                      entry.kind != runtime::file_kind::regular || !own(name)) {
                        ++outcome.foreign;
                        continue;
                    }
                    const auto path = local_child_path(directory, entry.name);
                    if (!path) {
                        failed.observe(path);
                        break;
                    }
                    const auto gone = latched(
                      *removed.device, co_await files_.remove_file(*path));
                    if (!gone && gone.error().code() != errc::not_found) {
                        failed.observe(gone);
                        break;
                    }
                    ++outcome.removed;
                }
            }
        } catch (...) {
            failed.observe(std::current_exception());
        }
        try {
            failed.observe(co_await names.close());
        } catch (...) {
            failed.observe(std::current_exception());
        }
        co_return detail::settled(failed);
    }

    seastar::future<runtime::result<void>> empty_directory(
      const owner& removed,
      const removal_paths& at,
      segment_removal& outcome,
      codec::cooperative_work& work) {
        if (
          const auto valid = co_await ownership_.validate(*removed.device);
          !valid)
            co_return valid;
        const auto objects = local_child_path(
          at.deleting, runtime::file_name::make("objects").value());
        if (!objects) co_return runtime::failure(objects.error());
        if (
          const auto swept = co_await sweep(
            removed,
            *objects,
            false,
            [](std::string_view name) { return own_object(name); },
            outcome,
            work);
          !swept)
            co_return swept;
        // Its bundles' directory goes when nothing else is left in it.
        if (outcome.foreign == 0) {
            const auto gone = latched(
              *removed.device, co_await files_.remove_directory(*objects));
            if (!gone && gone.error().code() != errc::not_found) co_return gone;
        }
        co_return co_await sweep(
          removed,
          at.deleting,
          true,
          [](std::string_view name) { return own_file(name); },
          outcome,
          work);
    }

    // The directory goes last, with one sync of its parent; after that none of
    // the segment's names comes back.
    seastar::future<runtime::result<void>> remove_directory(
      const owner& removed,
      const removal_paths& at,
      codec::cooperative_work& work) {
        if (
          const auto inspected = co_await inspect_local_path(
            files_,
            removed.device->root,
            at.above,
            runtime::file_kind::directory,
            work,
            true);
          !inspected)
            co_return inspected;
        auto opened = co_await files_.open_directory(at.above);
        if (!opened) {
            if (opened.error().code() == errc::not_found)
                co_return runtime::result<void>{};
            co_return runtime::failure(opened.error());
        }
        auto above = std::move(*opened);
        runtime::first_failure failed;
        try {
            const auto gone = latched(
              *removed.device, co_await files_.remove_directory(at.deleting));
            if (!gone && gone.error().code() != errc::not_found)
                failed.observe(gone);
            if (!failed.failed()) {
                const auto synced = latched(
                  *removed.device, co_await above.sync());
                if (!synced) {
                    unsynced(removed) = synced.error();
                    failed.observe(synced);
                }
            }
        } catch (...) {
            failed.observe(std::current_exception());
        }
        try {
            failed.observe(co_await above.close());
        } catch (...) {
            failed.observe(std::current_exception());
        }
        co_return detail::settled(failed);
    }

    // The mark stands where a sealed publication would. What could not be
    // released is owed and asked for again by the next attempt.
    void resolve(owner& removed) {
        if (removed.resolved) return;
        const local_object_publication stands{
          removed.context, local_object_state::deleting, std::nullopt, {}};
        bool done = true;
        if (checkpoint_)
            if (auto covered = checkpoint_->cover(stands); !covered) {
                removed.debt.observe(covered.error());
                done = false;
            }
        // Nothing pinned is nothing to release.
        if (
          const auto released = append_.discharge_pinned(stands);
          !released && released.error().code() != errc::not_found) {
            removed.debt.observe(released.error());
            done = false;
        }
        if (!removed.quiet) removed.quiet = quiet_below(removed.context);
        removed.resolved = done;
    }

    seastar::future<segment_removal> remove_owned(owner& removed) {
        segment_removal outcome;
        const auto owed = [&](const runtime::operation_error& why) {
            outcome.failure.observe(why);
            removed.debt.observe(why);
        };
        // On a device that is not there nothing is asked of it, and after a
        // failed sync or a latched device failure nothing on the device proves
        // anything: the segment stays deleting, and the next start decides.
        if (const auto refused = removable(removed); !refused) {
            outcome.failure.observe(refused);
            co_return outcome;
        }
        if (stopped(removed)) {
            outcome.failure.observe(detail::path_error(errc::closed));
            co_return outcome;
        }
        if (!removed.drained) {
            if (
              const auto let_go = co_await drain(removed, removed.debt);
              !let_go) {
                outcome.failure.observe(let_go.error());
                co_return outcome;
            }
            removed.drained = true;
        }
        const auto at = where(removed);
        if (!at) {
            owed(at.error());
            co_return outcome;
        }
        seastar::abort_source abort;
        codec::cooperative_work work{config_.policy, abort};
        if (stopped(removed)) {
            outcome.failure.observe(detail::path_error(errc::closed));
            co_return outcome;
        }
        const auto marked = co_await mark(removed, *at, work);
        if (!marked) {
            // An unsealed segment is its owner's to discard even if its mark
            // failed: the checkpoint and WAL are not held for a device refusing
            // renames.
            if (removed.accepted && !removed.accepted->sealed) resolve(removed);
            owed(marked.error());
            co_return outcome;
        }
        const bool present = *marked;
        resolve(removed);
        // Its deleting name is durable: its decision is retired.
        if (decisions_) {
            try {
                static_cast<void>(
                  co_await decisions_->retire_superseded(removed.context));
            } catch (...) {
            }
            if (stopped(removed)) {
                outcome.failure.observe(detail::path_error(errc::closed));
                co_return outcome;
            }
        }
        if (present) {
            // Its owner holds its place among those being removed, or the
            // one it failed with.
            acquisition order{rank::deleting};
            order.next(rank::removal_turn);
            static_cast<void>(co_await removals_.wait(1));
            const runtime::unit_queue::units turn{removals_, 1};
            if (stopped(removed)) {
                outcome.failure.observe(detail::path_error(errc::closed));
                co_return outcome;
            }
            if (
              const auto kept = co_await recycle(removed, *at, outcome, work);
              !kept) {
                owed(kept.error());
                co_return outcome;
            }
            if (
              const auto emptied = co_await empty_directory(
                removed, *at, outcome, work);
              !emptied) {
                owed(emptied.error());
                co_return outcome;
            }
        }
        // The directory stays while the durable checkpoint may send a restart
        // to it: a checkpoint is asked for once; a later request finishes the
        // removal.
        if (named(removed)) {
            if (!stopped(removed)) {
                try {
                    static_cast<void>(co_await checkpoint_->let_go());
                } catch (...) {
                }
            }
            if (named(removed)) {
                outcome.settling = true;
                co_return outcome;
            }
        }
        if (present) {
            if (stopped(removed)) {
                outcome.failure.observe(detail::path_error(errc::closed));
                co_return outcome;
            }
            if (
              const auto gone = co_await remove_directory(removed, *at, work);
              !gone) {
                owed(gone.error());
                co_return outcome;
            }
        }
        // Gone is a proof from the device: none is given once its latch
        // holds a failure another owner there met while this ran.
        if (const auto refused = removable(removed); !refused) {
            outcome.failure.observe(refused);
            co_return outcome;
        }
        outcome.gone = true;
        co_return outcome;
    }

    // Joins the attempt in flight for a deleting owner, or starts the
    // next. The owner may be gone when this returns.
    seastar::future<segment_removal>
    attempted(owner* removed, authorization_verdict verdict) {
        segment_removal refused;
        refused.verdict = verdict;
        if (removed->removing) {
            auto outcome = co_await removed->removing->get_shared_future();
            outcome.verdict = verdict;
            co_return outcome;
        }
        removed->removing.emplace();
        // Taken first: the attempt may have ended, and the owner be gone,
        // by the time it has been started.
        auto joined = removed->removing->get_shared_future();
        runtime::result<void> spawned;
        try {
            spawned = tasks_.spawn(
              [this, removed] { return run_removal(*removed); });
        } catch (...) {
            spawned = runtime::failure(
              detail::path_error(errc::resource_exhausted));
        }
        if (!spawned) {
            // Nothing began: the next request is a new attempt.
            removed->removing.reset();
            refused.failure.observe(spawned.error());
            co_return refused;
        }
        auto outcome = co_await std::move(joined);
        outcome.verdict = verdict;
        co_return outcome;
    }

    // A gone segment leaves the table; one owned before stays deleting.
    seastar::future<> run_removal(owner& removed) {
        segment_removal outcome;
        // As run_close() does for the seals that wait for a place, and for
        // its index's publication.
        end_place_waits(removed);
        end_publication(removed);
        try {
            // Everyone inside leaves first: a seal's tail closes its
            // writer, and whoever came for a session finds the segment
            // deleting.
            co_await removed.left.when(
              [&removed] { return removed.inside == 0; });
            outcome = co_await remove_owned(removed);
        } catch (...) {
            outcome.failure.observe(std::current_exception());
            outcome.gone = false;
        }
        outcome.debt = removed.debt;
        auto ended = std::move(*removed.removing);
        removed.removing.reset();
        // One made for this removal holds nothing, and what was reached is
        // on the device: it goes with the attempt. Its close waits for
        // this attempt, and takes the owner out itself.
        if ((outcome.gone || removed.brought) && !removed.closing)
            erase(removed);
        ended.set_value(std::move(outcome));
    }

    seastar::future<> run_close(owner& closed) {
        runtime::first_failure kept;
        retire(closed);
        // Ends seals waiting for a place and the index publication in flight.
        end_place_waits(closed);
        end_publication(closed);
        try {
            // A removal in flight stops where it stands, and everyone
            // inside leaves: a transition in flight ends, and whoever
            // waited for one finds the owner closing.
            if (closed.removing)
                static_cast<void>(
                  co_await closed.removing->get_shared_future());
            co_await closed.left.when([&closed] { return closed.inside == 0; });
        } catch (...) {
            kept.observe(std::current_exception());
        }
        bool held = false;
        try {
            held = !(co_await drain(closed, kept)).has_value();
        } catch (...) {
            // Nothing says what is still open of it: it stays.
            kept.observe(std::current_exception());
            held = true;
        }
        auto ended = std::move(*closed.closing);
        if (held) {
            // The append owner still holds its attachment, and with it the
            // writer: the owner stays, failed or still being removed, for
            // another attempt.
            closed.failure.observe(detail::settled(kept));
            if (closed.life != segment_life::deleting) {
                if (closed.life == segment_life::prepared)
                    closed.unactivated = true;
                closed.life = segment_life::failed;
            }
            closed.closing.reset();
            settle(closed);
            // A sealed owner that failed frees its place among the sealed.
            if (closed.freed_for)
                *std::exchange(closed.freed_for, nullptr) = true;
            tell_room();
        } else {
            erase(closed);
        }
        ended.set_value(detail::settled(kept));
    }

    workload_reservation held_;
    // The run feeds and sealed indexes of the recent owners, prepaid.
    workload_reservation companions_;
    Backend& files_;
    Owner& ownership_;
    std::span<const local_device_spec> devices_;
    std::uint32_t shard_;
    append_type& append_;
    checkpoint_type* checkpoint_;
    const local_control_owner<Backend, Owner>* control_;
    recovery_decision_log<Backend, Owner>* decisions_;
    zero_chunk_ptr zeros_;
    allocator_type& ids_;
    page_cache& cache_;
    sparse_index_residency& residency_;
    sparse_index_rebuild_limit& rebuilds_;
    workload_budget& writing_;
    workload_budget& reading_;
    workload_budget& rebuilding_;
    device_table* placement_;
    segment_table_config config_;
    unsealed_bytes unsealed_;
    // In the canonical order of their contexts.
    std::vector<std::unique_ptr<owner>> owners_;
    segment_roll_sink told_;
    std::optional<runtime::deadlines_handle> deadlines_;
    told_list untold_;
    std::size_t aging_{0};
    seastar::condition_variable wake_;
    bool stirred_{false}, untelling_{false};
    // The untold unsealed bytes passed the target since the turn looked.
    bool restart_due_{false};
    sealed_places_sink places_told_;
    std::uint32_t place_waiting_{0};
    bool places_pressed_{false};
    runtime::unit_queue seals_;
    runtime::unit_queue removals_;
    // The table's bounds, each lent to the owners counted in it; see settle().
    runtime::unit_queue writable_;
    runtime::unit_queue adoptable_;
    // Kept unsealed segments awaiting a recovering place, in order: those
    // before `granted_` were handed a place, those before `taken_` are taken
    // in.
    std::vector<std::unique_ptr<owner>> adoptions_;
    std::size_t granted_{0}, taken_{0};
    std::optional<workload_reservation> adopting_held_;
    waiter_list adopting_;
    bool taking_in_{false};
    runtime::unit_queue creations_;
    runtime::unit_queue prepared_;
    runtime::unit_queue deleting_;
    // Sealed places a restart still names: one per unpassed mark, one per seal
    // until its publication is covered (see checkpointed()).
    runtime::unit_queue named_;
    unpassed_restart_marks marks_;
    std::uint32_t marking_{0};
    std::uint32_t rows_lent_{0};
    // A start's owed rows and the places they hold; see seed_restart_marks().
    struct owed_rows final {
        restart_mark mark;
        std::uint32_t prepared{0}, deleting{0};
    };
    std::array<std::optional<owed_rows>, 2> owed_{};
    bool release_asked_{false}, holders_asked_{false};
    std::optional<local_wal_cursor> told_cutoff_;
    std::optional<local_store_context> wal_owner_;
    // Where the WAL ended as each of the last segments left the append owner,
    // oldest first; others share the floor. Lost when the WAL could not say.
    seastar::chunked_vector<std::optional<quiet_mark>> quiet_;
    std::size_t quiet_first_{0}, quiet_size_{0};
    std::optional<local_wal_cursor> quiet_floor_;
    bool quiet_lost_{false};
    // One set of grants for each seal that may run at once, and which of
    // them no seal holds: a seal that holds a unit of `seals_` finds one.
    std::vector<segment_seal_grants> sealing_;
    std::uint32_t sealing_free_{0};
    std::array<bool, maximum_local_devices> aside_{}, gone_{};
    std::array<std::optional<runtime::operation_error>, maximum_local_devices>
      unsynced_{};
    std::array<
      std::optional<local_spares<Backend, local_segment_name>>,
      maximum_local_devices>
      spares_;
    std::uint64_t uses_{0};
    local_failure_sink failures_;
    // Owners about to be among the sealed: each has its place already.
    std::uint32_t arriving_{0};
    waiter_list room_;
    std::uint32_t room_told_{0};
    std::uint32_t callers_{0};
    waiter_list callers_left_;
    std::uint32_t acquiring_{0};
    std::uint64_t tail_device_reads_{0};
    std::uint64_t walks_{0};
    // Owners owing their index, in order; one publication at a time.
    using unpublished_list = boost::intrusive::list<
      owner,
      boost::intrusive::member_hook<
        owner,
        boost::intrusive::list_member_hook<>,
        &owner::unpublished>>;
    unpublished_list unpublished_;
    bool publishing_{false};
    std::uint64_t index_publications_{0};
    std::uint32_t publications_in_flight_{0};
    segment_expectation_sink expectations_;
    bool closing_{false}, closed_{false};
    std::optional<seastar::shared_promise<runtime::result<void>>> ending_;
    // Seal and close attempts; joined last by close().
    runtime::task_scope tasks_;
};

} // namespace kwaque::storage
