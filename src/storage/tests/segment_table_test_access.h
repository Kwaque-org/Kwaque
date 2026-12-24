#pragma once

#include "src/base/units.h"
#include "src/runtime/file.h"
#include "src/runtime/time.h"
#include "src/runtime/waiting.h"
#include "src/storage/format_context.h"
#include "src/storage/local_types.h"
#include "src/storage/page_cache.h"
#include "src/storage/segment_lifecycle.h"
#include "src/storage/sparse_index_owner.h"
#include "src/storage/tests/segment_writer_test_access.h"
#include "src/storage/unsealed_bytes.h"

#include <seastar/core/coroutine.hh>
#include <seastar/core/future.hh>

#include <cstddef>
#include <cstdint>
#include <optional>
#include <stdexcept>

namespace kwaque::storage {
// What a segment table's waits hold and who waits in them, for the cases
// that wait on them.
class segment_table_test_access final {
public:
    // The table's bounds, each counted as its owners hold it.
    enum class bound : std::uint8_t {
        writable,
        adoptable,
        creations,
        prepared,
        deleting,
        named,
        seals,
        removals,
    };
    template<
      runtime::file_system_backend Backend,
      typename Owner,
      runtime::monotonic_clock Clock>
    static std::size_t
    waiters(segment_table<Backend, Owner, Clock>& table, bound which) {
        return queue(table, which).waiters();
    }
    template<
      runtime::file_system_backend Backend,
      typename Owner,
      runtime::monotonic_clock Clock>
    static std::size_t
    available(segment_table<Backend, Owner, Clock>& table, bound which) {
        return queue(table, which).available_units();
    }
    // Opens that wait for a place among the sealed.
    template<
      runtime::file_system_backend Backend,
      typename Owner,
      runtime::monotonic_clock Clock>
    static std::size_t
    room_waiters(const segment_table<Backend, Owner, Clock>& table) {
        std::size_t waiting = 0;
        for ([[maybe_unused]] const auto& node : table.room_)
            ++waiting;
        return waiting;
    }
    // Places among the sealed taken for owners not among them yet.
    template<
      runtime::file_system_backend Backend,
      typename Owner,
      runtime::monotonic_clock Clock>
    static std::uint32_t
    arriving(const segment_table<Backend, Owner, Clock>& table) noexcept {
        return table.arriving_;
    }
    // The owners closing now.
    template<
      runtime::file_system_backend Backend,
      typename Owner,
      runtime::monotonic_clock Clock>
    static std::size_t
    closing(const segment_table<Backend, Owner, Clock>& table) noexcept {
        std::size_t count = 0;
        for (const auto& held : table.owners_)
            if (held->closing) ++count;
        return count;
    }
    // Whether a segment's owner was chosen to be let go for a place among
    // the sealed and still points at whoever chose it.
    template<
      runtime::file_system_backend Backend,
      typename Owner,
      runtime::monotonic_clock Clock>
    static bool evicting(
      const segment_table<Backend, Owner, Clock>& table,
      const segment_context& context) {
        const auto* found = table.find(context);
        return found && found->freed_for != nullptr;
    }
    // What a writable segment's device promised it, its data file's granted
    // extent, and its reserved end: what its admitted groups write up to.
    struct space_grant final {
        std::uint64_t extent{0}, reserved{0};
    };
    template<
      runtime::file_system_backend Backend,
      typename Owner,
      runtime::monotonic_clock Clock>
    static std::optional<space_grant> granted(
      const segment_table<Backend, Owner, Clock>& table,
      const segment_context& context) {
        const auto* found = table.find(context);
        if (!found || !found->writer) return std::nullopt;
        const auto& at = found->writer->progress();
        return space_grant{
          found->writer->granted_extent().value(),
          at ? at->reserved.bytes.value() : 0};
    }
    // Whether a segment's owner was made for a reader whose word the device
    // has not yet borne out.
    template<
      runtime::file_system_backend Backend,
      typename Owner,
      runtime::monotonic_clock Clock>
    static bool unproved(
      const segment_table<Backend, Owner, Clock>& table,
      const segment_context& context) {
        const auto* found = table.find(context);
        return found && found->unproved;
    }
    // A hold on a segment's owner, as a caller inside it across a wait
    // holds it: its close waits until the hold is dropped.
    template<
      runtime::file_system_backend Backend,
      typename Owner,
      runtime::monotonic_clock Clock>
    static auto hold_inside(
      segment_table<Backend, Owner, Clock>& table,
      const segment_context& context) {
        auto* found = table.find(context);
        if (!found) throw std::logic_error("no owner of the segment to hold");
        return
          typename segment_table<Backend, Owner, Clock>::stay{table, *found};
    }
    // Whether a seal of a failed or recovered segment holds its owner's turn
    // and has found it so: it may make the segment sealed from here.
    template<
      runtime::file_system_backend Backend,
      typename Owner,
      runtime::monotonic_clock Clock>
    static bool unwritten_sealing(
      const segment_table<Backend, Owner, Clock>& table,
      const segment_context& context) {
        const auto* found = table.find(context);
        return found && found->unwritten_sealing;
    }
    template<
      runtime::file_system_backend Backend,
      typename Owner,
      runtime::monotonic_clock Clock>
    static std::size_t owner_waiters(
      const segment_table<Backend, Owner, Clock>& table,
      const segment_context& context) {
        const auto* found = table.find(context);
        if (!found) return 0;
        std::size_t waiting = 0;
        for ([[maybe_unused]] const auto& node : found->waiters)
            ++waiting;
        return waiting;
    }
    template<
      runtime::file_system_backend Backend,
      typename Owner,
      runtime::monotonic_clock Clock>
    static std::size_t
    extensions(const segment_table<Backend, Owner, Clock>& table) {
        std::size_t extending = 0;
        for (const auto& kept : table.owners_)
            if (
              kept && kept->writer
              && segment_writer_test_access::extending(*kept->writer))
                ++extending;
        return extending;
    }
    template<
      runtime::file_system_backend Backend,
      typename Owner,
      runtime::monotonic_clock Clock>
    static page_cache& cache(segment_table<Backend, Owner, Clock>& table) {
        return table.cache_;
    }
    // Pages the reads of a segment's sealed retry summary read since what
    // the cache holds of it was made.
    template<
      runtime::file_system_backend Backend,
      typename Owner,
      runtime::monotonic_clock Clock>
    static std::uint64_t retry_pages_read(
      const segment_table<Backend, Owner, Clock>& table,
      const segment_context& context) {
        const auto* found = table.find(context);
        return found && found->retries ? found->retries->read : 0;
    }
    // Pins of a sealed segment's generation, of its retry summary's root, and
    // of its index's roots: none for a segment whose generation is not open.
    template<
      runtime::file_system_backend Backend,
      typename Owner,
      runtime::monotonic_clock Clock>
    static std::uint32_t generation_pins(
      const segment_table<Backend, Owner, Clock>& table,
      const segment_context& context) {
        const auto* found = table.find(context);
        return found && found->generation ? found->generation->pins() : 0;
    }
    template<
      runtime::file_system_backend Backend,
      typename Owner,
      runtime::monotonic_clock Clock>
    static std::uint32_t retry_root_pins(
      const segment_table<Backend, Owner, Clock>& table,
      const segment_context& context) {
        const auto* found = table.find(context);
        return found && found->generation
                 ? found->generation->root_pins(local_root_kind::sealed_retry)
                 : 0;
    }
    template<
      runtime::file_system_backend Backend,
      typename Owner,
      runtime::monotonic_clock Clock>
    static std::uint32_t index_root_pins(
      const segment_table<Backend, Owner, Clock>& table,
      const segment_context& context) {
        const auto* found = table.find(context);
        return found && found->index ? found->index->root_pins() : 0;
    }
    // Whether an index publication runs or waits to: none when every owed
    // index the table found was tried.
    template<
      runtime::file_system_backend Backend,
      typename Owner,
      runtime::monotonic_clock Clock>
    static bool
    publishing(const segment_table<Backend, Owner, Clock>& table) noexcept {
        return table.publishing_ || !table.unpublished_.empty();
    }
    // Callers inside a segment's owner: none when the table may let it go.
    template<
      runtime::file_system_backend Backend,
      typename Owner,
      runtime::monotonic_clock Clock>
    static std::uint32_t inside(
      const segment_table<Backend, Owner, Clock>& table,
      const segment_context& context) {
        const auto* found = table.find(context);
        return found ? found->inside : 0;
    }
    template<
      runtime::file_system_backend Backend,
      typename Owner,
      runtime::monotonic_clock Clock>
    static std::uint32_t publications_in_flight(
      const segment_table<Backend, Owner, Clock>& table) noexcept {
        return table.publications_in_flight_;
    }
    // What a segment's sealed index answers from, when its sealed form is
    // open; and whether its seal's index waits, frozen, for that form.
    template<
      runtime::file_system_backend Backend,
      typename Owner,
      runtime::monotonic_clock Clock>
    static std::optional<sparse_index_source> index_source(
      const segment_table<Backend, Owner, Clock>& table,
      const segment_context& context) {
        const auto* found = table.find(context);
        if (!found || !found->index) return std::nullopt;
        return found->index->source();
    }
    template<
      runtime::file_system_backend Backend,
      typename Owner,
      runtime::monotonic_clock Clock>
    static bool keeps_fed(
      const segment_table<Backend, Owner, Clock>& table,
      const segment_context& context) {
        const auto* found = table.find(context);
        return found && found->keeps_fed && found->feeding
               && !found->feeding->empty();
    }
    // A seal slot, taken as a seal takes it, and given back when the units
    // are dropped: seals asked meanwhile wait for it in arrival order.
    template<
      runtime::file_system_backend Backend,
      typename Owner,
      runtime::monotonic_clock Clock>
    static seastar::future<runtime::unit_queue::units>
    hold_seal_slot(segment_table<Backend, Owner, Clock>& table) {
        if (auto granted = co_await table.seals_.wait(1); !granted)
            throw std::runtime_error("a seal slot was broken while held for");
        co_return runtime::unit_queue::units{table.seals_, 1};
    }
    // Whether a removal of `context` would keep its directory now, for a
    // durable checkpoint that may still send a restart to it (the table's
    // named()); nothing when the table holds no owner of it.
    template<
      runtime::file_system_backend Backend,
      typename Owner,
      runtime::monotonic_clock Clock>
    static std::optional<bool> removal_named(
      const segment_table<Backend, Owner, Clock>& table,
      const segment_context& context) {
        const auto* found = table.find(context);
        if (!found) return std::nullopt;
        return table.named(*found);
    }
    // What the table's segments left unsealed hold, and those of them that
    // take appends and were not told to roll for it.
    template<
      runtime::file_system_backend Backend,
      typename Owner,
      runtime::monotonic_clock Clock>
    static std::uint64_t
    unsealed_total(const segment_table<Backend, Owner, Clock>& table) noexcept {
        return table.unsealed_.total();
    }
    template<
      runtime::file_system_backend Backend,
      typename Owner,
      runtime::monotonic_clock Clock>
    static std::uint64_t unsealed_untold(
      const segment_table<Backend, Owner, Clock>& table) noexcept {
        return table.unsealed_.untold();
    }
    // The floor the table tells restart_bound at, for a case that cannot
    // write segments of minimum_restart_roll_bytes: set before the table
    // counts anything.
    template<
      runtime::file_system_backend Backend,
      typename Owner,
      runtime::monotonic_clock Clock>
    static void scale_restart_floor(
      segment_table<Backend, Owner, Clock>& table, byte_count floor) {
        if (table.unsealed_.total() != 0 || table.size() != 0)
            throw std::logic_error("a restart floor scaled once counted");
        table.unsealed_ = unsealed_bytes{
          byte_count{table.unsealed_.target()}, floor};
    }
    // Walks of a whole sealed extent the table ran: each verifying walk of
    // a seal of a failed or recovered segment, and each rebuild of an owed
    // index that began, on the shard's rebuild limit.
    template<
      runtime::file_system_backend Backend,
      typename Owner,
      runtime::monotonic_clock Clock>
    static std::uint64_t
    extent_walks(const segment_table<Backend, Owner, Clock>& table) noexcept {
        return table.walks_ + table.rebuilds_.walks();
    }
    template<
      runtime::file_system_backend Backend,
      typename Owner,
      runtime::monotonic_clock Clock>
    static std::uint64_t index_publications(
      const segment_table<Backend, Owner, Clock>& table) noexcept {
        return table.index_publications_;
    }
    // Segments a restart found unsealed that wait for a place to be taken
    // in.
    template<
      runtime::file_system_backend Backend,
      typename Owner,
      runtime::monotonic_clock Clock>
    static std::size_t
    adoptions(const segment_table<Backend, Owner, Clock>& table) noexcept {
        return table.adoptions_.size() - table.taken_;
    }
    // Sealed segments whose restart mark no told checkpoint has passed.
    template<
      runtime::file_system_backend Backend,
      typename Owner,
      runtime::monotonic_clock Clock>
    static std::uint32_t
    unpassed_marks(const segment_table<Backend, Owner, Clock>& table) noexcept {
        return table.marks_.size();
    }

private:
    template<
      runtime::file_system_backend Backend,
      typename Owner,
      runtime::monotonic_clock Clock>
    static runtime::unit_queue&
    queue(segment_table<Backend, Owner, Clock>& table, bound which) {
        switch (which) {
        case bound::writable:
            return table.writable_;
        case bound::adoptable:
            return table.adoptable_;
        case bound::creations:
            return table.creations_;
        case bound::prepared:
            return table.prepared_;
        case bound::deleting:
            return table.deleting_;
        case bound::named:
            return table.named_;
        case bound::seals:
            return table.seals_;
        case bound::removals:
            return table.removals_;
        }
        throw std::logic_error("no such bound");
    }
};
} // namespace kwaque::storage
