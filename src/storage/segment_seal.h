#pragma once

#include "src/storage/local_publication.h"
#include "src/storage/local_store_config.h"
#include "src/storage/local_types.h"
#include "src/storage/retry_format.h"
#include "src/storage/segment_immutable.h"
#include "src/storage/segment_leaf.h"

#include <compare>
#include <concepts>
#include <cstdint>
#include <optional>

namespace kwaque::storage {
// When no later start of its shard names a sealed segment: once a durable
// checkpoint whose cut is at least `cut()` and whose cutoff is at least
// `quiet()` has been told. `cut()` is the first checkpoint cut captured
// after the segment's sealed publication covered it, when the durable
// checkpoint, or the cut being published, may carry an entry of it; zero
// when no checkpoint can. `quiet()` is the WAL position above its last
// PREPARE, and none when nothing says where: such a mark is passed by no
// checkpoint of this process. Cuts are numbered above the floor its owner
// of segments hands each start, so marks compare across starts.
class restart_mark final {
public:
    restart_mark() noexcept = default;
    restart_mark(
      std::uint64_t cut, std::optional<local_wal_cursor> quiet) noexcept
      : cut_(cut) {
        if (quiet) {
            incarnation_ = quiet->incarnation();
            position_ = quiet->position();
        }
    }
    [[nodiscard]] std::uint64_t cut() const noexcept { return cut_; }
    [[nodiscard]] std::optional<local_wal_cursor> quiet() const noexcept {
        if (incarnation_.is_nil()) return std::nullopt;
        // A cursor made it: it makes one again.
        const auto made = local_wal_cursor::make(incarnation_, position_);
        return made ? std::optional{*made} : std::nullopt;
    }
    bool operator==(const restart_mark&) const noexcept = default;

private:
    std::uint64_t cut_{0};
    // Nil when no position is known.
    model::wal_incarnation_id incarnation_{};
    runtime::file_position position_{};
};

// What a checkpoint tells once it is durable: its cut and where its cutoff
// lies in the WAL.
struct checkpoint_mark final {
    std::uint64_t cut;
    local_wal_cursor cutoff;
    // Whether no start after it names the segment `mark` is of: both of its
    // positions have passed the mark's. `owner` is the WAL's.
    [[nodiscard]] bool passes(
      const restart_mark& mark,
      const local_store_context& owner) const noexcept {
        const auto quiet = mark.quiet();
        if (cut < mark.cut() || !quiet) return false;
        const auto order = cutoff.compare(owner, *quiet, owner);
        return order && *order != std::strong_ordering::less;
    }
};

struct segment_seal_outcome {
    runtime::first_failure failure;
    // Present together only after durable sealed-pointer publication. These
    // are segment installation facts, not a combined local append result.
    std::optional<local_footer_reference> boundary;
    std::optional<local_root_reference> retry;
    std::optional<segment_immutable_expectation> extent;
    // The index root the sealed publication names. Absent when the seal was
    // given no index, the extent is empty, or the index could not be
    // published: the segment is sealed all the same and is indexed later.
    std::optional<local_root_reference> index;
    // With the extent: the times its sealed root carries, all zero for an
    // extent with no block.
    std::optional<boundary_times> times;
    // The content leaf of the sealed extent's batches, from whoever saw
    // them: the append owner as each was published durable, or the walk
    // that verified the extent for a seal of a segment no live writer
    // sealed. None when this seal saw none of them, as a seal that found
    // the segment already sealed.
    std::optional<segment_content_leaf> leaf;
};
struct segment_seal_progress final {
    bool data_synced{false}, root_written{false}, root_synced{false};
    std::optional<verified_extent> extent;
    // Reconciliation candidates, including after uncertain effects. Merely
    // retaining these identities is not successful installation evidence.
    std::optional<local_footer_reference> boundary_candidate;
    std::optional<local_root_reference> retry_candidate;
    local_publication_outcome retry, pointer;
    // Why the seal published no index although it was given one.
    runtime::first_failure index;
};

// A seal given this publishes no index.
struct segment_no_index final {};
// Anything else a seal is given as its index source is asked once, after the
// sealed root is durable and before the sealed publication:
//
//   publish(files, ownership, spec, shard, context, budget, limits, work)
//     -> future<runtime::result<local_root_reference>>
//
// with the sealed coverage and extent digest as the context. It publishes one
// immutable index bundle and returns its root, which the seal then names in
// its one publication. An index is derived: a refusal, a failure or an
// exception here is recorded and never fails the seal, and what a source
// leaves behind unnamed is an object nothing references.
//
// A recovered segment was not written by this process, so nothing reported
// its blocks. A source that also has
//
//   block(const complete_block_descriptor&) noexcept
//
// is given every block of the walk that verifies the extent before a
// recovered seal, in file order, so the extent is read once for both. A walk
// that fails has still offered the blocks before its failure, so a source is
// good for one attempt.
//
// What a source refers to is borrowed until the seal is joined, which the
// segment's close does even when the seal's caller stopped waiting.
template<typename Index>
inline constexpr bool segment_seal_indexes
  = !std::same_as<Index, segment_no_index>;

namespace detail {
// The source owns an immutable, already charged, finite summary.
// read(first,count,work) returns exactly that slice in a bounded vector, whose
// transient allocation is funded by this working budget. Replaying a slice
// must return identical facts. No history is retained by the page adapter;
// The bundle verifier checks the second pass against the exact PageRefs.
template<typename Source>
struct segment_retry_pages final {
    Source* source;
    footer_expectation location;
    std::uint32_t total, capacity;
    local_store_io_limits limits;
    byte_count retained_refs;
    std::uint32_t first{0}, ordinal{0};
    // The identities the page encoded last begins and ends with.
    std::optional<model::batch_id> began, previous;
    std::optional<page_ref> last;

    seastar::future<runtime::result<std::optional<bytes::fragmented_buffer>>>
    next(codec::cooperative_work& work) {
        if (first == total) co_return std::optional<bytes::fragmented_buffer>{};
        const auto count = std::min(capacity, total - first);
        auto entries = co_await source->read(first, count, work);
        if (!entries) co_return runtime::failure(entries.error());
        if (entries->size() != count || entries->capacity() > capacity)
            co_return runtime::failure(path_error(errc::wrong_context));
        const byte_count requested{
          entries->capacity() * sizeof(completed_retry)};
        const auto served = limits.charge(requested);
        const auto used = served.checked_add(retained_refs);
        if (
          served < requested || !work.policy().validate_allocation(served)
          || !used || *used > limits.operation_bytes
          || *used > limits.metadata_bytes)
            co_return runtime::failure(path_error(errc::resource_exhausted));
        if (previous && !previous->canonical_less(entries->front().id()))
            co_return runtime::failure(path_error(errc::invalid_argument));
        auto page = co_await encode_retry_page(
          *entries,
          location,
          page_ordinal::make(ordinal).value(),
          first,
          work,
          limits.operation_bytes.checked_sub(*used).value(),
          limits.charge);
        if (!page) co_return runtime::failure(path_error(page.error().code()));
        began = entries->front().id();
        previous = entries->back().id();
        first += count;
        ++ordinal;
        last = page->reference;
        co_return std::optional<bytes::fragmented_buffer>{
          std::move(page->bytes)};
    }
};
} // namespace detail
} // namespace kwaque::storage
