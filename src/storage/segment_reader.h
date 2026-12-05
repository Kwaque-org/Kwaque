#pragma once

#include "src/base/allocation.h"
#include "src/base/units.h"
#include "src/bytes/fragmented_buffer.h"
#include "src/model/position.h"
#include "src/runtime/error.h"
#include "src/runtime/file_position.h"
#include "src/runtime/time.h"
#include "src/storage/page_cache.h"
#include "src/storage/segment_run.h"
#include "src/storage/sparse_index.h"
#include "src/storage/sparse_index_owner.h"
#include "src/storage/workload_budget.h"

#include <seastar/core/abort_source.hh>
#include <seastar/core/future.hh>
#include <seastar/util/noncopyable_function.hh>

#include <boost/intrusive/list.hpp>

#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <vector>

namespace kwaque::storage {

// How a reader finds the anchor at or before an offset, and whom it tells of
// an anchor its data did not bear out. Whatever these refer to outlives the
// session that is given them.
struct segment_read_index final {
    seastar::noncopyable_function<
      seastar::future<runtime::result<sparse_index_answer>>(
        model::range_logical_offset,
        seastar::abort_source&,
        sparse_index_place&,
        runtime::file_position)>
      locate;
    // The block where the anchor of an answer points is whole and is not
    // the block the anchor names.
    seastar::noncopyable_function<void(
      const sparse_index_answer&, runtime::operation_error) noexcept>
      report;
    // What `locate` would answer, when the index can say so from what is in
    // memory: nothing is waited for and nothing is read.
    seastar::noncopyable_function<std::optional<sparse_index_answer>(
      model::range_logical_offset,
      const sparse_index_place&,
      runtime::file_position) noexcept>
      peek;
};
// The lookups of a sealed segment's index, through its owner.
template<typename Index>
[[nodiscard]] segment_read_index sealed_read_index(Index& index) {
    return segment_read_index{
      [&index](
        model::range_logical_offset target,
        seastar::abort_source& caller,
        sparse_index_place& at,
        runtime::file_position) { return index.locate(target, caller, &at); },
      [&index](
        const sparse_index_answer& given,
        runtime::operation_error why) noexcept { index.report(given, why); },
      [&index](
        model::range_logical_offset target,
        const sparse_index_place& at,
        runtime::file_position) noexcept { return index.peek(target, &at); }};
}
// The lookups of a segment that is still appended to, in the index its
// writer feeds: the anchors that may be read when the lookup is made.
[[nodiscard]] segment_read_index
active_read_index(const active_sparse_index& index);

// How far a session reads. Each read takes them as they are when it begins
// and keeps to them; extend() widens what the reads after it take.
struct segment_read_bounds final {
    // In the segment's file: where what is durable in at least one place
    // ended when the bound was given, or the end of a sealed extent.
    runtime::file_position durable;
    // Where a sealed segment's records end. Nothing for a segment that is
    // still appended to.
    std::optional<model::range_logical_end> sealed;
    // Nothing at or past this offset is returned: what its caller may see.
    model::range_logical_end visible;
    // The supplied end was already cut to what this copy holds: a read that
    // reaches it says that this copy is short of what its caller may see.
    bool short_of_visibility{false};
};

// The most runs a session asks for ahead of the one it reads.
inline constexpr std::uint32_t maximum_read_ahead = 4;

struct segment_reader_config final {
    // Whether what this session reads from the device is kept by the cache.
    bool fill{true};
    // The readers its owner says are still behind this one: a run this
    // session loads is kept for that many reads.
    std::uint32_t behind{0};
    // How many runs past the one it reads the session asks for, once it has
    // read two in a row: none, or up to maximum_read_ahead.
    std::uint32_t read_ahead{maximum_read_ahead};
    // The session begins one run ahead and looks one further, up to
    // `read_ahead`, each time it had to wait for a run in a row. Otherwise it
    // looks `read_ahead` runs ahead from the start.
    bool read_ahead_grows{true};
    // The most bytes asked for ahead of the run being read.
    byte_count read_ahead_bytes{128_KiB};
    // What one read's output may hold beside the bytes it shares.
    byte_count output_bytes{64_KiB};
    // The most bytes of runs that one read's batches keep in the cache.
    byte_count held_bytes{1_MiB};
};

// One batch, whole: the bytes of its encoded form as they were written, and
// the broker time its block was stamped with, which never decreases along a
// range's batches. `held` keeps those bytes for as long as the batch lives.
struct segment_read_batch final {
    model::range_logical_span logical;
    model::segment_relative_span physical;
    runtime::wall_time append_time;
    bytes::fragmented_buffer bytes;
    cache_hold<segment_run> held;
    std::optional<workload_reservation> charged{};
};

// The most batches one read returns.
inline constexpr std::uint32_t maximum_read_batches = 1024;
static_assert(
  std::size_t{maximum_read_batches} * sizeof(segment_read_batch)
  <= maximum_contiguous_allocation_bytes - 64);

// Where a read begins, and where the one after it goes on: an offset, and,
// when the read that handed it back knew, where in the file the block that
// follows the last batch returned begins.
struct segment_read_position final {
    model::range_logical_end offset;
    std::optional<runtime::file_position> block;
    bool operator==(const segment_read_position&) const noexcept = default;
};

struct segment_read_request final {
    segment_read_position from;
    // The most encoded bytes of batches to return.
    byte_count limit;
    // The first batch is returned whatever the limit. Without this, a first
    // batch over the limit is not returned.
    bool at_least_one{true};
};

// Why a read returned what it did and no more.
enum class segment_read_stop : std::uint8_t {
    // The read's limits were reached, or its reader's budget had no more
    // to give. Never the end of anything.
    limit,
    // The next offset is not one the session's caller may see yet.
    not_yet_visible,
    // The end of a sealed segment: nothing follows in this segment, ever.
    end_of_segment,
    below_start,
    // This copy holds less than the session's caller may see. A report about
    // this copy, never a lower end of what is visible.
    short_of_visibility,
    cancelled,
    // The read could not go on: `error` says why.
    failed,
};

struct segment_read final {
    // In order, each whole. The first is the batch that holds the offset
    // asked for, or the next one when no batch holds it; its span says which.
    std::vector<segment_read_batch> batches;
    // Where the next read goes on: after the last batch returned, or where
    // this read was asked to begin when none was.
    segment_read_position next;
    segment_read_stop stop{segment_read_stop::failed};
    byte_count bytes;
    // The limit, and nothing returned: the encoded size of the batch that
    // did not fit, for a caller that asks again.
    byte_count wanted;
    std::optional<runtime::operation_error> error;
    // What the read's reader is charged for it. Every batch shares it, so the
    // charge lasts as long as any of them does.
    std::optional<workload_reservation> held;
};

namespace detail {
struct segment_session_link {
    boost::intrusive::list_member_hook<> listed;
};
} // namespace detail

// The sessions open on one segment, for whoever owns the segment. It is
// destroyed empty: revoke() empties it.
class segment_sessions final {
public:
    segment_sessions() noexcept = default;
    segment_sessions(const segment_sessions&) = delete;
    segment_sessions& operator=(const segment_sessions&) = delete;
    ~segment_sessions();

    [[nodiscard]] std::size_t size() const noexcept { return open_.size(); }
    // Sessions in the list that are in use: in a read, or opened and not
    // yet asked for one.
    [[nodiscard]] std::size_t in_use() const noexcept {
        return reading_ + fresh_;
    }
    // `idle` is told, with `context`, each time the last session in use in
    // the list stops being so, and each time a session in the list is
    // destroyed. It must not throw: it may wake a waiter and do nothing more.
    void watch(void (*idle)(void*) noexcept, void* context) noexcept {
        idle_ = idle;
        idle_context_ = context;
    }

    // The segment was sealed at `end` in its file, where its records end at
    // `records`. From here on every session in the list reads through its
    // own share of `sealed` and looks up in what `lookups` gives it, so the
    // writer and its index may go; a read in flight takes them where it next
    // needs them. A session that cannot be given a share is revoked instead.
    void move(
      const segment_data_source& sealed,
      const seastar::noncopyable_function<segment_read_index()>& lookups,
      runtime::file_position end,
      model::range_logical_end records) noexcept;

    // The segment's readers are ended, for its close and before it is
    // removed. A read in flight ends where it stands, with the batches it
    // has. A revoked session's next read fails with closed.
    void revoke() noexcept;

private:
    friend class segment_reader;
    using link = detail::segment_session_link;
    boost::intrusive::list<
      link,
      boost::intrusive::
        member_hook<link, boost::intrusive::list_member_hook<>, &link::listed>>
      open_;
    std::size_t reading_{0}, fresh_{0};
    void (*idle_)(void*) noexcept {nullptr};
    void* idle_context_{nullptr};
};

// One reader's session on one segment: it reads whole batches forward from
// an offset. A block where an anchor points that is whole and is not the
// block the anchor names is reported to the index, once, and looked for
// again; a block there that does not read as one is the data's damage and
// that read's failure.
//
// What a read returns is charged to the session's budget. The session is
// move-only. What it was opened with outlives it, and a read in flight ends
// before it is destroyed. What a read returned outlives the session; the
// budget it is charged to outlives what was returned.
class segment_reader final {
public:
    // `held`, for a segment still appended to, reads what is durable in at
    // least one place and not in its file yet.
    [[nodiscard]] static runtime::result<segment_reader> open(
      segment_runs& runs,
      segment_data_source source,
      segment_read_bounds bounds,
      segment_read_index index,
      workload_budget& budget,
      segment_reader_config config = {},
      segment_sessions* among = nullptr,
      segment_read_held held = {});
    segment_reader(segment_reader&&) noexcept;
    segment_reader& operator=(segment_reader&&) noexcept = delete;
    segment_reader(const segment_reader&) = delete;
    segment_reader& operator=(const segment_reader&) = delete;
    ~segment_reader();

    [[nodiscard]] const segment_read_bounds& bounds() const& noexcept;
    const segment_read_bounds& bounds() const&& = delete;
    // Its segment's owner ended it: every read from here on fails with closed.
    [[nodiscard]] bool revoked() const noexcept;

    // The bounds the reads after this take, which a read in flight does not.
    // What its caller may see becomes `visible`, which never moves back.
    // Refused with invalid_argument, and nothing changed, for a `visible`
    // below the session's, and for a session whose bound was cut to what its
    // copy holds; with closed for one that was revoked. Nothing is allocated.
    [[nodiscard]] runtime::result<void>
    extend(model::range_logical_end visible) noexcept;

    // Batches from the one a reader that wants the request's offset is
    // given, in order, while they lie below the session's bounds and fit
    // the request's limit. `caller` ends this read alone. One read at a time.
    [[nodiscard]] seastar::future<segment_read>
    read(segment_read_request request, seastar::abort_source& caller);
    // The same from an offset alone, the first batch returned whatever the
    // limit.
    [[nodiscard]] seastar::future<segment_read> read(
      model::range_logical_offset target,
      byte_count limit,
      seastar::abort_source& caller) {
        return read(
          segment_read_request{{target.as_end(), std::nullopt}, limit, true},
          caller);
    }

private:
    friend class segment_sessions;
    struct state;
    explicit segment_reader(std::unique_ptr<state> made) noexcept;
    std::unique_ptr<state> state_;
};

} // namespace kwaque::storage
