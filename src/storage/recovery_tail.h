#pragma once

#include "src/base/allocation.h"
#include "src/base/units.h"
#include "src/bytes/fragmented_buffer_builder.h"
#include "src/storage/local_metadata.h"
#include "src/storage/recovery_cases.h"
#include "src/storage/segment_scan.h"
#include "src/storage/table_view.h"
#include "src/storage/wal_scan.h"

#include <seastar/core/chunked_fifo.hh>
#include <seastar/core/chunked_vector.hh>
#include <seastar/core/coroutine.hh>

#include <algorithm>
#include <array>
#include <cstdint>
#include <exception>
#include <memory>
#include <new>
#include <optional>
#include <span>
#include <utility>
#include <variant>

namespace kwaque::storage {

namespace detail {
// Takes `bytes` more of `budget` into `held`.
[[nodiscard]] runtime::result<void> hold_more(
  std::optional<workload_reservation>& held,
  workload_budget& budget,
  byte_count bytes);

// A list kept in chunks of `Chunk` items, each charged to a budget the first
// time the list needs that many. Seastar's chunked_fifo keeps no freed chunk,
// so what it holds never exceeds what was charged.
template<typename T, std::size_t Chunk>
class recovery_list final {
public:
    [[nodiscard]] runtime::result<void> push(
      T value,
      workload_budget& budget,
      std::optional<workload_reservation>& held) {
        if (items_.size() / Chunk + 1 > charged_) {
            auto price = budget.allocation_charge(byte_count{chunk_bytes});
            if (!price) return runtime::failure(price.error());
            if (auto taken = hold_more(held, budget, *price); !taken)
                return taken;
            ++charged_;
        }
        try {
            items_.push_back(std::move(value));
        } catch (const std::bad_alloc&) {
            return runtime::failure(path_error(errc::resource_exhausted));
        }
        return {};
    }
    void clear() noexcept { items_.clear(); }
    [[nodiscard]] T& back() noexcept { return items_.back(); }
    [[nodiscard]] const T& back() const noexcept { return items_.back(); }
    [[nodiscard]] bool empty() const noexcept { return items_.empty(); }
    [[nodiscard]] std::size_t size() const noexcept { return items_.size(); }
    [[nodiscard]] auto begin() noexcept { return items_.begin(); }
    [[nodiscard]] auto end() noexcept { return items_.end(); }
    [[nodiscard]] auto begin() const noexcept { return items_.begin(); }
    [[nodiscard]] auto end() const noexcept { return items_.end(); }

private:
    // A chunk's items, its link and its bounds.
    static constexpr std::size_t chunk_bytes = Chunk * sizeof(T) + sizeof(void*)
                                               + 2 * sizeof(unsigned);
    // Within one charge under either charge model.
    static_assert(chunk_bytes <= maximum_contiguous_allocation_bytes / 2);

    seastar::chunked_fifo<T, Chunk> items_;
    std::size_t charged_{0};
};
inline constexpr std::size_t recovery_list_chunk = 64;
// The most a restart's walk joins into one write before it writes them:
// objects that lie back to back, a segment's runs among them, are written
// together, so one of many small runs takes a few writes, not one each.
inline constexpr std::uint64_t recovery_write_bytes = 1_MiB;
// The kept PREPAREs a tail pass holds before it serves the tails that have
// some among them (recovery_merge_limits::tail_window).
inline constexpr std::uint64_t recovery_tail_window = 16_MiB;
// The fragments a tail pass copies a kept PREPARE's child into: the largest
// a charge of one allocation covers under either charge model, which adds up
// to the allocation overhead before it rounds up.
inline constexpr std::uint64_t recovery_held_fragment
  = maximum_contiguous_allocation_bytes - maximum_allocation_overhead_bytes;
} // namespace detail

// Whether a restart walk writes to the segment files it walks. A proving
// walk only reads; a start's own walks write again what they verify that
// the WAL holds, and what they fill from it.
enum class recovery_writes : std::uint8_t { none, rewrite };

// A PREPARE whose slot lies after its segment's recovered boundary: where it
// lies in the WAL, which the passes after the merge read again, its place in
// WAL order, and its slot.
struct recovery_tail_prepare final {
    local_wal_cursor begin, end;
    // Its place in WAL order.
    std::uint64_t order{0};
    runtime::file_position slot;

    [[nodiscard]] runtime::file_position position() const noexcept {
        return slot;
    }
};

// A segment's PREPAREs after its newest verified footer, in WAL order, which
// is file order within a segment: the first and the last, how many lie from
// one to the other, and the child length of the last, which sizes the write a
// walk over them holds. Nothing of the others is kept: the passes after the
// merge read them again from the WAL (detail::run_recovery_tail_pass()), so
// what a tail keeps grows with no PREPARE.
struct recovery_tail_span final {
    recovery_tail_prepare first, last;
    std::uint64_t count{1};
    byte_count last_child;
};
// A segment's state keeps one, and so does every tail a start hands its
// publications: a change here changes what every target costs.
static_assert(sizeof(recovery_tail_span) == 144);
// Adds `value` after the PREPAREs `span` holds, as its first when it holds
// none.
inline void extend_tail(
  std::optional<recovery_tail_span>& span,
  const recovery_tail_prepare& value) noexcept {
    if (!span) {
        span.emplace(recovery_tail_span{value, value, 1, {}});
        return;
    }
    span->last = value;
    ++span->count;
}

// A WAL file such a PREPARE may lie in: what decoding it again needs.
struct recovery_tail_file final {
    model::wal_incarnation_id incarnation;
    storage_alignment alignment;
    replay_profile profile;
    runtime::file_position data_start;
};

// One segment whose slots after its recovered boundary restart writes from
// the WAL before it publishes: those it fills as far as it can, and those it
// found intact that a PREPARE names, which it writes again.
struct recovery_tail final {
    // Its index among the merge's targets.
    std::size_t target{0};
    segment_history_context history;
    device_store_id device;
    // Where its walks begin: the recovered boundary, else the pin, else the
    // data start. And the furthest its objects may lie.
    std::optional<local_footer_reference> resume;
    runtime::file_position bound;
    // What the segment's file and the WAL prove certified.
    runtime::file_position proven_end;
    // Every PREPARE naming a slot after the recovered boundary.
    recovery_tail_span span;
    // What the proving pass found: the boundary restart publishes, the
    // blocks and footers it fills, and the slots it found intact that it
    // writes again.
    std::optional<segment_scan_boundary> boundary;
    std::uint32_t blocks{0}, footers{0}, rewritten{0};
};

// A segment whose runs the merge could not write again: restart publishes
// it no more than it would one whose own write failed.
struct recovery_write_failure final {
    std::size_t target{0};
    runtime::operation_error failure;
};

// The tails one merge found, for the passes after it, and the WAL files their
// PREPAREs may lie in, charged to the merge's budget as they grow.
struct recovery_tails final {
    std::optional<workload_reservation> held;
    detail::recovery_list<recovery_tail, detail::recovery_list_chunk> segments;
    detail::recovery_list<recovery_tail_file, detail::recovery_list_chunk>
      files;
    detail::recovery_list<recovery_write_failure, detail::recovery_list_chunk>
      failures;
    // The target whose walk failed the merge with an operation of its own on
    // its segment's file, not a read of the WAL: a failure of the device
    // that file is on.
    std::optional<std::size_t> walk_failure;
    // The control the merge scanned the WAL under, which names the chain a
    // tail's span is read again from.
    std::optional<local_shard_control> control;
    // What the passes read with, the most one of their writes joins, and the
    // kept PREPAREs a pass holds before it serves the tails among them.
    wal_scan_limits wal{};
    segment_scan_limits segment{};
    byte_count write_bytes{detail::recovery_write_bytes};
    byte_count window{detail::recovery_tail_window};

    [[nodiscard]] const recovery_tail_file*
    file(model::wal_incarnation_id incarnation) const noexcept {
        for (const auto& value : files)
            if (value.incarnation == incarnation) return &value;
        return nullptr;
    }
    [[nodiscard]] const recovery_tail* find(std::size_t target) const noexcept {
        for (const auto& value : segments)
            if (value.target == target) return &value;
        return nullptr;
    }
    [[nodiscard]] const runtime::operation_error*
    failure(std::size_t target) const noexcept {
        for (const auto& value : failures)
            if (value.target == target) return &value.failure;
        return nullptr;
    }
};

namespace detail {
// The write one recovery walk holds: what it may write from where its
// writing begins, `extent` bytes, rounded up to a power of two, within
// `limit` and at least one unit. A walk never holds more than it may
// write, so a walk over a short extent reserves for that extent, not for
// the limit. An extent taken too small only splits the walk's writes into
// more pieces: what each write holds is still every byte verified and in
// place.
[[nodiscard]] byte_count recovery_write_size(
  storage_alignment alignment, byte_count limit, std::uint64_t extent) noexcept;

// Writes `data` at `at` through `file`, all of it, or fails.
[[nodiscard]] seastar::future<runtime::result<void>> write_whole(
  runtime::file& file,
  runtime::file_position at,
  bytes::fragmented_buffer data);
// What `file` holds from `at`, as many bytes as it has up to `length`.
[[nodiscard]] seastar::future<runtime::result<bytes::fragmented_buffer>>
read_surviving(
  runtime::file& file, runtime::file_position at, byte_count length);

// What one recovery walk holds to write: the merge's of the runs it finds
// intact whose every block a PREPARE names, the tail walk's of what it fills
// and finds after the recovered boundary, and a recovered seal's of what it
// fills and finds below its end. One write is assembled, from a boundary, of
// bytes the walk has just verified or surviving bytes of the units they
// occupy, copied in so that nothing of a scanner's read windows or of a
// filled object outlives the walk's next call. It holds at most
// `write_bytes`, and everything it may take is reserved when the walk
// opens, at its most: `write_bytes` of fragments of the largest chargeable
// power of two up to 128 KiB, two lists of them (the write's, and the share
// of what it owes), a share control for each, one unit of surviving bytes
// read, and what the caller's write path may stage for one write of that
// many bytes. So what a walk holds grows with neither the PREPAREs nor the
// runs. A segment writer writes a run of WAL-placed groups as one write
// closed by its own footer, at most its owner's held_run_bytes and one
// portion more (local_append.h), and a portion may be larger than
// `write_bytes`; a walk holds no more of a run than `write_bytes` all the
// same: what it assembles is written once it holds exactly that many bytes,
// owed or not, each of them filled from its PREPARE, found identical to the
// PREPARE that names its slot, a verified footer, or surviving bytes of a
// unit such an object occupies, at its own position. What is owed is
// written whatever follows: a filled object at once, found bytes once a
// footer closes their run. At settle, what nothing closed is let go. A walk
// suspended between objects writes what it assembled through its last whole
// unit, owed or not, as a whole write goes out, and keeps nothing: it
// resumes at that unit and copies what survives of it (suspend()).
//
// write(position, bytes) and read(position, length), passed to the calls
// that may write or copy, return future<result<void>> and
// future<result<bytes::fragmented_buffer>>: read returns the bytes the file
// holds there, as many as it has up to `length`.
class recovery_run_writer final {
public:
    // The runtime's staging for one write of `write_bytes` through `file`,
    // once its staging is bounded, while the file is idle and before
    // anything reads it, as a segment writer's writable handle bounds its
    // own.
    [[nodiscard]] static runtime::result<byte_count> file_staging(
      workload_budget& budget,
      runtime::file& file,
      storage_alignment alignment,
      byte_count write_bytes);
    [[nodiscard]] static runtime::result<recovery_run_writer> make(
      workload_budget& budget,
      storage_alignment alignment,
      byte_count write_bytes,
      byte_count staging);
    recovery_run_writer(recovery_run_writer&&) noexcept = default;
    recovery_run_writer& operator=(recovery_run_writer&&) noexcept = default;
    recovery_run_writer(const recovery_run_writer&) = delete;
    recovery_run_writer& operator=(const recovery_run_writer&) = delete;
    ~recovery_run_writer() = default;

    // What it holds of its budget, and the staging of one of its writes it
    // was priced with, which that holds.
    [[nodiscard]] const workload_reservation& held() const noexcept {
        return held_;
    }
    [[nodiscard]] byte_count staging() const noexcept { return staging_; }
    // Where the write being assembled begins, every byte before it of the
    // runs it holds having been written; and where its next byte lies.
    // Nothing when no write is being assembled.
    [[nodiscard]] std::optional<runtime::file_position> first() const noexcept {
        return begin_;
    }
    [[nodiscard]] std::optional<runtime::file_position> next() const noexcept {
        if (!begin_) return std::nullopt;
        return runtime::file_position{end_};
    }
    // Starts a write at `at`, a boundary, unless one being assembled ends
    // there, which goes on.
    [[nodiscard]] runtime::result<void> start(runtime::file_position at);
    // Appends a copy of `object`, which lies at `at`, from the next byte
    // assembled on: what lies before it was assembled or written already.
    template<typename Write>
    [[nodiscard]] seastar::future<runtime::result<void>> add(
      Write& write,
      runtime::file_position at,
      const bytes::fragmented_buffer& object) {
        if (!begin_ || at.value() > end_)
            co_return runtime::failure(path_error(errc::invariant_violation));
        // What of the object was assembled or written before.
        auto skip = end_ - at.value();
        for (const auto fragment : object) {
            std::span<const char> left{fragment.data(), fragment.size()};
            const auto passed = std::min<std::uint64_t>(skip, left.size());
            left = left.subspan(static_cast<std::size_t>(passed));
            skip -= passed;
            if (auto added = co_await append(write, left); !added)
                co_return added;
        }
        if (skip != 0)
            co_return runtime::failure(path_error(errc::invariant_violation));
        co_return runtime::result<void>{};
    }
    // Appends what the file holds from the next byte assembled to `to`, a
    // position in that byte's unit or its end, then zeros past the file's
    // end: what survives of the objects there.
    template<typename Write, typename Read>
    [[nodiscard]] seastar::future<runtime::result<void>>
    copy(Write& write, Read& read, runtime::file_position to) {
        if (!begin_)
            co_return runtime::failure(path_error(errc::invariant_violation));
        if (end_ >= to.value()) co_return runtime::result<void>{};
        if (to.value() - end_ > unit_)
            co_return runtime::failure(path_error(errc::invariant_violation));
        {
            auto found = co_await read(
              runtime::file_position{end_}, byte_count{to.value() - end_});
            if (!found) co_return runtime::failure(found.error());
            if (found->size().value() > to.value() - end_)
                co_return runtime::failure(
                  path_error(errc::invariant_violation));
            if (
              auto added = co_await add(
                write, runtime::file_position{end_}, *found);
              !added)
                co_return added;
        }
        static constexpr std::array<char, 4096> zeros{};
        while (end_ < to.value()) {
            const auto take = std::min<std::uint64_t>(
              to.value() - end_, zeros.size());
            if (
              auto added = co_await append(
                write,
                std::span<const char>{
                  zeros.data(), static_cast<std::size_t>(take)});
              !added)
                co_return added;
        }
        co_return runtime::result<void>{};
    }
    // Everything assembled is owed: a filled object, or a verified footer
    // closing a run, ends it.
    void owe() noexcept { owed_ = end_; }
    // Adds a copy of `object`, which lies at `at`, after the surviving bytes
    // between it and what was assembled last, and owes it with `owed`: a
    // filled object, or a footer closing a run of found ones, is written
    // whatever follows; a found block is owed only once a footer closes its
    // run. An object that follows on from the write being assembled joins
    // it, even where it begins on a boundary, as a run's first block does
    // after the footer that ends the run before it; one that lies past the
    // write's last unit settles it first and begins the next write at its
    // own unit. So objects back to back join one write, written once it
    // holds `write_bytes`, and what of a write follows the last object owed
    // is let go at settle, once nothing can close it.
    template<typename Write, typename Read>
    [[nodiscard]] seastar::future<runtime::result<void>> place(
      Write& write,
      Read& read,
      runtime::file_position at,
      const bytes::fragmented_buffer& object,
      bool owed) {
        if (const auto assembled = next(); assembled && at != *assembled) {
            const auto through = (assembled->value() + unit_ - 1) / unit_
                                 * unit_;
            if (through <= at.value())
                if (auto settled = co_await settle(write, read); !settled)
                    co_return settled;
        }
        if (!begin_)
            if (
              auto started = start(
                runtime::file_position{at.value() - at.value() % unit_});
              !started)
                co_return started;
        if (auto copied = co_await copy(write, read, at); !copied)
            co_return copied;
        if (auto added = co_await add(write, at, object); !added)
            co_return added;
        if (owed) owe();
        co_return runtime::result<void>{};
    }
    // Writes what is owed, through the unit that ends it, with the bytes
    // that survive in that unit, and lets go of the rest.
    template<typename Write, typename Read>
    [[nodiscard]] seastar::future<runtime::result<void>>
    settle(Write& write, Read& read) {
        if (!begin_) co_return runtime::result<void>{};
        if (owed_ <= begin_->value()) {
            drop();
            co_return runtime::result<void>{};
        }
        const auto through = (owed_ + unit_ - 1) / unit_ * unit_;
        if (through > end_)
            if (
              auto copied = co_await copy(
                write, read, runtime::file_position{through});
              !copied) {
                drop();
                co_return copied;
            }
        // A whole write went out while the copy completed the unit.
        if (!begin_ || through <= begin_->value()) {
            drop();
            co_return runtime::result<void>{};
        }
        const auto from = *begin_;
        const auto length = through - from.value();
        auto shared = length == end_ - from.value()
                        ? bytes_.finish()
                        : bytes_.share(byte_count{}, byte_count{length});
        drop();
        if (!shared)
            co_return runtime::failure(path_error(errc::resource_exhausted));
        co_return co_await write(from, std::move(*shared));
    }
    // Suspends the walk before next(): writes what is assembled through the
    // last whole unit before it, owed or not, and what is owed through the
    // unit that ends it with the bytes that survive there, as settle()
    // does; keeps nothing. Every byte of those units is verified at its own
    // position, so it is written as a whole write is. Found bytes that are
    // not owed go no further than the last whole unit, so no unit the
    // object after next() may share is written for them. The walk resumes
    // at a boundary at or before next(), where start() and copy() take
    // again what the file holds of the unit's head.
    template<typename Write, typename Read>
    [[nodiscard]] seastar::future<runtime::result<void>>
    suspend(Write& write, Read& read) {
        if (begin_) owed_ = std::max(owed_, end_ / unit_ * unit_);
        co_return co_await settle(write, read);
    }
    // Lets go of everything assembled, owed or not.
    void drop() noexcept;

private:
    recovery_run_writer(
      workload_reservation held,
      std::uint64_t write_bytes,
      std::uint64_t fragment,
      std::uint64_t unit,
      byte_count staging) noexcept
      : held_(std::move(held))
      , write_bytes_(write_bytes)
      , fragment_(fragment)
      , unit_(unit)
      , staging_(staging) {}
    [[nodiscard]] runtime::result<void> fresh();
    // Appends `bytes` at the next byte, writing each whole write assembled.
    template<typename Write>
    seastar::future<runtime::result<void>>
    append(Write& write, std::span<const char> bytes) {
        while (!bytes.empty()) {
            const auto room = write_bytes_ - (end_ - begin_->value());
            const auto take = std::min<std::uint64_t>(room, bytes.size());
            if (
              auto appended = bytes_.append(
                bytes.first(static_cast<std::size_t>(take)));
              !appended)
                co_return runtime::failure(
                  path_error(errc::resource_exhausted));
            bytes = bytes.subspan(static_cast<std::size_t>(take));
            end_ += take;
            if (end_ - begin_->value() != write_bytes_) continue;
            // A whole write: every byte of it verified, at its own place.
            auto data = bytes_.finish();
            if (!data)
                co_return runtime::failure(
                  path_error(errc::resource_exhausted));
            const auto from = *begin_;
            begin_ = runtime::file_position{end_};
            owed_ = std::max(owed_, end_);
            if (auto made = fresh(); !made) co_return made;
            if (auto written = co_await write(from, std::move(*data)); !written)
                co_return written;
        }
        co_return runtime::result<void>{};
    }

    workload_reservation held_;
    std::uint64_t write_bytes_, fragment_, unit_;
    byte_count staging_;
    bytes::fragmented_buffer_builder bytes_;
    // The write's first byte, a boundary; where what it assembled ends; and
    // where what of it is owed ends.
    std::optional<runtime::file_position> begin_;
    std::uint64_t end_{0}, owed_{0};
};

// Failures that say a filled object cannot continue the verified layout, not
// that the walk could not run.
[[nodiscard]] bool recovered_layout_failure(errc) noexcept;

// Where a scanned object lies in its segment's file.
[[nodiscard]] inline runtime::file_position
scanned_begin(const segment_scanned_object& object) noexcept {
    return object.block ? object.block->descriptor().coverage().bytes().begin()
                        : object.footer->footer.position();
}
[[nodiscard]] inline runtime::file_position
scanned_end(const segment_scanned_object& object) noexcept {
    if (object.block)
        return object.block->descriptor().coverage().bytes().end();
    const auto& footer = object.footer->footer;
    return runtime::file_position{
      footer.position().value() + footer.bytes().value()};
}
// A recovery walk stopped at bytes its segment wrote, not at damage: an
// intact object of the segment that the verified prefix rejects. Another
// segment's intact object is a recycled file's earlier bytes, filled like
// zeros.
[[nodiscard]] inline bool
rejected_own_object(const segment_scan_report& report) noexcept {
    return report.intact && !report.stale;
}

// The digest of what compare_recovery_copies compares of a PREPARE whose copy
// is gone: its target's segment, position and physical begin, its batch's
// identity and binding, the stamps a block made from it carries, its child's
// length and the XXH3-128 identity of its exact child.
[[nodiscard]] codec::immutable_object_digest
recovery_identity_digest(const recovery_copy_identity& prepare) noexcept;
// Whether `block` is the copy the PREPARE that `identity` is the digest of
// (recovery_identity_digest()) names: equal digests, which only equal claims
// and identical children give. A mismatch reads that PREPARE again to name
// the field (compare_recovery_copies).
[[nodiscard]] seastar::future<runtime::result<bool>> recovery_identity_matches(
  codec::immutable_object_digest identity,
  const segment_block& block,
  codec::cooperative_work& work);
// How `block` differs from `prepare`, whose digest it did not match: a field
// compare_recovery_copies names. Equal claims and children have equal
// digests, so none is an invariant violation.
[[nodiscard]] runtime::result<recovery_copy_difference>
named_difference(const wal_prepare& prepare, const segment_block& block);

// How `block` differs from the PREPARE `entry` names, which the merge found
// at `entry` in a WAL file it met (`tails`): that PREPARE read again, under
// `target`'s placement, with one open of its file and one read of exactly
// its bytes, in the scan's windows so that no piece is larger than a decode
// admits as one allocation, and closed before this returns. The block's
// digest did not match the PREPARE's, so equal fields are an invariant
// violation (named_difference()). A PREPARE for another slot there means the
// WAL changed under recovery: corrupt_data.
template<runtime::file_system_backend Backend, local_directory_owner Owner>
seastar::future<runtime::result<recovery_copy_difference>> difference_from_wal(
  Backend& files,
  Owner& ownership,
  const local_device_spec& wal,
  std::uint32_t shard,
  const recovery_tails& tails,
  const recovery_tail_prepare& entry,
  const wal_target& target,
  const segment_block& block,
  workload_budget& budget,
  codec::cooperative_work& work) {
    const auto& limits = tails.wal;
    const auto incarnation = entry.begin.incarnation();
    const auto* link = tails.file(incarnation);
    if (
      !link || entry.end.incarnation() != incarnation
      || entry.end.position() <= entry.begin.position())
        co_return runtime::failure(path_error(errc::invariant_violation));
    auto working = budget.try_reserve(
      byte_count{
        limits.working_bytes.value() + limits.decode_metadata_bytes.value()});
    if (!working) co_return runtime::failure(working.error());
    const auto paths = local_paths::make(wal.root);
    if (!paths) co_return runtime::failure(paths.error());
    auto path = paths->wal(shard, incarnation);
    if (!path) co_return runtime::failure(path.error());
    auto handle = budget.try_reserve(limits.metadata.execution_bytes);
    if (!handle) co_return runtime::failure(handle.error());
    if (auto held = handle->try_acquire_handles(1); !held)
        co_return runtime::failure(held.error());
    if (auto valid = co_await ownership.validate(wal); !valid)
        co_return runtime::failure(valid.error());
    if (
      auto inspected = co_await inspect_local_path(
        files, wal.root, *path, runtime::file_kind::regular, work);
      !inspected)
        co_return runtime::failure(inspected.error());
    auto opened = co_await files.open(*path, {});
    if (!opened) co_return runtime::failure(opened.error());
    auto file = std::move(*opened);
    runtime::first_failure failed;
    std::optional<recovery_copy_difference> named;
    try {
        do {
            const byte_count length{
              entry.end.position().value() - entry.begin.position().value()};
            bytes::fragmented_buffer_builder joined{
              {.max_total_bytes = runtime::maximum_file_io_bytes}};
            const auto window = limits.reader.window_bytes.value();
            for (auto at = entry.begin.position().value();
                 at != entry.end.position().value();) {
                const auto piece = std::min(
                  window - at % window, entry.end.position().value() - at);
                auto read = co_await file.read(
                  runtime::file_position{at}, byte_count{piece});
                if (!read) {
                    failed.observe(read);
                    break;
                }
                auto part = std::move(*read).take_data();
                if (part.size().value() != piece) {
                    failed.observe(path_error(errc::truncated_data));
                    break;
                }
                if (!joined.append_buffer(std::move(part))) {
                    failed.observe(path_error(errc::resource_exhausted));
                    break;
                }
                at += piece;
            }
            if (failed.failed()) break;
            auto data = joined.finish();
            if (!data) {
                failed.observe(path_error(errc::resource_exhausted));
                break;
            }
            auto read = budget.try_reserve(data->retained_bytes());
            if (!read) {
                failed.observe(read);
                break;
            }
            bytes::fragmented_buffer_parser input{std::move(*data)};
            auto memory = codec::reserve_decode_input(
              input,
              work.policy(),
              {byte_count{length.value() + limits.working_bytes.value()},
               limits.decode_metadata_bytes,
               limits.metadata.charge},
              {},
              codec::input_boundary::complete);
            if (!memory) {
                failed.observe(path_error(memory.error().code()));
                break;
            }
            wal_resolution state{
              link->incarnation,
              link->alignment,
              link->profile,
              link->data_start,
              entry.begin.position()};
            auto known = [&target](const segment_context& claimed) {
                return seastar::make_ready_future<
                  runtime::result<std::optional<wal_target>>>(
                  claimed == target.segment ? std::optional{target}
                                            : std::optional<wal_target>{});
            };
            wal_prepare_resolver resolver{
              [&state, &known](const wal_prepare_claims& claims) {
                  return resolve_wal_prepare(state, known, claims);
              }};
            auto decoded = co_await decode_wal_prepare_resolved(
              input,
              resolver,
              *memory,
              work,
              {.origin = entry.begin.position().value()},
              codec::input_boundary::complete);
            if (state.failure) {
                failed.observe(*state.failure);
                break;
            }
            if (!decoded) {
                failed.observe(path_error(decoded.error().code()));
                break;
            }
            // The resolver took only the target's segment.
            if (decoded->value.target().position() != entry.slot) {
                failed.observe(path_error(errc::corrupt_data));
                break;
            }
            auto difference = named_difference(decoded->value, block);
            if (!difference) {
                failed.observe(difference);
                break;
            }
            named = *difference;
        } while (false);
    } catch (...) {
        failed.observe(std::current_exception());
    }
    // A close answers a failure it kept by throwing it.
    try {
        failed.observe(co_await file.close());
    } catch (...) {
        failed.observe(std::current_exception());
    }
    if (failed.failed()) {
        auto error = failed.outcome();
        co_return runtime::failure(error.error());
    }
    co_return *named;
}

// What one tail walk found, and wrote when it was given to write.
struct recovery_tail_outcome final {
    // The boundary restart publishes: the last footer the walk verified,
    // found intact or derived. Absent when there is none.
    std::optional<segment_scan_boundary> boundary;
    runtime::file_position content_end;
    std::uint64_t file_bytes{0};
    segment_scan_stop stop{segment_scan_stop::end};
    segment_scan_verdict verdict{segment_scan_verdict::clean};
    // Where the walk first met bytes it could not read.
    std::optional<runtime::file_position> first_damage;
    // Blocks made from PREPAREs and footers derived from the prefix.
    std::uint32_t blocks{0}, footers{0};
    // Slots filled below what the segment proves certified.
    std::uint32_t repaired{0};
    // Slots found intact that a PREPARE names, in runs a footer closes,
    // found or derived, whose every block a PREPARE names: written again
    // with writes.
    std::uint32_t rewritten{0};
};

// One slot a tail walk settles, or keeps waiting for a footer.
struct recovery_tail_slot final {
    runtime::file_position position;
    std::optional<local_wal_cursor> begin, end;
    std::uint64_t order{0};
    recovery_slot_evidence evidence;
    // A slot found intact that a PREPARE names, in a run a footer closes
    // whose every block a PREPARE names: written again with writes.
    bool rewrite{false};
};
// One region of its segment's file a tail walk settles.
struct recovery_tail_region final {
    runtime::file_position begin, end;
    bool certified{false}, filled{false};
};

// Where a tail walk stands between two serves of a pass, from which
// recovery_tail_walk::open() resumes it reading nothing again: its scanner's
// position while it reads on, or, once it stopped, only what that scanner
// reported, since a stopped walk reads nothing more; where the write it
// assembled had reached, whose unit's head a resumed walk copies from the
// file; and the walk's own fields.
struct recovery_tail_walk_state final {
    std::variant<segment_scan_report, segment_scan_position> scan;
    std::optional<runtime::file_position> assembled, region, last;
    recovery_tail_outcome outcome;
    std::uint32_t found{0};
    bool stopped{false}, filling{true}, last_block{false}, sourced{true};
};
// A pass keeps one for each tail it serves more than once: a change here
// changes what every tail costs a pass.
static_assert(sizeof(recovery_tail_walk_state) == 832);

// One segment's walk through its PREPAREs, in WAL order, which is file order
// within a segment: from its recovered boundary through those after it, to
// prove what can be filled, or to write it.
//
// Each slot holds its verified intact object, or, where the walk finds
// damage, zeros or the file's end, the block made from the PREPARE that names
// it. Where the walk stops after a block and the next PREPARE's slot lies
// further on, the run that block ends lost its closing footer, which the
// verified prefix encodes: it is derived there when it ends at or before
// that slot, and the walk goes on after it. After the last PREPARE the walk
// reads on through what survives, and a run it then stops after is closed
// the same way. A footer is derived only over blocks made from or found
// identical to PREPAREs since the last footer, never over a block no PREPARE
// names: that is a segment-placed group's, whose own footer only the writer
// wrote, and a PREPARE's block never directly follows one. A filled block
// must continue the verified prefix with no record missing. Nothing is
// filled over an intact object of the segment.
//
// The slots a footer covers, found intact or derived, are below the boundary
// restart publishes; a block found intact under a footer found intact is
// covered as before the first damage. The first slot the walk cannot fill
// ends what can be published: every PREPARE after it is a candidate and
// every block after it suffix. A slot that differs from, or lies across,
// what its PREPARE names is a conflict, after which nothing is filled either.
// Damage the walk fills, and the damage it ends at, are regions, certified
// below what the segment proves certified; certified bytes the boundary does
// not reach are proven corruption. The walk keeps no slot itself: one a
// footer may still cover is handed to its sink to wait (sink.wait()), until
// a footer covers every one waiting (sink.cover()) or the walk ends with
// them uncovered (sink.uncover()).
//
// With recovery_writes::rewrite, each filled object is written in place once
// the walk has verified it, in writes of whole units that copy the bytes
// around it as they survive: they are uncertified, so they are rewritten
// unchanged. Every intact block found identical to the PREPARE that names it
// is written again too, from its own verified bytes, which are what the
// PREPARE encodes: both copies agree in every claim and in the exact child,
// and a block is a function of those and the segment's layout. So is the
// footer found intact that closes a run of such blocks, whose units hold
// nothing but the run, as a footer derived over them would. A failed flush
// can leave found bytes readable and never durable, and on a stack that
// reports a failed write-back once a later flush that succeeds proves
// nothing of them: only a write of the walk's own makes the flush that
// follows cover them, and the WAL keeps its copy until that flush and the
// publication after it are durable. A block no PREPARE names is never
// written, nor a run it begins or interrupts, nor what found bytes of a run
// that nothing closes would leave inside a unit. The walk holds one write of
// at most the tails' write_bytes (recovery_run_writer), reserved when it
// opens, its staging bounded while the file is idle, and places every object
// through it (recovery_run_writer::place), as a recovered seal does: what it
// assembles goes out once it holds that many bytes, so it holds no more of a
// run than one write. A walk suspended between two PREPAREs to serve another
// writes what it assembled through its last whole unit, owed or not, as the
// merge's walks do (recovery_run_writer::suspend()), and its next open
// resumes from that state (recovery_tail_walk_state). The file is not
// flushed here.
template<runtime::file_system_backend Backend, local_directory_owner Owner>
class recovery_tail_walk final {
public:
    recovery_tail_walk(
      Backend& files,
      Owner& ownership,
      const local_device_spec& data,
      std::uint32_t shard,
      const recovery_tail& tail,
      recovery_writes writes,
      workload_budget& budget,
      segment_scan_limits limits,
      byte_count write_bytes,
      codec::cooperative_work& work) noexcept
      : files_(files)
      , ownership_(ownership)
      , data_(data)
      , shard_(shard)
      , tail_(tail)
      , writes_(writes)
      , budget_(budget)
      , limits_(limits)
      , write_bytes_(write_bytes.value())
      , work_(work) {}
    recovery_tail_walk(const recovery_tail_walk&) = delete;
    recovery_tail_walk& operator=(const recovery_tail_walk&) = delete;

    // Opens the walk at the tail's `resume`, or, given `resumed`, where a
    // suspension left it (suspend()), reading nothing again.
    seastar::future<runtime::result<void>>
    open(const recovery_tail_walk_state* resumed) {
        auto handle = budget_.try_reserve(limits_.metadata.execution_bytes);
        if (!handle) co_return runtime::failure(handle.error());
        handle_.emplace(std::move(*handle));
        auto opened = co_await open_local_segment_data(
          files_,
          ownership_,
          data_,
          shard_,
          tail_.history,
          *handle_,
          work_,
          writes_ == recovery_writes::rewrite
            ? runtime::file_access::read_write
            : runtime::file_access::read_only);
        if (!opened) co_return runtime::failure(opened.error());
        file_.emplace(std::move(*opened));
        // The one write the walk holds, its staging bounded while the file
        // is idle, before the scanner reads, and sized to what it may write:
        // from the unit holding the end of its `resume`, else the data
        // start, to the unit that ends its last PREPARE's block and the
        // largest footer after it (a block is its envelope's prefix, its
        // fixed part and its child; a footer pads to a boundary). The same
        // at each open.
        if (writes_ == recovery_writes::rewrite) {
            const auto unit = tail_.history.alignment.bytes().value();
            const auto resumes = tail_.resume ? footer_end(*tail_.resume)
                                              : tail_.history.data_start;
            std::uint64_t extent = 0;
            {
                const auto at = tail_.span.last.position();
                const auto from = resumes.value() / unit * unit;
                const auto end = at.value() + codec::envelope_prefix_bytes
                                 + segment_block_fixed_bytes.value()
                                 + tail_.span.last_child.value()
                                 + codec::envelope_prefix_bytes
                                 + durable_footer_fixed_bytes.value() + unit
                                 - 1;
                const auto to = (end + unit - 1) / unit * unit;
                extent = to > from ? to - from : 0;
            }
            const auto write_bytes = recovery_write_size(
              tail_.history.alignment, byte_count{write_bytes_}, extent);
            auto staging = recovery_run_writer::file_staging(
              budget_, *file_, tail_.history.alignment, write_bytes);
            if (!staging) co_return runtime::failure(staging.error());
            auto writer = recovery_run_writer::make(
              budget_, tail_.history.alignment, write_bytes, *staging);
            if (!writer) co_return runtime::failure(writer.error());
            run_.emplace(std::move(*writer));
        }
        if (resumed) {
            region_ = resumed->region;
            last_ = resumed->last;
            outcome_ = resumed->outcome;
            found_ = resumed->found;
            stopped_ = resumed->stopped;
            filling_ = resumed->filling;
            last_block_ = resumed->last_block;
            sourced_ = resumed->sourced;
            if (
              const auto* at = std::get_if<segment_scan_position>(
                &resumed->scan)) {
                auto made = co_await segment_scanner::make(
                  *file_, budget_, tail_.history, *at, limits_, work_);
                if (!made) co_return runtime::failure(made.error());
                scanner_ = std::move(*made);
            } else {
                ended_ = std::get<segment_scan_report>(resumed->scan);
            }
            // The write goes on from the unit its suspension wrote
            // through, with what the file holds of that unit's head.
            if (run_ && resumed->assembled) {
                const auto unit = tail_.history.alignment.bytes().value();
                const auto next = *resumed->assembled;
                if (
                  auto started = run_->start(
                    runtime::file_position{next.value() / unit * unit});
                  !started)
                    co_return runtime::failure(started.error());
                auto write = writes_to();
                auto read = reads_from();
                if (
                  auto copied = co_await run_->copy(write, read, next); !copied)
                    co_return runtime::failure(copied.error());
            }
            co_return runtime::result<void>{};
        }
        auto made = co_await segment_scanner::make(
          *file_,
          budget_,
          tail_.history,
          tail_.resume,
          limits_,
          work_,
          tail_.bound);
        if (!made) co_return runtime::failure(made.error());
        scanner_ = std::move(*made);
        // The merge verified this footer: anything else there now means the
        // bytes changed under recovery.
        if (scanner_->report().verdict == segment_scan_verdict::corrupt)
            co_return runtime::failure(path_error(errc::corrupt_data));
        outcome_.boundary = scanner_->report().boundary;
        co_return runtime::result<void>{};
    }

    // One tail PREPARE, `prepare` itself, in WAL order: taken to fill its
    // slot, else compared with the block found there.
    template<typename Sink>
    seastar::future<runtime::result<bool>> visit(
      const recovery_tail_prepare& entry, wal_prepare& prepare, Sink& sink) {
        const auto at = entry.position();
        if (last_ && at <= *last_)
            co_return runtime::failure(path_error(errc::invariant_violation));
        last_ = at;
        const auto settled = [&](bool placed) {
            recovery_slot_evidence evidence;
            evidence.prepare = true;
            evidence.ordered = true;
            evidence.placed = placed;
            return sink.slot(
              recovery_tail_slot{
                at, entry.begin, entry.end, entry.order, evidence});
        };
        for (;;) {
            // Everything before the slot.
            for (;;) {
                auto read = co_await read_object(sink);
                if (!read || !*read) co_return read;
                if (!current_ || scanned_begin(*current_) >= at) break;
                auto taken = co_await take(sink);
                if (!taken || !*taken) co_return taken;
            }
            if (current_) {
                if (scanned_begin(*current_) != at || !current_->block) {
                    // The slot lies inside the object before it, or a
                    // footer holds it.
                    filling_ = false;
                    co_return co_await settled(false);
                }
                // Borrowed from the scanner until its next call.
                const auto* found = current_->block;
                auto difference = compare_recovery_copies(prepare, *found);
                if (!difference)
                    co_return runtime::failure(
                      path_error(to_errc(difference.error())
                                   .value_or(errc::invariant_violation)));
                current_.reset();
                last_block_ = true;
                recovery_slot_evidence evidence;
                evidence.prepare = true;
                evidence.block = true;
                evidence.ordered = true;
                evidence.placed = true;
                evidence.difference = *difference;
                const recovery_tail_slot slot{
                  at, entry.begin, entry.end, entry.order, evidence};
                if (*difference != recovery_copy_difference::none)
                    filling_ = false;
                if (!filling_) co_return co_await sink.slot(slot);
                // Written again from its own verified bytes, unless a block
                // no PREPARE names began its run.
                if (sourced_)
                    if (
                      auto written = co_await place_found(
                        at,
                        found->bytes(),
                        found->descriptor().coverage().bytes().size(),
                        false);
                      !written)
                        co_return runtime::failure(written.error());
                ++found_;
                co_return co_await sink.wait(slot);
            }
            // The walk stopped before the slot or at it.
            const auto x = report().content_end;
            if (x > at) {
                filling_ = false;
                co_return co_await settled(false);
            }
            if (!filling_ || rejected_own_object(report())) {
                filling_ = false;
                co_return co_await settled(true);
            }
            if (x < at) {
                auto filled = co_await fill_footer(x, at);
                if (!filled) co_return runtime::failure(filled.error());
                if (!*filled) {
                    filling_ = false;
                    co_return co_await settled(true);
                }
                auto proceed = co_await commit(sink, false, true);
                if (!proceed || !*proceed) co_return proceed;
                // Read what lies at the slot now.
                continue;
            }
            if (!sourced_) {
                filling_ = false;
                co_return co_await settled(true);
            }
            auto filled = co_await fill_block(std::move(prepare));
            if (!filled) co_return runtime::failure(filled.error());
            if (!*filled) {
                filling_ = false;
                co_return co_await settled(true);
            }
            if (at < tail_.proven_end) ++outcome_.repaired;
            recovery_slot_evidence evidence;
            evidence.prepare = true;
            evidence.ordered = true;
            evidence.placed = true;
            co_return co_await sink.wait(
              recovery_tail_slot{
                at, entry.begin, entry.end, entry.order, evidence});
        }
    }

    // After the last PREPARE: reads on through what survives, closes a run
    // of blocks with the footer that ends it where the walk stops, and
    // settles every slot still waiting and the regions. Flushes the last
    // write.
    template<typename Sink>
    seastar::future<runtime::result<bool>> finish(Sink& sink) {
        for (;;) {
            for (;;) {
                auto read = co_await read_object(sink);
                if (!read || !*read) co_return read;
                if (!current_) break;
                auto taken = co_await take(sink);
                if (!taken || !*taken) co_return taken;
            }
            if (!filling_ || !last_block_ || rejected_own_object(report()))
                break;
            // The run the last PREPAREs filled lost its closing footer.
            auto filled = co_await fill_footer(
              report().content_end, tail_.bound);
            if (!filled) co_return runtime::failure(filled.error());
            if (!*filled) {
                filling_ = false;
                break;
            }
            auto proceed = co_await commit(sink, false, true);
            if (!proceed || !*proceed) co_return proceed;
        }
        if (auto settled = co_await settle_write(); !settled)
            co_return runtime::failure(settled.error());
        // What no footer covers was never certified.
        found_ = 0;
        if (auto proceed = co_await sink.uncover(); !proceed || !*proceed)
            co_return proceed;
        const auto& ended = report();
        outcome_.content_end = ended.content_end;
        outcome_.file_bytes = ended.file_bytes;
        outcome_.stop = ended.stop;
        outcome_.verdict = ended.verdict;
        const auto published = outcome_.boundary
                                 ? footer_end(outcome_.boundary->footer)
                                 : tail_.history.data_start;
        if (published < tail_.proven_end)
            outcome_.verdict = segment_scan_verdict::corrupt;
        if (region_ && *region_ < ended.content_end) {
            auto proceed = co_await sink.region(
              recovery_tail_region{
                *region_,
                ended.content_end,
                *region_ < tail_.proven_end,
                true});
            if (!proceed || !*proceed) co_return proceed;
        }
        region_.reset();
        if (ended.stop != segment_scan_stop::end) {
            const runtime::file_position end{
              std::max(ended.file_bytes, ended.content_end.value())};
            auto proceed = co_await sink.region(
              recovery_tail_region{
                ended.content_end,
                end,
                ended.content_end < tail_.proven_end,
                false});
            if (!proceed || !*proceed) co_return proceed;
        }
        co_return true;
    }

    // Suspends the walk between two PREPAREs, for another to be served:
    // where it resumes (recovery_tail_walk_state), and what its write
    // assembled written through its last whole unit, owed or not
    // (recovery_run_writer::suspend()). Then it is closed.
    seastar::future<runtime::result<recovery_tail_walk_state>> suspend() {
        recovery_tail_walk_state state;
        if (stopped_) {
            state.scan = report();
        } else {
            auto at = scanner_->position(
              current_ ? segment_scan_resume::returned
                       : segment_scan_resume::after);
            if (!at) co_return runtime::failure(at.error());
            state.scan = std::move(*at);
        }
        if (run_) {
            state.assembled = run_->next();
            auto write = writes_to();
            auto read = reads_from();
            if (
              auto suspended = co_await run_->suspend(write, read); !suspended)
                co_return runtime::failure(suspended.error());
        }
        state.region = region_;
        state.last = last_;
        state.outcome = outcome_;
        state.found = found_;
        state.stopped = stopped_;
        state.filling = filling_;
        state.last_block = last_block_;
        state.sourced = sourced_;
        co_return state;
    }

    seastar::future<runtime::result<void>> close() {
        runtime::first_failure failed;
        // A write not made belongs to a pass that did not finish.
        run_.reset();
        current_.reset();
        if (scanner_) {
            co_await scanner_->close();
            scanner_.reset();
        }
        if (file_) {
            try {
                failed.observe(co_await file_->close());
            } catch (...) {
                failed.observe(std::current_exception());
            }
            file_.reset();
        }
        handle_.reset();
        co_return failed.outcome();
    }

    [[nodiscard]] const recovery_tail_outcome& outcome() const noexcept {
        return outcome_;
    }

private:
    static runtime::file_position
    footer_end(const local_footer_reference& footer) noexcept {
        return runtime::file_position{
          footer.position().value() + footer.bytes().value()};
    }

    // What the scanner reports, or, once it stopped before a suspension,
    // what it reported then.
    [[nodiscard]] const segment_scan_report& report() const noexcept {
        return scanner_ ? scanner_->report() : *ended_;
    }

    // Makes the next object current, unless one is or the walk stopped. An
    // intact object after filled damage ends that region.
    template<typename Sink>
    seastar::future<runtime::result<bool>> read_object(Sink& sink) {
        if (current_ || stopped_) co_return true;
        auto next = co_await scanner_->next(work_);
        if (!next) co_return runtime::failure(next.error());
        if (!*next) {
            stopped_ = true;
            const auto at = scanner_->report().content_end;
            if (!outcome_.first_damage) outcome_.first_damage = at;
            if (!region_) region_ = at;
            co_return true;
        }
        current_ = **next;
        if (!region_) co_return true;
        const auto begin = *region_;
        region_.reset();
        co_return co_await sink.region(
          recovery_tail_region{
            begin, scanned_begin(*current_), begin < tail_.proven_end, true});
    }

    // Consumes the current object, which lies before the next slot: a block
    // no PREPARE names waits for a footer the writer wrote; a footer covers
    // every slot waiting, and closes their run, written again with them when
    // a PREPARE names every block in it. Once nothing more can be published,
    // blocks are suffix and footers cover nothing.
    template<typename Sink>
    seastar::future<runtime::result<bool>> take(Sink& sink) {
        const auto object = *current_;
        current_.reset();
        if (object.block) {
            last_block_ = true;
            sourced_ = false;
            // Its units are its own: what its run's found blocks left
            // unwritten stays so.
            if (auto settled = co_await settle_write(); !settled)
                co_return runtime::failure(settled.error());
            recovery_slot_evidence evidence;
            evidence.block = true;
            const recovery_tail_slot slot{
              scanned_begin(object), {}, {}, 0, evidence};
            if (!filling_) co_return co_await sink.slot(slot);
            co_return co_await sink.wait(slot);
        }
        const bool run = last_block_ && sourced_;
        last_block_ = false;
        if (!filling_) co_return true;
        if (run && writes_ == recovery_writes::rewrite) {
            if (!object.footer_bytes)
                co_return runtime::failure(
                  path_error(errc::invariant_violation));
            if (
              auto written = co_await place_found(
                object.footer->footer.position(),
                *object.footer_bytes,
                object.footer->footer.bytes(),
                true);
              !written)
                co_return runtime::failure(written.error());
        }
        co_return co_await commit(sink, true, run);
    }

    // The footer just verified covers every slot waiting: each lies below
    // the boundary restart publishes. One found intact covers the blocks
    // found intact under it as before the first damage. With `run`, a
    // PREPARE names every block it closes, and each found one among them is
    // written again.
    template<typename Sink>
    seastar::future<runtime::result<bool>>
    commit(Sink& sink, bool intact, bool run) {
        outcome_.boundary = report().boundary;
        sourced_ = true;
        if (run) outcome_.rewritten += found_;
        found_ = 0;
        co_return co_await sink.cover(intact, run);
    }

    // The block `prepare` names, at the slot where the walk stopped. False
    // when it does not continue the verified prefix there.
    seastar::future<runtime::result<bool>> fill_block(wal_prepare prepare) {
        const auto location = prepare.target();
        // The block the writer made from this PREPARE's group carried these.
        const auto stamps = prepare.stamps();
        auto child = std::move(prepare).release_batch();
        const auto info = child.info();
        const auto original = info.context.submitted();
        const auto cost = child.bytes().allocation_cost(
          limits_.metadata.charge);
        if (!cost) co_return runtime::failure(path_error(errc::out_of_range));
        const auto& history = tail_.history;
        auto encoded = co_await encode_segment_block(
          std::move(child),
          {location,
           history.data_start,
           {history.segment.topic(),
            history.segment.range(),
            original.id(),
            original.binding(),
            info.fingerprint},
           history.profile},
          {stamps.append_time, stamps.target_certified_end},
          work_,
          byte_count{
            cost->backing.value() + cost->descriptors.value()
            + cost->share_controls.value() + limits_.working_bytes.value()},
          limits_.metadata.charge);
        if (!encoded) {
            if (recovered_layout_failure(encoded.error().code()))
                co_return false;
            co_return runtime::failure(path_error(encoded.error().code()));
        }
        if (encoded->descriptor().coverage().bytes().end() > tail_.bound)
            co_return false;
        auto placed = co_await scanner_->substitute(std::move(*encoded), work_);
        if (!placed) {
            if (recovered_layout_failure(placed.error().code()))
                co_return false;
            co_return runtime::failure(placed.error());
        }
        const auto object = std::move(*placed).release_bytes();
        auto written = co_await place(location.position(), object);
        if (!written) co_return runtime::failure(written.error());
        ++outcome_.blocks;
        last_block_ = true;
        stopped_ = false;
        co_return true;
    }

    // The footer the verified prefix encodes at `at`, closing blocks that
    // all came from PREPAREs since the last footer, when it ends at or before
    // `limit`. False when it cannot be placed there.
    seastar::future<runtime::result<bool>>
    fill_footer(runtime::file_position at, runtime::file_position limit) {
        if (!last_block_ || !sourced_) co_return false;
        auto prefix = scanner_->prefix(work_);
        if (!prefix) co_return runtime::failure(prefix.error());
        auto encoded = co_await encode_durable_footer(
          *prefix,
          {tail_.history, at},
          work_,
          limits_.working_bytes,
          limits_.metadata.charge);
        if (!encoded) {
            if (recovered_layout_failure(encoded.error().code()))
                co_return false;
            co_return runtime::failure(path_error(encoded.error().code()));
        }
        const runtime::file_position end{
          at.value() + encoded->bytes().size().value()};
        if (end > limit) co_return false;
        auto placed = co_await scanner_->substitute(std::move(*encoded), work_);
        if (!placed) co_return runtime::failure(placed.error());
        const auto object = std::move(*placed).release_bytes();
        auto written = co_await place(at, object);
        if (!written) co_return runtime::failure(written.error());
        ++outcome_.footers;
        last_block_ = false;
        stopped_ = false;
        co_return true;
    }

    // Places a filled object at `at` in the walk's write, owed at once
    // (recovery_run_writer::place).
    seastar::future<runtime::result<void>>
    place(runtime::file_position at, const bytes::fragmented_buffer& object) {
        if (!run_) co_return runtime::result<void>{};
        auto write = writes_to();
        auto read = reads_from();
        co_return co_await run_->place(write, read, at, object, true);
    }
    // Places an object found intact at `at`, of `length` bytes, owed when
    // `owed`: a footer closing its run.
    seastar::future<runtime::result<void>> place_found(
      runtime::file_position at,
      const bytes::fragmented_buffer& found,
      byte_count length,
      bool owed) {
        if (!run_) co_return runtime::result<void>{};
        if (found.size() != length)
            co_return runtime::failure(path_error(errc::invariant_violation));
        auto write = writes_to();
        auto read = reads_from();
        co_return co_await run_->place(write, read, at, found, owed);
    }
    // Ends the write being assembled: through the unit that ends the last
    // object owed, and no further. What follows it is found bytes of a run
    // nothing closed, let go; a write that holds nothing owed is let go
    // whole.
    seastar::future<runtime::result<void>> settle_write() {
        if (!run_) co_return runtime::result<void>{};
        auto write = writes_to();
        auto read = reads_from();
        co_return co_await run_->settle(write, read);
    }
    auto writes_to() {
        return
          [this](runtime::file_position at, bytes::fragmented_buffer data) {
              return write_whole(*file_, at, std::move(data));
          };
    }
    auto reads_from() {
        return [this](runtime::file_position at, byte_count length) {
            return read_surviving(*file_, at, length);
        };
    }

    Backend& files_;
    Owner& ownership_;
    const local_device_spec& data_;
    std::uint32_t shard_;
    const recovery_tail& tail_;
    recovery_writes writes_;
    workload_budget& budget_;
    segment_scan_limits limits_;
    std::uint64_t write_bytes_;
    codec::cooperative_work& work_;
    std::optional<workload_reservation> handle_;
    std::optional<runtime::file> file_;
    std::unique_ptr<segment_scanner> scanner_;
    // What a scanner that stopped before a suspension reported: a walk
    // resumed after its scanner stopped reads nothing more.
    std::optional<segment_scan_report> ended_;
    // Borrowed from the scanner until its next call.
    std::optional<segment_scanned_object> current_;
    // The one write a writing walk holds.
    std::optional<recovery_run_writer> run_;
    // Where the damage the walk is filling began.
    std::optional<runtime::file_position> region_;
    std::optional<runtime::file_position> last_;
    recovery_tail_outcome outcome_;
    // Slots found intact that a PREPARE names waiting since the last
    // footer: written again with writes if the footer that covers them
    // closes a run whose every block a PREPARE names.
    std::uint32_t found_{0};
    // stopped: the scanner met damage or the file's end. filling: nothing
    // has yet ended what can be published. last_block: the prefix ends with
    // a block. sourced: every block since the last footer came from, or was
    // found identical to, a PREPARE.
    bool stopped_{false}, filling_{true}, last_block_{false}, sourced_{true};
};

// Whether `found` is `kept`: the same PREPARE at the same place in the WAL,
// naming the same slot.
[[nodiscard]] inline bool same_tail_prepare(
  const recovery_tail_prepare& found,
  const recovery_tail_prepare& kept) noexcept {
    return found.begin == kept.begin && found.end == kept.end
           && found.order == kept.order && found.slot == kept.slot;
}

// One consumer of a tail pass, under the caller's `index`: the span of
// PREPAREs it is handed, resolved to `target`; and the walk the pass runs
// over `tail`'s segment on `data`, or, with no tail, none: its PREPAREs are
// each handed to the caller as the scan meets them.
struct recovery_tail_member final {
    std::size_t index{0};
    const recovery_tail_span* span{nullptr};
    wal_target target;
    const recovery_tail* tail{nullptr};
    const local_device_spec* data{nullptr};
};
// What a tail pass did: false when its handler stopped it; and how often a
// walk resumed where an earlier serve of the pass suspended it.
struct recovery_tail_pass_result final {
    bool complete{false};
    std::uint32_t resumptions{0};
};

// What holding a copy of a PREPARE whose child is `child` bytes takes of a
// tail pass's window: the child's fragments of at most
// recovery_held_fragment bytes, their list, and a share control for each.
[[nodiscard]] runtime::result<std::uint64_t>
recovery_held_price(const workload_budget& budget, byte_count child);

// One pass over the WAL for every member's PREPAREs (run_recovery_tail_pass()).
template<
  runtime::file_system_backend Backend,
  local_directory_owner Owner,
  typename Handler>
class recovery_tail_pass final {
public:
    recovery_tail_pass(
      Backend& files,
      Owner& ownership,
      const local_device_spec& wal,
      std::uint32_t shard,
      const recovery_tails& tails,
      table_view<recovery_tail_member> members,
      recovery_writes writes,
      workload_budget& budget,
      codec::cooperative_work& work,
      Handler& handler) noexcept
      : files_(files)
      , ownership_(ownership)
      , wal_(wal)
      , shard_(shard)
      , tails_(tails)
      , members_(members)
      , writes_(writes)
      , budget_(budget)
      , work_(work)
      , handler_(handler)
      , window_(tails.window.value()) {}
    recovery_tail_pass(const recovery_tail_pass&) = delete;
    recovery_tail_pass& operator=(const recovery_tail_pass&) = delete;

    seastar::future<runtime::result<recovery_tail_pass_result>> run() {
        if (members_.empty()) co_return recovery_tail_pass_result{true, 0};
        if (!tails_.control)
            co_return runtime::failure(path_error(errc::invariant_violation));
        if (auto made = prepare(); !made)
            co_return runtime::failure(made.error());
        // Every span is read in the scan of the interval that holds it: the
        // spans in WAL order, two in one interval where they overlap or lie
        // within a read window of each other in one file, so that the WAL
        // between distant spans is never read.
        const auto window = tails_.wal.reader.window_bytes.value();
        for (std::size_t at = 0; at < by_first_.size();) {
            const auto lead = by_first_[at];
            auto end = states_[lead].end;
            auto live_end = members_[lead].span->last.end;
            std::size_t next = at + 1;
            for (; next < by_first_.size(); ++next) {
                const auto& joining = states_[by_first_[next]];
                const auto [file, position] = joining.first;
                if (
                  joining.first > end
                  && (file != end.first || position > end.second + window))
                    break;
                if (joining.end > end) {
                    end = joining.end;
                    live_end = members_[by_first_[next]].span->last.end;
                }
            }
            auto scanned = co_await scan(*members_[lead].span, live_end);
            if (!scanned) co_return runtime::failure(scanned.error());
            if (unlike_)
                co_return runtime::failure(path_error(errc::corrupt_data));
            if (!stopped_) {
                auto served = co_await serve_all();
                if (!served) co_return runtime::failure(served.error());
            }
            if (stopped_)
                co_return recovery_tail_pass_result{false, resumptions_};
            at = next;
        }
        // A span the WAL no longer holds whole: the WAL changed under
        // recovery.
        for (std::size_t i = 0; i < members_.size(); ++i)
            if (!states_[i].done)
                co_return runtime::failure(path_error(
                  states_[i].seen != members_[i].span->count
                    ? errc::corrupt_data
                    : errc::invariant_violation));
        co_return recovery_tail_pass_result{true, resumptions_};
    }

private:
    // A cursor's place in WAL order: its file's among those the merge met,
    // and its position there.
    using wal_place = std::pair<std::size_t, std::uint64_t>;
    // A kept PREPARE, its copy held in the window until its member is served.
    struct held_prepare final {
        std::size_t member;
        held_prepare* next;
        recovery_tail_prepare entry;
        wal_prepare prepare;
    };
    static constexpr std::size_t held_chunk = 32;
    // A chunk of held PREPAREs within one charge under either charge model.
    static constexpr std::size_t held_chunk_bytes = held_chunk
                                                      * sizeof(held_prepare)
                                                    + sizeof(void*)
                                                    + 2 * sizeof(unsigned);
    static_assert(held_chunk_bytes <= maximum_contiguous_allocation_bytes / 2);
    struct member_state final {
        // Where its span begins and ends in WAL order.
        wal_place first, end;
        // The last slot kept, how many were, and how many its walk has been
        // handed: it finishes once it has had its last.
        std::optional<runtime::file_position> above;
        std::uint64_t seen{0}, visited{0};
        // Where its walk resumes, once a serve suspended it.
        std::optional<recovery_tail_walk_state> suspended;
        // Its PREPAREs held in the window, in WAL order.
        held_prepare* held{nullptr};
        held_prepare* last{nullptr};
        // Finished, failed and passed over, or every PREPARE handed on.
        bool done{false};
    };
    // What a member's walk tells its handler.
    struct member_sink final {
        Handler* handler;
        const recovery_tail_member* member;
        auto slot(const recovery_tail_slot& value) {
            return handler->slot(*member, value);
        }
        auto wait(const recovery_tail_slot& value) {
            return handler->wait(*member, value);
        }
        auto cover(bool intact, bool run) {
            return handler->cover(*member, intact, run);
        }
        auto uncover() { return handler->uncover(*member); }
        auto region(const recovery_tail_region& value) {
            return handler->region(*member, value);
        }
    };

    [[nodiscard]] std::optional<wal_place>
    place_of(const local_wal_cursor& at) const noexcept {
        std::size_t index = 0;
        for (const auto& file : tails_.files) {
            if (file.incarnation == at.incarnation())
                return wal_place{index, at.position().value()};
            ++index;
        }
        return std::nullopt;
    }

    // The tables a pass keeps of its members, and its window, each charged
    // once at its most.
    runtime::result<void> prepare() {
        const auto count = members_.size();
        byte_count total;
        for (const auto& [elements, element] :
             {std::pair{count, sizeof(member_state)},
              std::pair{count, sizeof(std::uint32_t)},
              std::pair{count, sizeof(std::uint32_t)}}) {
            auto charged = chunked_allocation_charge(
              budget_, elements, element);
            if (!charged) return runtime::failure(charged.error());
            auto next = total.checked_add(*charged);
            if (!next) return runtime::failure(path_error(errc::out_of_range));
            total = *next;
        }
        auto tables = budget_.try_reserve(total);
        if (!tables) return runtime::failure(tables.error());
        tables_.emplace(std::move(*tables));
        auto chunk = budget_.allocation_charge(byte_count{held_chunk_bytes});
        if (!chunk) return runtime::failure(chunk.error());
        chunk_price_ = chunk->value();
        // The window, only for a pass that holds any PREPARE.
        for (const auto& member : members_)
            if (member.tail) {
                auto window = budget_.try_reserve(byte_count{window_});
                if (!window) return runtime::failure(window.error());
                window_held_.emplace(std::move(*window));
                break;
            }
        states_.reserve(count);
        by_segment_.reserve(count);
        by_first_.reserve(count);
        for (std::size_t i = 0; i < count; ++i) {
            const auto& span = *members_[i].span;
            const auto first = place_of(span.first.begin);
            const auto end = place_of(span.last.end);
            if (
              span.count == 0 || !first || !end
              || (members_[i].tail && !members_[i].data))
                return runtime::failure(path_error(errc::invariant_violation));
            states_.push_back({*first, *end});
            by_segment_.push_back(static_cast<std::uint32_t>(i));
            by_first_.push_back(static_cast<std::uint32_t>(i));
        }
        std::sort(
          by_segment_.begin(),
          by_segment_.end(),
          [this](std::uint32_t a, std::uint32_t b) {
              return members_[a].target.segment.canonical_less(
                members_[b].target.segment);
          });
        std::sort(
          by_first_.begin(),
          by_first_.end(),
          [this](std::uint32_t a, std::uint32_t b) {
              return states_[a].first < states_[b].first;
          });
        return {};
    }

    [[nodiscard]] std::optional<std::size_t>
    find(const segment_context& segment) const {
        const auto at = std::lower_bound(
          by_segment_.begin(),
          by_segment_.end(),
          segment,
          [this](std::uint32_t index, const segment_context& wanted) {
              return members_[index].target.segment.canonical_less(wanted);
          });
        if (at == by_segment_.end() || members_[*at].target.segment != segment)
            return std::nullopt;
        return std::size_t{*at};
    }

    // One scan of the WAL from `lead`'s first PREPARE to `live_end`, the
    // greatest last end of the interval: every PREPARE counted in WAL order
    // from the first's own, as the merge counted it.
    seastar::future<runtime::result<wal_scan_result>>
    scan(const recovery_tail_span& lead, local_wal_cursor live_end) {
        auto limits = tails_.wal;
        limits.prove = false;
        limits.digests = false;
        // The merge found everything up to the last as content.
        limits.live_end = live_end;
        std::uint64_t order = lead.first.order;
        auto known = [this](const segment_context& claimed) {
            const auto at = find(claimed);
            return seastar::make_ready_future<
              runtime::result<std::optional<wal_target>>>(
              at ? std::optional{members_[*at].target}
                 : std::optional<wal_target>{});
        };
        co_return co_await scan_local_wal(
          files_,
          ownership_,
          wal_,
          shard_,
          *tails_.control,
          lead.first.begin,
          budget_,
          limits,
          work_,
          known,
          [this, &order](const wal_scanned_prepare& value) {
              return keep(value, order++);
          },
          [](const wal_file_scan&) {
              return seastar::make_ready_future<runtime::result<void>>(
                runtime::result<void>{});
          });
    }

    // One PREPARE of the scan, the `place`th in WAL order: one a member
    // keeps, chosen as the merge chose its tail's, is handed on, or held
    // with its child copied into the window. A full window is served first;
    // one PREPARE that alone does not fit it is served from the scan's
    // hands. A pass that does not meet a span's first, its last and its
    // count again is corrupt_data: the WAL changed under recovery.
    seastar::future<runtime::result<bool>>
    keep(const wal_scanned_prepare& value, std::uint64_t place) {
        if (value.resolution != wal_target_resolution::resolved) co_return true;
        auto& prepare = *value.prepare;
        const auto found = find(prepare.target().segment());
        if (!found) co_return true;
        const auto i = *found;
        const auto& member = members_[i];
        auto& state = states_[i];
        const auto& span = *member.span;
        if (state.done || place < span.first.order || place > span.last.order)
            co_return true;
        // One out of WAL order the merge reported, and kept nothing of.
        const auto at = prepare.target().position();
        if (state.above && at <= *state.above) co_return true;
        state.above = at;
        const recovery_tail_prepare entry{value.begin, value.end, place, at};
        ++state.seen;
        if (
          (state.seen == 1 && !same_tail_prepare(entry, span.first))
          || (state.seen == span.count && !same_tail_prepare(entry, span.last))
          || state.seen > span.count) {
            unlike_ = true;
            co_return false;
        }
        if (!member.tail) {
            state.done = state.seen == span.count;
            auto handed = co_await handler_.prepare(member, entry);
            if (handed && !*handed) stopped_ = true;
            co_return handed;
        }
        auto price = recovery_held_price(
          budget_, prepare.batch().bytes().size());
        if (!price) co_return runtime::failure(price.error());
        const auto needed = [&] {
            return *price + (held_.size() % held_chunk == 0 ? chunk_price_ : 0);
        };
        if (!held_.empty() && held_bytes_ + needed() > window_) {
            auto served = co_await serve_all();
            if (!served || !*served) co_return served;
        }
        if (held_bytes_ + needed() > window_)
            co_return co_await serve(i, &entry, &prepare);
        auto copy = prepare.copy(byte_count{recovery_held_fragment});
        if (!copy) co_return runtime::failure(path_error(copy.error().code()));
        held_bytes_ += needed();
        held_.emplace_back(i, nullptr, entry, std::move(*copy));
        auto* added = &held_.back();
        if (state.last)
            state.last->next = added;
        else
            state.held = added;
        state.last = added;
        co_return true;
    }

    // Serves every member with PREPAREs held, in member order, then empties
    // the window.
    seastar::future<runtime::result<bool>> serve_all() {
        runtime::result<bool> outcome{true};
        for (std::size_t i = 0; i < members_.size(); ++i) {
            if (!states_[i].held) continue;
            if (outcome && *outcome)
                outcome = co_await serve(i, nullptr, nullptr);
            states_[i].held = states_[i].last = nullptr;
        }
        held_.clear();
        held_bytes_ = 0;
        co_return outcome;
    }

    // One serve of member `i`: its walk opened, or resumed where the last
    // serve suspended it; handed its PREPAREs held and, with `entry`, the
    // one in the scan's hands; then finished once it has had its last, or
    // suspended. A failure of the walk is its own: the handler says whether
    // the pass goes on without it.
    seastar::future<runtime::result<bool>> serve(
      std::size_t i, const recovery_tail_prepare* entry, wal_prepare* prepare) {
        const auto& member = members_[i];
        auto& state = states_[i];
        if (state.done) co_return true;
        recovery_tail_walk<Backend, Owner> walk{
          files_,
          ownership_,
          *member.data,
          shard_,
          *member.tail,
          writes_,
          budget_,
          tails_.segment,
          tails_.write_bytes,
          work_};
        member_sink sink{&handler_, &member};
        runtime::first_failure failed;
        bool proceed = true, finished = false;
        try {
            do {
                const auto* resumed = state.suspended ? &*state.suspended
                                                      : nullptr;
                if (auto opened = co_await walk.open(resumed); !opened) {
                    failed.observe(opened);
                    break;
                }
                if (resumed) {
                    ++resumptions_;
                    state.suspended.reset();
                }
                for (auto* item = state.held; item && proceed;
                     item = item->next) {
                    auto visited = co_await walk.visit(
                      item->entry, item->prepare, sink);
                    if (!visited) failed.observe(visited);
                    proceed = visited && *visited;
                    ++state.visited;
                }
                if (entry && proceed) {
                    auto visited = co_await walk.visit(*entry, *prepare, sink);
                    if (!visited) failed.observe(visited);
                    proceed = visited && *visited;
                    ++state.visited;
                }
                if (!proceed) break;
                if (state.visited == member.span->count) {
                    auto ended = co_await walk.finish(sink);
                    if (!ended) failed.observe(ended);
                    proceed = ended && *ended;
                    finished = proceed;
                } else {
                    auto kept = co_await walk.suspend();
                    if (!kept) {
                        failed.observe(kept);
                        break;
                    }
                    state.suspended.emplace(std::move(*kept));
                }
            } while (false);
        } catch (...) {
            failed.observe(std::current_exception());
        }
        try {
            failed.observe(co_await walk.close());
        } catch (...) {
            failed.observe(std::current_exception());
        }
        if (failed.failed()) {
            state.done = true;
            state.suspended.reset();
            const auto error = failed.outcome().error();
            if (handler_.failed(member, error)) co_return true;
            co_return runtime::failure(error);
        }
        if (!proceed) {
            stopped_ = true;
            co_return false;
        }
        if (finished) {
            state.done = true;
            auto told = co_await handler_.finished(member, walk.outcome());
            if (told && !*told) stopped_ = true;
            co_return told;
        }
        co_return true;
    }

    Backend& files_;
    Owner& ownership_;
    const local_device_spec& wal_;
    std::uint32_t shard_;
    const recovery_tails& tails_;
    table_view<recovery_tail_member> members_;
    recovery_writes writes_;
    workload_budget& budget_;
    codec::cooperative_work& work_;
    Handler& handler_;
    std::uint64_t window_;
    std::optional<workload_reservation> tables_, window_held_;
    seastar::chunked_vector<member_state> states_;
    // Members in their segments' canonical order, and in the order of
    // their spans' first PREPAREs.
    seastar::chunked_vector<std::uint32_t> by_segment_, by_first_;
    // The window: PREPAREs held, and what they take of it.
    seastar::chunked_fifo<held_prepare, held_chunk> held_;
    std::uint64_t held_bytes_{0}, chunk_price_{0};
    std::uint32_t resumptions_{0};
    bool unlike_{false}, stopped_{false};
};

// Reads every member's PREPAREs again from the WAL on `wal`, over the chain
// `tails` names, for the walks over their segments, in WAL order, which is
// file order within a segment, chosen as the merge chose its tails': every
// PREPARE that is no survival counted in WAL order, each resolved to its
// member's segment, from its span's first, above the last kept. The spans
// are read in as few scans as they allow: one for each interval of them,
// two spans in one where they overlap or lie within a read window of each
// other in one file, from its least first to its greatest last, so that
// the WAL between distant spans is never read and no span is read twice.
// Each kept PREPARE has its child copied into the window, a reservation of
// `tails.window` taken once; when the next does not fit, or the interval
// ends, every member with PREPAREs held is served, in member order, which
// is the caller's: its walk (recovery_tail_walk) opened, or resumed where
// the last serve suspended it, handed them in WAL order, then finished once
// it has had its last, or suspended again. A PREPARE that alone does not
// fit the window is served from the scan's hands, after those held. A
// member with no tail is handed each of its PREPAREs as the scan meets it.
// So a pass holds the window, the scan's working set and one open walk,
// and what it keeps of a member grows with no PREPARE.
//
// Handler, borrowed until the returned future resolves, is told, each
// returning future<result<bool>>, false stopping the pass:
// slot(member, const recovery_tail_slot&), wait(member, slot),
// cover(member, bool intact, bool run), uncover(member) and
// region(member, const recovery_tail_region&), what a member's walk
// settles (recovery_tail_walk); prepare(member, const
// recovery_tail_prepare&), each PREPARE of a member with no tail;
// finished(member, const recovery_tail_outcome&), once its walk finished.
// bool failed(member, const runtime::operation_error&), when a member's
// walk failed, its own work on its segment's file and its handler's alike:
// true goes on without that member, false fails the pass with it. A
// failure of the scan, a read of the WAL, fails the pass and tells no
// member. `members` are distinct segments, each
// span not empty, in the caller's order.
template<
  runtime::file_system_backend Backend,
  local_directory_owner Owner,
  typename Handler>
seastar::future<runtime::result<recovery_tail_pass_result>>
run_recovery_tail_pass(
  Backend& files,
  Owner& ownership,
  const local_device_spec& wal,
  std::uint32_t shard,
  const recovery_tails& tails,
  table_view<recovery_tail_member> members,
  recovery_writes writes,
  workload_budget& budget,
  codec::cooperative_work& work,
  Handler& handler) {
    recovery_tail_pass<Backend, Owner, Handler> pass{
      files,
      ownership,
      wal,
      shard,
      tails,
      members,
      writes,
      budget,
      work,
      handler};
    co_return co_await pass.run();
}
} // namespace detail

} // namespace kwaque::storage
