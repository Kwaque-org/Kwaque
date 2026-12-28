#include "src/raft/journal.h"

#include "src/base/allocation.h"
#include "src/base/error.h"
#include "src/base/invariant.h"
#include "src/codec/limits.h"
#include "src/raft/journal_reclaim.h"
#include "src/raft/journal_recovery.h"
#include "src/raft/record_read.h"
#include "src/raft/snapshot_pages.h"
#include "src/storage/local_paths.h"
#include "src/storage/local_publication.h"
#include "src/storage/zero_fill.h"

#include <seastar/core/coroutine.hh>
#include <seastar/core/with_scheduling_group.hh>
#include <seastar/coroutine/all.hh>
#include <seastar/coroutine/maybe_yield.hh>

#include <algorithm>
#include <chrono>
#include <new>
#include <utility>
#include <variant>

namespace kwaque::raft {
namespace {
using runtime::operation_error;
using runtime::operation_kind;

operation_error journal_error(errc code) noexcept {
    return operation_error{code, operation_kind::journal};
}
std::unexpected<operation_error> refused(errc code) noexcept {
    return runtime::failure(journal_error(code));
}

// Requests in flight in one write, and what the runtime may stage of them.
constexpr std::uint32_t write_concurrency = 4;
// What one write executes while in flight beside its buffers: its coroutine
// frames and the native file's descriptors of its requests. A cohort, a seal
// and the zeros of a file given back are each one.
constexpr byte_count write_execution{20_KiB};
constexpr std::uint64_t writes_in_flight = 3;
// An open file's owner and its native object.
constexpr byte_count open_file_bytes{4_KiB};
// The ordinary handles a start repairs the head and closes the file before it
// through.
constexpr std::uint32_t repair_handles = 2;
// The reservations its budget serves at once, beside the journal's own: a
// replay's, a carry's and a snapshot's.
constexpr std::uint64_t other_reservations = 16;

// A batch of entries for two groups leaves its driver room in its slot.
static_assert(
  sizeof(journal_batch) + 2 * sizeof(journal_change)
  <= proposal_slot_bytes.value() - 256);

// Unhurried batches start a write of their own past this.
constexpr std::uint64_t unhurried_bytes_max = 64_KiB;
// How long nothing is written before the last write is certified.
constexpr std::chrono::seconds quiet_spell{1};
// Places of each of a group's histories dropped between two writes.
constexpr std::size_t trimmed_at_once = 1024;

} // namespace

struct journal::standing final {
    // Of a write's buffers and of what the runtime stages.
    byte_count fragment;
    byte_count bytes;
    journal_room::next_file next{};
};

runtime::result<journal::standing> journal::standing_of(
  const storage::workload_budget& budget, const journal_config& config) {
    const auto unit = config.alignment.bytes().value();
    const auto cohort = config.cohort_bytes.value();
    const auto file = config.file_bytes.value();
    if (
      config.files < journal_files_min || config.files > journal_files_max
      || config.groups == 0 || config.pending_proposals == 0 || cohort < 128_KiB
      || cohort % unit != 0 || config.cohort_bytes > journal_payload_bytes_max
      || file % unit != 0 || file < least_file_bytes(config).value()
      || config.pending_proposal_bytes < config.cohort_bytes
      || config.history_bytes < least_history(config))
        return refused(errc::invalid_argument);
    const auto fragment = storage::largest_chargeable(
      budget, config.alignment.bytes());
    if (!fragment) return runtime::failure(fragment.error());
    const auto fragments = (cohort + fragment->value() - 1) / fragment->value();
    std::uint64_t total
      = config.pending_proposal_bytes.value() + freeing_proposal_bytes.value()
        + writes_in_flight * write_execution.value()
        + std::uint64_t{config.files}
            * (open_file_bytes.value() + sizeof(journal_file) + sizeof(journal_use))
        + config.history_bytes.value();
    using group_node = std::pair<const group_id, group_log_ptr>;
    for (const auto& [count, bytes] : {
           std::pair{std::uint64_t{1}, std::uint64_t{sizeof(journal)}},
           // A write's buffers, their list, and the runtime's of each request
           // in flight, with another where a short write is begun again.
           std::pair{fragments, fragment->value()},
           std::pair{
             std::uint64_t{1},
             fragments * bytes::fragmented_buffer::fragment_descriptor_size()},
           std::pair{std::uint64_t{2} * write_concurrency, fragment->value()},
           // A seal beside a cohort, and the record that a file given back is
           // retired by.
           std::pair{std::uint64_t{2}, unit},
           std::pair{
             std::uint64_t{1},
             std::uint64_t{
               journal_record_entries_max * sizeof(journal_entry_view)}},
           // A group, with the count its pointers share, its place among the
           // others and in the list of those to trim.
           std::pair{
             std::uint64_t{config.groups},
             std::uint64_t{sizeof(group_log) + 16}},
           std::pair{
             std::uint64_t{config.groups},
             std::uint64_t{sizeof(group_node) + 4 * sizeof(void*)}},
           std::pair{
             std::uint64_t{config.groups},
             std::uint64_t{sizeof(group_log_ptr)}},
         }) {
        const auto charge = budget.allocation_charge(byte_count{bytes});
        if (!charge) return runtime::failure(charge.error());
        total += count * charge->value();
    }
    return standing{*fragment, byte_count{total}};
}

runtime::result<storage::workload_charge> journal::standing_charge(
  const storage::workload_budget& budget, const journal_config& config) {
    const auto held = standing_of(budget, config);
    if (!held) return runtime::failure(held.error());
    return storage::reservation_units(budget, held->bytes, config.files);
}

// An answer that keeps a record's entries, in a list that grows by doubling.
constexpr byte_count answered(const record_read_size& size) noexcept {
    return byte_count{
      size.bytes().value() + 2 * size.entries * sizeof(journal_entry)};
}

runtime::result<storage::workload_charge> journal::read_charge(
  const storage::workload_budget& budget,
  const journal_config& config,
  byte_count record) {
    const auto piece = storage::largest_chargeable(
      budget, config.alignment.bytes());
    if (!piece) return runtime::failure(piece.error());
    const auto read = record_read_size::of(
      budget, piece->value() - 1, record.value(), *piece, config.alignment);
    if (!read) return runtime::failure(read.error());
    return storage::reservation_units(budget, answered(*read));
}

runtime::result<storage::workload_charge> journal::charge(
  const storage::workload_budget& budget, const journal_config& config) {
    const auto standing = standing_charge(budget, config);
    const auto zeros = storage::zero_chunk::charge(budget);
    // Of these only one is held at a time: a snapshot's file while it is
    // published, its files as they are read again, and entries to be carried.
    const auto publication = storage::local_publish_charge(
      budget, snapshot_working_bytes);
    const auto pages = snapshot_pages::charge(budget);
    const auto carried = journal_reclaimer::charge(budget, config);
    // The largest record there is.
    const auto reading = read_charge(budget, config, config.cohort_bytes);
    if (!reading) return runtime::failure(reading.error());
    if (!standing) return runtime::failure(standing.error());
    if (!zeros) return runtime::failure(zeros.error());
    if (!publication) return runtime::failure(publication.error());
    if (!pages) return runtime::failure(pages.error());
    if (!carried) return runtime::failure(carried.error());
    const auto slots = storage::reservation_units(
      budget,
      byte_count{
        (std::uint64_t{config.pending_proposals} + freeing_proposals)
        * proposal_slot_bytes.value()});
    if (!slots) return runtime::failure(slots.error());
    const storage::workload_charge zeros_held{*zeros, 1, 0};
    auto total = *standing + storage::either({*publication, *pages, *carried})
                 + *reading + *slots + zeros_held;
    total.tasks += other_reservations;
    // A start's read comes before all of that, with the handles of the set and
    // of its repair, which it holds by a reservation of their own.
    const auto start = journal_reading_charge(budget, config);
    if (!start) return runtime::failure(start.error());
    const auto handles = storage::reservation_units(
      budget, byte_count{4_KiB}, config.files + repair_handles);
    if (!handles) return runtime::failure(handles.error());
    return storage::either({total, *start + *handles + zeros_held});
}

// Of a group that is carried, beside its entries: the heads of its records, and
// 256 bytes for the hard state that its log is opened with.
constexpr std::uint64_t carried_group_bytes = 64_KiB;
constexpr std::uint64_t carried_overhead = 1_KiB;
static_assert(
  carried_group_bytes / journal_entry_bytes(0) / journal_record_entries_max
      * journal_entries_record_bytes
    + 256
  <= carried_overhead);

byte_count journal::least_file_bytes(const journal_config& config) noexcept {
    const auto unit = config.alignment.bytes().value();
    // A group snapshotted takes a write of its own for the marker, and one
    // carried leaves a block open at most.
    const auto reclaim = journal_first_write_max(
                           config.alignment, config.groups)
                         + unit + config.groups * (unit + 4_KiB);
    return byte_count{std::max(
      4 * config.cohort_bytes.value(),
      journal_footers * unit
        + std::max({4 * unit, config.groups * 16_KiB, reclaim}))};
}

byte_count journal::least_history(const journal_config& config) noexcept {
    // Every slot's proposal for two groups, each a record in a new term.
    const auto proposal
      = 2 * (record_place_charge.value() + term_place_charge.value());
    // A group at rest: the term of its last entry and its configuration, of one
    // voter.
    const auto rest = term_place_charge.value()
                      + bytes::charge(
                          byte_count{sizeof(configuration_history::place)})
                          .value()
                      + bytes::charge(byte_count{sizeof(voter_key)}).value();
    return byte_count{
      2 * (std::uint64_t{config.pending_proposals} + freeing_proposals)
        * proposal
      + 2 * std::uint64_t{config.groups} * rest};
}

journal::journal(
  providers with,
  const journal_config& config,
  const standing& stands,
  storage::workload_reservation held,
  journal_state state,
  std::vector<std::uint32_t> pins,
  std::vector<group_log_ptr> trimming,
  std::vector<journal_entry_view> views) noexcept
  : providers_(std::move(with))
  , config_(config)
  , held_(std::move(held))
  , fragment_(stands.fragment)
  , files_(std::move(state.files))
  , pins_(std::move(pins))
  , run_(std::move(state.run))
  , free_(std::move(state.free))
  , dirty_(std::move(state.dirty))
  , start_number_(state.start_number)
  , next_file_(stands.next)
  , room_(
      config.alignment.bytes().value(),
      head().end.value(),
      records_end(),
      next_file_)
  , groups_(std::move(state.groups))
  , trimming_(std::move(trimming))
  , ordinary_(config.pending_proposal_bytes.value())
  , freeing_(freeing_proposal_bytes.value())
  , history_held_(state.history_held.value())
  , views_(std::move(views))
  , writer_(seastar::make_ready_future<>())
  , zeroer_(seastar::make_ready_future<>()) {
    const auto share = [](byte_count bytes, std::uint64_t count) {
        return (bytes.value() + count - 1) / count;
    };
    ordinary_.least_units = share(
      config.pending_proposal_bytes, config.pending_proposals);
    freeing_.least_units = share(freeing_proposal_bytes, freeing_proposals);
    ordinary_.history_limit = config.history_bytes.value()
                              - config.history_bytes.value() / 8;
    freeing_.history_limit = config.history_bytes.value();
    // The last free file is for the groups' own batches, which free the
    // others, and the one before it for the commands that relieve a device
    // with no room for the snapshot that would.
    ordinary_.files_kept = 2;
    freeing_.files_kept = 1;
}

runtime::result<std::unique_ptr<journal>>
journal::make(providers with, journal_config config, journal_state& state) {
    const auto unit = config.alignment.bytes().value();
    if (
      !with.budget || !with.zeros || !with.mint || with.owner.store_wide()
      || !std::has_single_bit(std::uint64_t{config.ring_size})
      || config.ring_size > vnode_groups_max || state.start_number == 0
      || state.run.empty() || state.files.size() > config.files
      || state.run.size() + state.free.size() + state.dirty.size()
           != state.files.size()
      || state.groups.size() > config.groups)
        return refused(errc::invalid_argument);
    auto stands = standing_of(*with.budget, config);
    if (!stands) return runtime::failure(stands.error());
    stands->next = {
      journal_first_write_max(config.alignment, config.groups),
      std::numeric_limits<std::uint64_t>::max()};
    for (auto& file : state.files) {
        if (
          file.capacity.value() % unit != 0
          || file.capacity.value() < least_file_bytes(config).value())
            return refused(errc::invalid_argument);
        // The least of them all: every one of them is begun in its turn.
        stands->next.end = std::min(
          stands->next.end,
          journal_records_end(file.capacity, byte_count{unit}));
        const auto geometry = file.file.geometry();
        if (!geometry) return runtime::failure(geometry.error());
        if (!geometry->supports_disk_alignment(config.alignment.bytes()))
            return refused(errc::invalid_argument);
        if (
          auto limited = file.file.limit_write_allocation(stands->fragment);
          !limited)
            return runtime::failure(limited.error());
        if (
          auto limited = file.file.limit_write_concurrency(write_concurrency);
          !limited)
            return runtime::failure(limited.error());
    }
    const auto& head = state.run.back();
    const auto end = head.end.value();
    if (
      end < unit || end % unit != 0
      || end > journal_records_end(
           state.files[head.file].capacity, byte_count{unit}))
        return refused(errc::invalid_argument);
    try {
        auto held = with.budget->try_reserve(stands->bytes);
        if (!held) return runtime::failure(held.error());
        if (auto handles = held->try_acquire_handles(config.files); !handles)
            return runtime::failure(handles.error());
        std::vector<journal_entry_view> views;
        views.reserve(journal_record_entries_max);
        std::vector<std::uint32_t> pins(state.files.size());
        // Every group there is may need trimming at a report.
        std::vector<group_log_ptr> trimming;
        trimming.reserve(state.groups.size());
        // Files change hands among them, which allocates nothing.
        state.run.reserve(state.files.size());
        state.free.reserve(state.files.size());
        state.dirty.reserve(state.files.size());
        auto made = std::unique_ptr<journal>{new journal{
          std::move(with),
          config,
          *stands,
          std::move(*held),
          std::move(state),
          std::move(pins),
          std::move(trimming),
          std::move(views)}};
        return made;
    } catch (const std::bad_alloc&) {
        return refused(errc::resource_exhausted);
    }
}

journal::~journal() {
    assert_current();
    KWAQUE_INVARIANT(
      invariant_id{"KQ-JOURNAL-CLOSED"},
      closed_ && accepted_.empty() && writing_.empty(),
      "a journal was destroyed before its close ended");
}

seastar::future<runtime::result<void>> journal::start() {
    assert_current();
    if (started_ || closing_) co_return refused(errc::invalid_argument);
    started_ = true;
    // What the start found older than any group needs.
    give_back_files();
    writer_ = seastar::with_scheduling_group(
      providers_.commits, [this]() noexcept -> seastar::future<> {
          try {
              return run();
          } catch (...) {
              fail(std::current_exception());
              running_.set_value();
              return seastar::make_ready_future<>();
          }
      });
    zeroer_ = seastar::with_scheduling_group(
      providers_.budget->scheduling_group(),
      [this]() noexcept -> seastar::future<> {
          try {
              return zero_files();
          } catch (...) {
              fail(std::current_exception());
              changed_.signal();
              return seastar::make_ready_future<>();
          }
      });
    co_await running_.get_future();
    co_return storage::detail::settled(failure_);
}

seastar::future<runtime::result<void>> journal::close() {
    assert_current();
    if (closing_) co_return refused(errc::closed);
    closing_ = true;
    end_waiting();
    changed_.broadcast();
    // An accepted batch may still need a file that is being zeroed.
    co_await std::move(writer_);
    static_cast<void>(quiet_.cancel());
    stop_zeroing_.request_abort();
    given_back_.broadcast();
    co_await std::move(zeroer_);
    co_await operations_.close();
    for (auto& file : files_) {
        try {
            fail(co_await file.file.close());
        } catch (...) {
            fail(std::current_exception());
        }
    }
    closed_ = true;
    co_return storage::detail::settled(failure_);
}

runtime::result<group_log_ptr> journal::group(group_id id) {
    assert_current();
    if (
      !is_valid(id)
      || (id.kind == group_kind::vnode ? id.number >= config_.ring_size : id.number != providers_.owner.shard()))
        return refused(errc::invalid_argument);
    if (const auto held = groups_.find(id); held != groups_.end())
        return held->second;
    // One that was asked for and never made is nobody's to keep.
    if (groups_.size() == config_.groups)
        std::erase_if(groups_, [](const auto& held) {
            return !held.second->state() && held.second.use_count() == 1;
        });
    if (groups_.size() == config_.groups)
        return refused(errc::resource_exhausted);
    try {
        // Every group there is may need trimming at a report, which allocates
        // nothing.
        trimming_.reserve(trimming_.size() + groups_.size() + 1);
        auto made = seastar::make_lw_shared<group_log>(id);
        groups_.emplace(id, made);
        return made;
    } catch (const std::bad_alloc&) {
        return refused(errc::resource_exhausted);
    }
}

std::vector<group_log_ptr> journal::groups() const {
    assert_current();
    std::vector<group_log_ptr> held;
    held.reserve(groups_.size());
    each_group([&held](const auto& group) { held.push_back(group); });
    return held;
}

runtime::result<void> journal::prepare(journal_batch& batch) {
    try {
        if (
          auto prepared = batch.prepare(context_of(head().incarnation));
          !prepared)
            return prepared;
    } catch (const std::bad_alloc&) {
        return refused(errc::resource_exhausted);
    }
    const journal_room alone{
      config_.alignment.bytes().value(),
      next_file_.begun,
      next_file_.end,
      next_file_};
    const auto most = batch.record_bytes_ + batch.opening_bytes_;
    if (
      alone.padded(most) > config_.cohort_bytes.value() || !alone.fits(most)
      || batch.places_charge_.value() > ordinary_.history_limit)
        return refused(errc::out_of_range);
    return {};
}

runtime::result<void> journal::check(journal_batch& batch) noexcept {
    for (const auto& change : batch.changes_)
        change.group->begin_check();
    for (const auto& change : batch.changes_)
        if (auto taken = change.group->check(change); !taken) return taken;
    for (const auto& change : batch.changes_)
        if (auto sound = change.group->end_check(); !sound) return sound;
    return {};
}

journal::room_wanted journal::wanted_by(const journal_batch& batch) noexcept {
    return {batch.bytes(), batch.places_charge_.value()};
}

journal_needs
journal::lacks(room_wanted wanted, const lane& in) const noexcept {
    auto placed = room_;
    placed.place(wanted.bytes);
    return {
      .oldest_file = placed.files() + std::uint64_t{in.files_kept}
                     > free_.size(),
      .histories = history_held_ + wanted.places > in.history_limit};
}

journal_needs journal::short_of() const noexcept {
    journal_needs both;
    for (const auto* in : {&freeing_, &ordinary_}) {
        if (!in->short_of) continue;
        const auto now = lacks(*in->short_of, *in);
        both.oldest_file |= now.oldest_file;
        both.histories |= now.histories;
    }
    return both;
}

void journal::accept(journal_batch& batch) noexcept {
    batch.record_bytes_ = batch.bytes();
    room_.place(batch.record_bytes_);
    history_held_ += batch.places_charge_.value();
    for (auto& change : batch.changes_) {
        change.group->accept(change);
        if (
          std::holds_alternative<appended_entries>(change.what)
          && change.replaces && !change.previous)
            ++unchained_;
    }
    batch.state_ = journal_batch::state::accepted;
    accepted_.push_back(batch);
    if (batch.durability_ == journal_durability::now)
        ++awaited_;
    else
        unhurried_bytes_ += batch.record_bytes_;
    if (batch.accepted_) batch.accepted_(batch, batch.context_);
    if (write_due()) changed_.signal();
}

void journal::admit_waiting() noexcept {
    if (!admits()) return;
    for (auto* in : {&freeing_, &ordinary_}) {
        while (!in->waiting.empty()) {
            auto& first = in->waiting.front();
            const auto wanted = wanted_by(*first.batch);
            if (!has_room(wanted, *in)) {
                in->short_of = wanted;
                break;
            }
            // Its group may have left, or changed, while it waited.
            const auto taken = check(*first.batch);
            if (taken) accept(*first.batch);
            in->short_of.reset();
            static_cast<void>(first.tell(taken));
        }
        if (in->waiting.empty() && in->short_of && has_room(*in->short_of, *in))
            in->short_of.reset();
    }
    tell_waiting();
}

void journal::tell_waiting() noexcept {
    const bool now = ordinary_.short_of || freeing_.short_of;
    if (std::exchange(told_waiting_, now) != now && providers_.held_back)
        providers_.held_back(now);
}

journal_needs journal::needs() const noexcept {
    if (!admits() || cutting_ || !dirty_.empty() || !trimming_.empty())
        return {};
    return {
      .oldest_file = run_.size() > 1 && 2 * run_.size() >= files_.size(),
      .histories = 2 * history_held_ > config_.history_bytes.value()};
}

std::uint64_t journal::carried_most() const noexcept {
    // Between the first write of the least file and its seal.
    const auto unit = config_.alignment.bytes().value();
    const auto share = (next_file_.end - next_file_.begun - unit)
                       / config_.groups;
    return std::min(
      {carried_group_bytes, share / 2, share - unit - carried_overhead});
}

std::size_t journal::waiting() const noexcept {
    std::size_t count = 0;
    for (const auto* in : {&freeing_, &ordinary_})
        count += in->units.waiters() + in->waiting.size();
    return count;
}

void journal::end_waiting() noexcept {
    for (auto* in : {&freeing_, &ordinary_}) {
        in->units.broken(errc::closed);
        while (!in->waiting.empty())
            static_cast<void>(in->waiting.front().tell(refused(errc::closed)));
        in->short_of.reset();
    }
    tell_waiting();
}

void journal::recount_room() noexcept {
    room_ = journal_room{
      config_.alignment.bytes().value(),
      head().end.value(),
      records_end(),
      next_file_};
    for (const auto& batch : accepted_)
        room_.place(batch.record_bytes_);
}

seastar::future<runtime::result<void>> journal::propose(
  journal_batch& batch,
  journal_lane which,
  seastar::abort_source* abort,
  std::optional<runtime::monotonic_time> deadline) {
    assert_current();
    auto holder = operations_.try_hold();
    if (!holder || !admits()) co_return refused(errc::closed);
    const auto& deadlines = providers_.deadlines;
    // A wait that is given what it waits for at once looks at neither.
    const auto ended = [&]() -> runtime::result<void> {
        if (!admits()) return refused(errc::closed);
        if (abort && abort->abort_requested())
            return runtime::failure(runtime::ended_by(*abort));
        if (deadline && deadlines.now() >= *deadline)
            return refused(errc::timed_out);
        return {};
    };
    if (auto early = ended(); !early) co_return early;
    // Its entries' indexes are the journal's to set, since what waits before it
    // sets them.
    for (const auto& change : batch.changes_) {
        const auto* append = std::get_if<appended_entries>(&change.what);
        if (!append || append->first) co_return refused(errc::invalid_argument);
    }
    if (auto prepared = prepare(batch); !prepared) co_return prepared;
    if (auto taken = check(batch); !taken) co_return taken;
    auto& in = of(which);
    const auto units = static_cast<std::size_t>(
      std::max(batch.record_bytes_ + batch.opening_bytes_, in.least_units));
    const auto granted = deadline ? co_await in.units.wait(
                                      units, abort, deadlines, *deadline)
                                  : co_await in.units.wait(units, abort);
    if (!granted) co_return granted;
    batch.units_ = runtime::unit_queue::units{in.units, units};
    if (auto late = ended(); !late) {
        batch.release_units();
        co_return late;
    }
    const auto wanted = wanted_by(batch);
    if (in.waiting.empty() && has_room(wanted, in)) {
        const auto taken = check(batch);
        if (taken)
            accept(batch);
        else
            batch.release_units();
        co_return taken;
    }
    if (in.waiting.empty()) in.short_of = wanted;
    lane_wait waits{batch};
    waits.on_departure(
      [](runtime::waiter<void>&, void* self) noexcept {
          static_cast<journal*>(self)->admit_waiting();
      },
      this);
    auto told = waits.enlist(in.waiting, abort, &deadlines, deadline);
    tell_waiting();
    const auto accepted = co_await std::move(told);
    if (!accepted) batch.release_units();
    co_return accepted;
}

seastar::future<runtime::result<void>> journal::write(journal_batch& batch) {
    assert_current();
    auto holder = operations_.try_hold();
    if (!holder || !admits()) co_return refused(errc::closed);
    if (auto prepared = prepare(batch); !prepared) co_return prepared;
    // Batches are accepted in the order of their calls: while one waits for a
    // read, those after it wait for its turn to end.
    std::optional<runtime::unit_queue::units> turn;
    if (reading_.available_units() == 0) {
        const auto granted = co_await reading_.wait(1);
        if (!granted) co_return granted;
        turn.emplace(reading_, 1);
    }
    for (;;) {
        if (!admits()) co_return refused(errc::closed);
        if (auto taken = check(batch); !taken) co_return taken;
        auto* unread = unread_of(batch);
        if (!unread) break;
        if (!turn) turn = runtime::try_get_units(reading_, 1);
        if (auto read = co_await read_chain(*unread); !read) {
            // What was called behind this batch goes on from it, and the log
            // cannot.
            fail(read.error());
            changed_.signal();
            co_return read;
        }
    }
    accept(batch);
    co_return runtime::result<void>{};
}

journal_change* journal::unread_of(journal_batch& batch) noexcept {
    for (auto& change : batch.changes_) {
        const auto* append = std::get_if<appended_entries>(&change.what);
        if (
          append && append->first
          && *append->first <= change.group->accepted_index()
          && change.group->chain_before(*append->first).inside
          && (!change.previous || change.read_at != change.group->replacements()))
            return &change;
    }
    return nullptr;
}

bool journal::write_due() const noexcept {
    return !accepted_.empty()
           && (awaited_ != 0 || closing_ || unhurried_bytes_ >= unhurried_bytes_max);
}

seastar::future<> journal::run() {
    seastar::abort_source never;
    codec::cooperative_work work{codec::limits::defaults(), never};
    accepting_ = true;
    running_.set_value();
    try {
        while (!failure_.failed()) {
            trim();
            if (write_due() && (free_.empty() && !head_takes_next())) {
                // It waits for a file that is being zeroed or read.
                if (out_of_files())
                    fail(journal_error(errc::resource_exhausted));
                else
                    co_await changed_.when();
            } else if (write_due()) {
                co_await write_next(work);
            } else if (!trimming_.empty()) {
                co_await seastar::coroutine::maybe_yield();
            } else if (certificate_due()) {
                co_await certify();
            } else if (closing_) {
                break;
            } else {
                co_await changed_.when();
            }
        }
    } catch (...) {
        fail(std::current_exception());
    }
    if (failure_.failed()) {
        end_waiting();
        fail_accepted();
    }
    tell_need();
}

bool journal::head_takes_next() const noexcept {
    const journal_room here{
      config_.alignment.bytes().value(),
      head().end.value(),
      records_end(),
      next_file_};
    return here.fits(accepted_.front().record_bytes_);
}

bool journal::out_of_files() const noexcept {
    if (!dirty_.empty()) return false;
    // Only a read may hold the oldest back; anything else would take a write.
    return run_.size() < 2 || pins_[run_.front().file] == 0;
}

seastar::future<> journal::write_next(codec::cooperative_work& work) {
    // What was accepted waits for the first write of the file it goes in too.
    runtime::monotonic_duration cut_took;
    if (!head_takes_next()) {
        const auto began = providers_.deadlines.now();
        if (const auto begun = co_await cut(work); !begun) {
            fail(begun);
            co_return;
        }
        cut_took = since(began);
    }
    const auto position = head().end;
    const journal_room here{
      config_.alignment.bytes().value(),
      position.value(),
      records_end(),
      next_file_};
    const auto most = std::min(config_.cohort_bytes.value(), here.left());
    std::uint64_t bytes = 0;
    while (!accepted_.empty()) {
        auto& batch = accepted_.front();
        if (here.padded(bytes + batch.record_bytes_) > most) break;
        bytes += batch.record_bytes_;
        accepted_.pop_front();
        writing_.push_back(batch);
        if (batch.durability_ == journal_durability::now)
            --awaited_;
        else
            unhurried_bytes_ -= batch.record_bytes_;
        for (auto& change : batch.changes_)
            change.writing = true;
    }
    auto data = co_await encode(here.padded(bytes), work);
    if (!data) {
        fail(data.error());
        co_return;
    }
    const auto size = data->size();
    // Room is counted from here on as if the write were done: nothing else goes
    // where it does.
    head().end = *position.checked_add(size);
    recount_room();
    admit_waiting();
    const auto began = providers_.deadlines.now();
    // Nothing in a file begun is reported before the one it follows names it.
    const auto [written, sealed] = co_await seastar::coroutine::all(
      [&] { return write_durably(head().file, position, std::move(*data)); },
      [&] {
          if (!cutting_)
              return seastar::make_ready_future<runtime::result<void>>();
          const auto& left = run_[run_.size() - 2];
          return write_alone(
            left.file,
            left.incarnation,
            journal_seal{head().sequence, head().header},
            left.end,
            left.end);
      });
    fail(written);
    fail(sealed);
    cutting_ = false;
    if (failure_.failed()) co_return;
    const auto took = since(began).checked_add(cut_took).value_or(cut_took);
    statistics_.write_nanoseconds += took.nanoseconds();
    if (providers_.slow_write && took > runtime::duration_of(slow_write_after))
        providers_.slow_write(took);
    ++statistics_.writes;
    statistics_.written_bytes += size.value();
    statistics_.records += std::exchange(records_encoded_, 0);
    statistics_.entries += std::exchange(entries_encoded_, 0);
    // Nothing suspends between the last look and the report: a batch accepted
    // in between would go on from entries that are no longer at hand.
    while (auto* change = unchained_on_write()) {
        const auto told = co_await chain_in_write(*change, work);
        if (!told) {
            fail(told.error());
            co_return;
        }
        change->previous = *told;
        --unchained_;
    }
    // Another owner of the device's may have met its failure since.
    if (auto proof = storage::latch_proof(providers_.latch); !proof) {
        fail(proof);
        co_return;
    }
    report();
    uncertified_ = true;
    admit_waiting();
    expect_quiet();
    tell_need();
}

void journal::expect_quiet() noexcept {
    static_cast<void>(quiet_.cancel());
    quiet_due_ = false;
    if (write_due() || closing_) return;
    const auto& deadlines = providers_.deadlines;
    const auto at = deadlines.now().checked_add(
      runtime::duration_of(quiet_spell));
    if (
      !at
      || deadlines.arm(quiet_, *at, runtime::deadline_wheel::precision::exact)
           == runtime::deadline_wheel::insertion::due)
        quiet_due_ = true;
}

seastar::future<> journal::certify() {
    quiet_due_ = false;
    const auto unit = config_.alignment.bytes().value();
    const auto written = co_await write_alone(
      head().file,
      head().incarnation,
      journal_footer{start_number_},
      runtime::file_position{records_end() + footer_ * unit},
      head().end);
    fail(written);
    if (failure_.failed()) co_return;
    footer_ = (footer_ + 1) % journal_footers;
    uncertified_ = false;
    ++statistics_.certified;
}

seastar::future<runtime::result<void>> journal::write_durably(
  std::uint32_t file,
  runtime::file_position position,
  bytes::fragmented_buffer data) {
    // Whoever writes may have waited while the fiber beside it failed.
    if (failure_.failed()) co_return storage::detail::settled(failure_);
    const auto size = data.size();
    const auto written = storage::latched(
      providers_.latch,
      co_await files_[file].file.write(position, std::move(data)));
    if (!written) co_return runtime::failure(written.error());
    if (*written != size) co_return refused(errc::io_failure);
    co_return storage::latch_proof(providers_.latch);
}

seastar::future<runtime::result<void>> journal::write_alone(
  std::uint32_t file,
  journal_incarnation_id incarnation,
  const journal_fixed_record& record,
  runtime::file_position position,
  runtime::file_position certified_end) {
    auto out = gathering(config_.alignment.bytes().value());
    const auto put = append_journal_record(
      out,
      record,
      context_of(incarnation),
      position,
      {.ends_write = true, .certified_end = certified_end},
      codec::limits::defaults());
    if (!put) co_return refused(put.error().code());
    co_return co_await write_durably(file, position, out.finish().value());
}

seastar::future<runtime::result<void>>
journal::cut(codec::cooperative_work& work) {
    const auto file = free_.front();
    free_.erase(free_.begin());
    cutting_ = true;
    const auto sequence = head().sequence + 1;
    run_.push_back(
      {.file = file,
       .sequence = sequence,
       .incarnation = providers_.mint(),
       .header = codec::immutable_object_digest{codec::content_digest{}},
       .end = runtime::file_position{next_file_.begun}});
    footer_ = 0;
    recount_room();
    // No file is given back before the cut ends, so neither moves.
    auto& into = run_.back();
    const auto done = co_await write_first(into, *std::prev(&into), work);
    if (!done) co_return done;
    ++statistics_.cuts;
    recount_room();
    admit_waiting();
    co_return done;
}

seastar::future<runtime::result<void>> journal::write_first(
  journal_use& into, const journal_use& before, codec::cooperative_work& work) {
    const auto unit = config_.alignment.bytes().value();
    const auto most = config_.cohort_bytes.value();
    const auto file = context_of(into.incarnation);
    const auto policy = codec::limits::defaults();
    // A group with no state is nobody's yet.
    const auto held = [this](auto at) {
        while (at != groups_.end() && !at->second->state())
            ++at;
        return at;
    };
    // Its parts are written one after another, whole units each.
    auto out = gathering(most);
    std::uint64_t begin = 0;
    const auto stamps = [](bool last) {
        return journal_stamps{.ends_write = last, .certified_end = {}};
    };
    auto at = held(groups_.begin());
    const auto header = append_journal_file_header(
      out,
      {.sequence = into.sequence,
       .capacity = files_[into.file].capacity,
       .predecessor
       = journal_predecessor{before.incarnation, before.end, before.header},
       .start_number = start_number_},
      file,
      runtime::file_position{},
      stamps(at == groups_.end()),
      policy);
    if (!header) co_return refused(header.error().code());
    into.header = *header;
    while (at != groups_.end()) {
        const auto id = at->first;
        const auto next = held(std::next(at));
        const bool last = next == groups_.end();
        const auto put = append_journal_record(
          out,
          at->second->summary(),
          file,
          runtime::file_position{begin + out.size().value()},
          stamps(last),
          policy);
        if (!put) co_return refused(put.error().code());
        if (last) break;
        if (
          out.size().value() + journal_summary_bytes_max.value() + unit
          > most) {
            auto whole = out.finish().value();
            const auto size = whole.size().value();
            const auto part = size / unit * unit;
            auto rest = whole.share(byte_count{part}, byte_count{size - part});
            auto full = whole.share(byte_count{}, byte_count{part});
            whole = {};
            if (!rest || !full) co_return refused(errc::resource_exhausted);
            const auto written = co_await write_durably(
              into.file, runtime::file_position{begin}, std::move(*full));
            if (!written) co_return written;
            begin += part;
            out = gathering(most);
            for (const auto piece : *rest)
                if (!out.append({piece.data(), piece.size()}))
                    co_return refused(errc::resource_exhausted);
        }
        if (auto ready = co_await work.checkpoint(); !ready)
            co_return refused(ready.error().code());
        // Groups that nobody made may have come and gone.
        at = held(groups_.upper_bound(id));
    }
    into.end = runtime::file_position{begin + out.size().value()};
    co_return co_await write_durably(
      into.file, runtime::file_position{begin}, out.finish().value());
}

bool journal::needs(
  const group_log& group, const journal_use& file) const noexcept {
    // Whatever goes on from an entry lies after it, so a group's first record
    // is its oldest.
    const auto* first = group.first_record();
    return first && first->value.file == sequence_end(file.sequence);
}

void journal::give_back_files() noexcept {
    while (!cutting_ && run_.size() > 1 && pins_[run_.front().file] == 0) {
        const auto& oldest = run_.front();
        if (holds_oldest_ && needs(*holds_oldest_, oldest)) return;
        const auto holder = std::ranges::find_if(
          groups_,
          [&](const auto& held) { return needs(*held.second, oldest); });
        if (holder != groups_.end()) {
            holds_oldest_ = holder->second;
            return;
        }
        holds_oldest_ = nullptr;
        dirty_.push_back(oldest.file);
        run_.erase(run_.begin());
        given_back_.signal();
    }
}

void journal::unpinned() noexcept {
    give_back_files();
    // The writer may have waited for a file that some group still needs.
    if (free_.empty()) changed_.signal();
    tell_need();
}

seastar::future<> journal::zero_files() {
    codec::cooperative_work work{codec::limits::defaults(), stop_zeroing_};
    try {
        while (!stop_zeroing_.abort_requested() && !failure_.failed()) {
            if (dirty_.empty()) {
                co_await given_back_.when();
                continue;
            }
            const auto zeroed = co_await zero_file(dirty_.front(), work);
            if (!zeroed) {
                // The next start begins it again.
                if (
                  !stop_zeroing_.abort_requested()
                  || zeroed.error().code() != errc::aborted)
                    fail(zeroed);
                break;
            }
            free_.push_back(dirty_.front());
            dirty_.erase(dirty_.begin());
            ++statistics_.zeroed;
            admit_waiting();
            changed_.signal();
            tell_need();
        }
    } catch (...) {
        fail(std::current_exception());
    }
    // The writer may wait for a file that will not come.
    changed_.signal();
}

seastar::future<runtime::result<void>>
journal::zero_file(std::uint32_t file, codec::cooperative_work& work) {
    // Three writes, each durable before the next. The first block is written
    // over first, so that no start takes a file that has lost its seal for the
    // head; it is zeroed last, so that a file that begins with zeros is zeros.
    const auto unit = config_.alignment.bytes().value();
    const auto retired = co_await write_alone(
      file,
      providers_.mint(),
      journal_seal{head().sequence + 1, head().header},
      runtime::file_position{},
      runtime::file_position{});
    if (!retired) co_return retired;
    for (const auto& [begin, end] :
         {std::pair{unit, files_[file].capacity.value()},
          std::pair{std::uint64_t{0}, unit}}) {
        const auto zeroed = storage::latched(
          providers_.latch,
          co_await storage::detail::zero_fill(
            files_[file].file, *providers_.zeros, begin, end, work));
        if (!zeroed) co_return zeroed;
        if (auto proof = storage::latch_proof(providers_.latch); !proof)
            co_return proof;
    }
    co_return runtime::result<void>{};
}

bytes::fragmented_buffer_builder journal::gathering(std::uint64_t most) const {
    // Whole pieces that the file takes as they are, a small write's its own
    // size.
    const auto fragment = std::min(byte_count{most}, fragment_);
    const auto fragments = (most + fragment.value() - 1) / fragment.value();
    return bytes::fragmented_buffer_builder{
      {.initial_fragment_bytes = fragment,
       .max_fragment_bytes = fragment,
       .max_total_bytes = byte_count{most},
       .max_retained_bytes = byte_count{fragments * fragment.value()},
       .max_fragments = static_cast<std::size_t>(fragments)}};
}

const journal_use& journal::use_of(const record_place& place) const noexcept {
    return run_[place_in_run(place, run_.front().sequence)];
}

std::uint64_t journal::records_end() const noexcept {
    return journal_records_end(
      files_[head().file].capacity, config_.alignment.bytes());
}

// One write as its records are gathered.
struct journal::encoding final {
    bytes::fragmented_buffer_builder out;
    journal_file_context file;
    runtime::file_position begin;
    // Of its changes, those not wholly encoded.
    std::uint64_t left{0};

    [[nodiscard]] runtime::file_position position() const noexcept {
        return *begin.checked_add(out.size());
    }
    // Nothing before the write is in doubt: it was issued once all of it was
    // durable.
    [[nodiscard]] journal_stamps stamps() const noexcept {
        return {.ends_write = left == 0, .certified_end = begin};
    }
};

seastar::future<runtime::result<bytes::fragmented_buffer>>
journal::encode(std::uint64_t most, codec::cooperative_work& work) {
    encoding into{
      .out = gathering(most),
      .file = context_of(head().incarnation),
      .begin = head().end};
    for (const auto& batch : writing_)
        into.left += batch.changes_.size();
    for (auto& batch : writing_) {
        for (auto& change : batch.changes_) {
            if (auto ready = co_await work.checkpoint(); !ready)
                co_return refused(ready.error().code());
            if (auto done = encode_fixed(into, change); !done)
                co_return runtime::failure(done.error());
            const auto* append = std::get_if<appended_entries>(&change.what);
            while (append && change.entries_encoded != append->entries.size()) {
                const auto done = co_await encode_entries(into, change, work);
                if (!done) co_return runtime::failure(done.error());
            }
        }
    }
    auto whole = into.out.finish();
    if (!whole) co_return refused(errc::invariant_violation);
    co_return std::move(*whole);
}

runtime::result<void>
journal::encode_fixed(encoding& into, journal_change& change) {
    const auto put = [&](const journal_fixed_record& record) {
        ++records_encoded_;
        const auto done = append_journal_record(
          into.out,
          record,
          into.file,
          into.position(),
          into.stamps(),
          codec::limits::defaults());
        return done ? runtime::result<void>{} : refused(done.error().code());
    };
    auto& group = *change.group;
    if (change.opens)
        if (
          auto done = put(hard_state_record{group.id(), group.opening()});
          !done)
            return done;
    return std::visit(
      [&]<typename T>(T& what) -> runtime::result<void> {
          if constexpr (std::same_as<T, appended_entries>) {
              return {};
          } else {
              --into.left;
              if constexpr (std::same_as<T, hard_state>) {
                  return put(hard_state_record{group.id(), what});
              } else if constexpr (std::same_as<T, marked_snapshot>) {
                  if (what->kind == snapshot_marker_kind::installed)
                      group.encoded(what->chain);
                  // Lent, not copied: an accepted batch allocates nothing.
                  journal_fixed_record record{std::move(*what)};
                  const auto done = put(record);
                  *what = std::move(std::get<snapshot_marker>(record));
                  return done;
              } else {
                  return put(what);
              }
          }
      },
      change.what);
}

namespace {
bool appends(const journal_change& change) noexcept {
    return std::holds_alternative<appended_entries>(change.what);
}
std::span<const journal_entry_view>
entries_of(const journal_change& change) noexcept {
    return std::get<appended_entries>(change.what).entries;
}
// The accepted change of the same group whose entries go on from the last of
// `change`'s, in the same write.
journal_change* following(journal_change& change) noexcept {
    auto& pending = change.group->pending();
    const auto next = std::next(pending.iterator_to(change));
    return next != pending.end() && next->writing && appends(*next)
               && !next->replaces && !next->opens && !change.carries()
             ? &*next
             : nullptr;
}
// The newest change before `change` whose entries hold the one before its
// first.
journal_change* preceding(journal_change& change) noexcept {
    auto& pending = change.group->pending();
    for (auto at = pending.iterator_to(change); at != pending.begin();) {
        --at;
        if (appends(*at) && at->first < change.first) return &*at;
    }
    return nullptr;
}
} // namespace

seastar::future<runtime::result<void>> journal::encode_entries(
  encoding& into, journal_change& change, codec::cooperative_work& work) {
    auto& group = *change.group;
    const log_index first{change.first.value() + change.entries_encoded};
    if (change.entries_encoded == 0 && change.replaces && !change.previous) {
        const auto told = co_await chain_in_write(change, work);
        if (!told) co_return runtime::failure(told.error());
        change.previous = *told;
        --unchained_;
    }
    const auto before = change.entries_encoded == 0 && change.replaces
                          ? *change.previous
                          : group.encoded_chain();
    views_.clear();
    auto* last = &change;
    for (;;) {
        const auto rest = entries_of(*last).subspan(last->entries_encoded);
        const auto part = rest.first(
          std::min(rest.size(), journal_record_entries_max - views_.size()));
        views_.insert(views_.end(), part.begin(), part.end());
        last->entries_encoded += static_cast<std::uint32_t>(part.size());
        if (part.size() != rest.size()) break;
        --into.left;
        auto* next = views_.size() == journal_record_entries_max
                       ? nullptr
                       : following(*last);
        if (!next) break;
        last = next;
    }
    const auto position = into.position();
    const auto size = into.out.size();
    const auto chain = co_await append_journal_entries(
      into.out,
      group.id(),
      first,
      before,
      views_,
      into.file,
      position,
      into.stamps(),
      work);
    if (!chain) co_return refused(chain.error().code());
    // What is carried is the group's log, or it went bad since it was read.
    if (
      change.carries() && change.entries_encoded == entries_of(change).size()
      && *chain != group.last_chain())
        co_return refused(errc::corrupt_data);
    auto unpadded = journal_entries_record_bytes;
    for (const auto& view : views_)
        unpadded += journal_entry_bytes(view.data->size().value());
    const auto bytes = into.out.size().value() - size.value();
    auto& place = *change.records[change.records_begun++];
    place.from = first;
    place.value = {
      .file = sequence_end(head().sequence),
      .padding = static_cast<std::uint16_t>(bytes - unpadded),
      .bytes = static_cast<std::uint32_t>(bytes),
      .position = position,
      .before = before};
    group.encoded(*chain);
    if (last->entries_encoded == entries_of(*last).size()) last->chain = *chain;
    ++records_encoded_;
    entries_encoded_ += views_.size();
    co_return runtime::result<void>{};
}

seastar::future<runtime::result<entry_chain>>
journal::chain_in_write(journal_change& change, codec::cooperative_work& work) {
    auto* holds = preceding(change);
    const record_history::place* record = nullptr;
    while (holds) {
        // Of the records begun in it, the last that begins before `change`.
        for (auto i = holds->records_begun; i-- != 0;) {
            if (holds->records[i]->from < change.first) {
                record = holds->records[i].get();
                break;
            }
        }
        if (record) break;
        // The record that its first entries are in begins in an earlier change.
        holds = preceding(*holds);
    }
    KWAQUE_INVARIANT(
      invariant_id{"KQ-JOURNAL-CHAIN-WRITTEN"},
      record != nullptr,
      "entries replace others whose record is not in the write");
    views_.clear();
    auto count = change.first.value() - record->from.value();
    auto skip = record->from.value() - holds->first.value();
    for (; count != 0; holds = following(*holds), skip = 0) {
        const auto rest = entries_of(*holds).subspan(skip);
        const auto part = rest.first(std::min<std::size_t>(rest.size(), count));
        views_.insert(views_.end(), part.begin(), part.end());
        count -= part.size();
        if (count == 0) break;
    }
    const auto chain = co_await fold_journal_entries(
      views_, record->from, record->value.before, work);
    if (!chain) co_return refused(chain.error().code());
    co_return *chain;
}

journal_change* journal::unchained_on_write() noexcept {
    if (unchained_ == 0) return nullptr;
    for (auto& batch : accepted_) {
        for (auto& change : batch.changes_) {
            if (!appends(change) || !change.replaces || change.previous)
                continue;
            const auto* holds = preceding(change);
            if (holds && holds->writing) return &change;
        }
    }
    return nullptr;
}

void journal::report() noexcept {
    while (!writing_.empty()) {
        auto& batch = writing_.front();
        writing_.pop_front();
        for (auto& change : batch.changes_) {
            auto& group = change.group;
            history_held_ -= group->settle(change).value();
            const bool drops = !appends(change)
                               && !std::holds_alternative<hard_state>(
                                 change.what);
            if (drops && !group->trimming) {
                group->trimming = true;
                trimming_.push_back(group);
            }
            // Its number may be another replica's from now on.
            if (!group->state()) groups_.erase(group->id());
        }
        ++statistics_.batches;
        batch.state_ = journal_batch::state::ended;
        batch.reported_.set_value(runtime::result<void>{});
    }
    give_back_files();
}

void journal::trim() noexcept {
    if (trimming_.empty()) return;
    auto& group = *trimming_.back();
    byte_count freed;
    if (group.trim(trimmed_at_once, freed)) {
        group.trimming = false;
        trimming_.pop_back();
    }
    history_held_ -= freed.value();
    if (freed.value() != 0) admit_waiting();
    if (trimming_.empty()) tell_need();
}

void journal::fail_accepted() noexcept {
    const auto why = storage::detail::settled(failure_);
    for (auto* list : {&writing_, &accepted_}) {
        while (!list->empty()) {
            auto& batch = list->front();
            list->pop_front();
            for (auto& change : batch.changes_)
                change.group->abandon(change);
            batch.state_ = journal_batch::state::ended;
            batch.reported_.set_value(why);
        }
    }
    awaited_ = unhurried_bytes_ = unchained_ = 0;
}

seastar::future<runtime::result<journal_entries>> journal::read_record(
  const group_log& group,
  record_place place,
  record_read_size size,
  codec::cooperative_work& work) {
    // Its file stays what it is until the last read of it.
    const auto use = use_of(place);
    const pin held{*this, use.file};
    co_return co_await read_entries_record(
      files_[use.file].file,
      context_of(use.incarnation),
      group.id(),
      place,
      size,
      fragment_,
      work);
}

seastar::future<runtime::result<void>>
journal::read_chain(journal_change& change) {
    const auto& group = *change.group;
    const auto first = *std::get<appended_entries>(change.what).first;
    const auto* record = group.chain_before(first).inside;
    const auto from = record->from;
    const auto place = record->value;
    const auto at = group.replacements();
    seastar::abort_source never;
    codec::cooperative_work work{codec::limits::defaults(), never};
    try {
        const auto size = record_read_size::of(
          *providers_.budget,
          place.position.value(),
          place.bytes,
          fragment_,
          config_.alignment);
        if (!size) co_return runtime::failure(size.error());
        const auto held = providers_.budget->try_reserve(size->bytes());
        if (!held) co_return runtime::failure(held.error());
        const auto read = co_await read_record(group, place, *size, work);
        if (!read) co_return runtime::failure(read.error());
        if (read->first_index() > from || first > next(read->last_index()))
            co_return refused(errc::corrupt_data);
        const auto chain = co_await fold_journal_entries(
          *read,
          static_cast<std::size_t>(from.value() - read->first_index().value()),
          static_cast<std::size_t>(first.value() - from.value()),
          place.before,
          work);
        if (!chain) co_return refused(chain.error().code());
        change.previous = *chain;
        change.read_at = at;
    } catch (const std::bad_alloc&) {
        co_return refused(errc::resource_exhausted);
    }
    co_return runtime::result<void>{};
}

seastar::future<runtime::result<journal_read>> journal::entries(
  group_log_ptr group,
  log_index first,
  log_index end,
  byte_count most,
  storage::workload_budget& budget,
  codec::cooperative_work& work) {
    assert_current();
    auto holder = operations_.try_hold();
    if (!holder) co_return refused(errc::closed);
    if (first.value() == 0 || end < first)
        co_return refused(errc::invalid_argument);
    journal_read out;
    if (first < group->first_index()) out.end = journal_read_end::compacted;
    if (end > next(group->last_index()))
        out.end = journal_read_end::unavailable;
    if (out.end != journal_read_end::read) co_return out;
    const auto at = group->replacements();
    std::uint64_t bytes = 0;
    try {
        // A compaction may pass the rest while a record is read.
        for (auto index = first;
             index < end && index >= group->first_index();) {
            if (index != first && bytes >= most.value()) break;
            const auto* record = group->records().at_or_before(index);
            const auto* after = group->records().after(index);
            const auto from = record->from;
            const auto place = record->value;
            const auto limit = after ? std::min(end, after->from) : end;
            const auto size = record_read_size::of(
              budget,
              place.position.value(),
              place.bytes,
              fragment_,
              config_.alignment);
            if (!size) co_return runtime::failure(size.error());
            auto held = budget.try_reserve(answered(*size));
            if (!held) {
                if (index != first) break;
                co_return runtime::failure(held.error());
            }
            auto read = co_await read_record(*group, place, *size, work);
            if (group->replacements() != at) {
                out = {};
                out.end = journal_read_end::replaced;
                co_return out;
            }
            if (!read) co_return runtime::failure(read.error());
            if (read->first_index() > from || next(read->last_index()) < limit)
                co_return refused(errc::corrupt_data);
            if (!out.held)
                out.held = std::move(*held);
            else if (auto taken = out.held->adopt(std::move(*held)); !taken)
                co_return runtime::failure(taken.error());
            for (; index < limit; index = next(index)) {
                const auto& entry
                  = read
                      ->entries()[index.value() - read->first_index().value()];
                bytes += journal_entry_head_bytes + entry.head.bytes;
                if (index != first && bytes > most.value()) co_return out;
                auto data = read->data(entry);
                if (!data) co_return refused(errc::corrupt_data);
                out.entries.push_back(
                  {entry.head.term, entry.head.kind, std::move(*data)});
            }
        }
    } catch (const std::bad_alloc&) {
        co_return refused(errc::resource_exhausted);
    }
    co_return out;
}

} // namespace kwaque::raft
