#include "src/raft/journal.h"

#include "src/base/allocation.h"
#include "src/base/error.h"
#include "src/base/invariant.h"
#include "src/bytes/fragmented_buffer_builder.h"
#include "src/bytes/fragmented_buffer_parser.h"
#include "src/codec/limits.h"
#include "src/storage/local_paths.h"
#include "src/storage/local_publication.h"
#include "src/storage/zero_fill.h"

#include <seastar/core/coroutine.hh>
#include <seastar/core/with_scheduling_group.hh>
#include <seastar/coroutine/maybe_yield.hh>

#include <algorithm>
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
constexpr log_index next(log_index index) noexcept {
    return log_index{index.value() + 1};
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
// What a snapshot is published by.
constexpr byte_count snapshot_piece = snapshot_page_bytes_max;

// A batch of entries for two groups leaves its driver room in its slot.
static_assert(
  sizeof(journal_batch) + 2 * sizeof(journal_change)
  <= proposal_slot_bytes.value() - 256);

// A file's last blocks, each written over in place.
constexpr std::uint64_t footers = 3;
// Unhurried batches start a write of their own past this.
constexpr std::uint64_t unhurried_bytes_max = 64_KiB;
// Places of each of a group's histories dropped between two writes.
constexpr std::size_t trimmed_at_once = 1024;

// What reading a record holds beside its bytes and its entries' places: the
// lists of its pieces and the counts their shares keep.
constexpr byte_count read_lists{8_KiB};
// The bytes an entry's head takes in its record.
constexpr std::uint64_t entry_head_bytes = 16;

} // namespace

// What reading `bytes` from `position` on takes, in pieces that each end at a
// multiple of `piece`, the most one allocation is charged for.
struct journal::read_size final {
    std::uint64_t pieces{0};
    // Of the pieces as the device is read, and of what is decoded of them.
    byte_count data, metadata;
    // The most entries there may be.
    std::uint64_t entries{0};
    [[nodiscard]] byte_count bytes() const noexcept {
        return byte_count{data.value() + metadata.value()};
    }
    // And of an answer that keeps them, in a list that grows by doubling.
    [[nodiscard]] byte_count answered() const noexcept {
        return byte_count{
          bytes().value() + 2 * entries * sizeof(journal_entry)};
    }
};
runtime::result<journal::read_size> journal::size_of_read(
  const storage::workload_budget& budget,
  std::uint64_t position,
  std::uint64_t bytes,
  byte_count whole_piece,
  storage::storage_alignment alignment) {
    const auto piece = whole_piece.value(), unit = alignment.bytes().value();
    read_size size;
    const auto end = position + bytes;
    std::uint64_t data = 0;
    for (auto at = position; at != end; ++size.pieces) {
        const auto next = std::min(end, (at / piece + 1) * piece);
        const auto read = budget.allocation_charge(
          byte_count{(next + unit - 1) / unit * unit - at / unit * unit});
        if (!read) return runtime::failure(read.error());
        data += read->value();
        at = next;
    }
    size.data = byte_count{data};
    size.entries = std::min<std::uint64_t>(
      journal_record_entries_max, bytes / entry_head_bytes);
    const auto places = budget.allocation_charge(
      byte_count{
        std::max<std::uint64_t>(size.entries, 1)
        * sizeof(journal_entry_place)});
    if (!places) return runtime::failure(places.error());
    size.metadata = byte_count{places->value() + read_lists.value()};
    return size;
}

struct journal::standing final {
    // Of a write's buffers and of what the runtime stages.
    byte_count fragment;
    byte_count bytes;
};

runtime::result<journal::standing> journal::standing_of(
  const storage::workload_budget& budget, const journal_config& config) {
    const auto unit = config.alignment.bytes().value();
    const auto cohort = config.cohort_bytes.value();
    const auto file = config.file_bytes.value();
    if (
      config.files == 0 || config.groups == 0 || config.pending_proposals == 0
      || cohort == 0 || cohort % unit != 0
      || config.cohort_bytes > journal_payload_bytes_max
      || file % unit != 0
      // A cut's first write, a write and a seal, before the footers.
      || file < 2 * unit + cohort + (footers + 1) * unit
      || config.pending_proposal_bytes < config.cohort_bytes
      || config.history_bytes < least_history(config))
        return refused(errc::invalid_argument);
    const auto fragment = storage::largest_chargeable(
      budget, config.alignment.bytes());
    if (!fragment) return runtime::failure(fragment.error());
    const auto fragments = (cohort + fragment->value() - 1) / fragment->value();
    std::uint64_t total = config.pending_proposal_bytes.value()
                          + freeing_proposal_bytes.value()
                          + writes_in_flight * write_execution.value()
                          + config.files * open_file_bytes.value()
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
    return storage::reservation_units(budget, held->bytes, 1);
}

runtime::result<storage::workload_charge> journal::charge(
  const storage::workload_budget& budget, const journal_config& config) {
    const auto standing = standing_charge(budget, config);
    const auto zeros = storage::zero_chunk::charge(budget);
    const auto publication = storage::local_publish_charge(
      budget, snapshot_piece);
    const auto piece = storage::largest_chargeable(
      budget, config.alignment.bytes());
    if (!piece) return runtime::failure(piece.error());
    // The largest record there is, wherever it begins, and one read of it.
    const auto read = size_of_read(
      budget,
      piece->value() - 1,
      config.cohort_bytes.value(),
      *piece,
      config.alignment);
    if (!read) return runtime::failure(read.error());
    const auto reading = storage::reservation_units(budget, read->answered());
    if (!reading) return runtime::failure(reading.error());
    if (!standing) return runtime::failure(standing.error());
    if (!zeros) return runtime::failure(zeros.error());
    if (!publication) return runtime::failure(publication.error());
    const auto slots = storage::reservation_units(
      budget,
      byte_count{
        (std::uint64_t{config.pending_proposals} + freeing_proposals)
        * proposal_slot_bytes.value()});
    if (!slots) return runtime::failure(slots.error());
    auto total = *standing + *publication + *reading + *slots
                 + storage::workload_charge{*zeros, 1, 0};
    total.tasks += other_reservations;
    total.handles += config.files - 1 + repair_handles;
    return total;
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
  journal_head head,
  std::uint32_t free_files,
  std::vector<journal_entry_view> views) noexcept
  : providers_(std::move(with))
  , config_(config)
  , held_(std::move(held))
  , fragment_(stands.fragment)
  , head_(std::move(head))
  , free_files_(free_files)
  , end_(config.file_bytes.value() - footers * config.alignment.bytes().value())
  , begun_(config.alignment.bytes().value())
  , room_(config.alignment.bytes().value(), end_, begun_, head_.end.value())
  , ordinary_(config.pending_proposal_bytes.value())
  , freeing_(freeing_proposal_bytes.value())
  , views_(std::move(views))
  , writer_(seastar::make_ready_future<>()) {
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

runtime::result<std::unique_ptr<journal>> journal::make(
  providers with,
  journal_config config,
  journal_head& head,
  std::uint32_t free_files) {
    const auto unit = config.alignment.bytes().value();
    const auto end = head.end.value();
    if (
      !with.budget || with.owner.store_wide() || head.incarnation.is_nil()
      || !std::has_single_bit(std::uint64_t{config.ring_size})
      || config.ring_size > vnode_groups_max || end < unit || end % unit != 0
      || end > config.file_bytes.value() - footers * unit)
        return refused(errc::invalid_argument);
    const auto stands = standing_of(*with.budget, config);
    if (!stands) return runtime::failure(stands.error());
    const auto geometry = head.file.geometry();
    if (!geometry) return runtime::failure(geometry.error());
    if (!geometry->supports_disk_alignment(config.alignment.bytes()))
        return refused(errc::invalid_argument);
    if (
      auto limited = head.file.limit_write_allocation(stands->fragment);
      !limited)
        return runtime::failure(limited.error());
    if (
      auto limited = head.file.limit_write_concurrency(write_concurrency);
      !limited)
        return runtime::failure(limited.error());
    try {
        auto held = with.budget->try_reserve(stands->bytes);
        if (!held) return runtime::failure(held.error());
        if (auto handle = held->try_acquire_handles(1); !handle)
            return runtime::failure(handle.error());
        std::vector<journal_entry_view> views;
        views.reserve(journal_record_entries_max);
        return std::unique_ptr<journal>{new journal{
          std::move(with),
          config,
          *stands,
          std::move(*held),
          std::move(head),
          free_files,
          std::move(views)}};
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
    writer_ = seastar::with_scheduling_group(
      providers_.commits, [this]() noexcept -> seastar::future<> {
          try {
              return run();
          } catch (...) {
              failure_.observe(std::current_exception());
              running_.set_value();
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
    co_await std::move(writer_);
    co_await operations_.close();
    try {
        const auto closed = co_await head_.file.close();
        failure_.observe(closed);
    } catch (...) {
        failure_.observe(std::current_exception());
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
    for (const auto& [id, group] : groups_)
        if (group->state()) held.push_back(group);
    return held;
}

runtime::result<void> journal::prepare(journal_batch& batch) {
    try {
        if (auto prepared = batch.prepare(file_context()); !prepared)
            return prepared;
    } catch (const std::bad_alloc&) {
        return refused(errc::resource_exhausted);
    }
    const journal_room alone{
      config_.alignment.bytes().value(), end_, begun_, begun_};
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

bool journal::has_room(
  const journal_batch& batch, const lane& in) const noexcept {
    auto placed = room_;
    placed.place(batch.bytes());
    return placed.files() + std::uint64_t{in.files_kept} <= free_files_
           && history_held_ + batch.places_charge_.value() <= in.history_limit;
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
            if (!has_room(*first.batch, *in)) break;
            // Its group may have left, or changed, while it waited.
            const auto taken = check(*first.batch);
            if (taken) accept(*first.batch);
            static_cast<void>(first.tell(taken));
        }
    }
}

void journal::end_waiting() noexcept {
    for (auto* in : {&freeing_, &ordinary_}) {
        in->units.broken(errc::closed);
        while (!in->waiting.empty())
            static_cast<void>(in->waiting.front().tell(refused(errc::closed)));
    }
}

void journal::recount_room() noexcept {
    room_ = journal_room{
      config_.alignment.bytes().value(), end_, begun_, head_.end.value()};
    for (const auto& batch : accepted_)
        room_.place(batch.record_bytes_);
}

seastar::future<runtime::result<void>> journal::propose(
  journal_batch& batch,
  journal_lane which,
  seastar::abort_source* abort,
  const runtime::deadlines_handle* deadlines,
  std::optional<runtime::monotonic_time> deadline) {
    assert_current();
    auto holder = operations_.try_hold();
    if (!holder || !admits()) co_return refused(errc::closed);
    if (deadline && !deadlines) co_return refused(errc::invalid_argument);
    // A wait that is given what it waits for at once looks at neither.
    const auto ended = [&]() -> runtime::result<void> {
        if (!admits()) return refused(errc::closed);
        if (abort && abort->abort_requested())
            return runtime::failure(runtime::ended_by(*abort));
        if (deadline && deadlines->now() >= *deadline)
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
                                      units, abort, *deadlines, *deadline)
                                  : co_await in.units.wait(units, abort);
    if (!granted) co_return granted;
    batch.units_ = runtime::unit_queue::units{in.units, units};
    if (auto late = ended(); !late) {
        batch.release_units();
        co_return late;
    }
    if (in.waiting.empty() && has_room(batch, in)) {
        const auto taken = check(batch);
        if (taken)
            accept(batch);
        else
            batch.release_units();
        co_return taken;
    }
    lane_wait waits{batch};
    waits.on_departure(
      [](runtime::waiter<void>&, void* self) noexcept {
          static_cast<journal*>(self)->admit_waiting();
      },
      this);
    const auto accepted = co_await waits.enlist(
      in.waiting, abort, deadlines, deadline);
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
            failure_.observe(read.error());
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
            if (write_due()) {
                co_await write_next(work);
            } else if (!trimming_.empty()) {
                co_await seastar::coroutine::maybe_yield();
            } else if (closing_) {
                break;
            } else {
                co_await changed_.when();
            }
        }
    } catch (...) {
        failure_.observe(std::current_exception());
    }
    if (failure_.failed()) {
        end_waiting();
        fail_accepted();
    }
}

seastar::future<> journal::write_next(codec::cooperative_work& work) {
    const auto position = head_.end;
    const journal_room here{
      config_.alignment.bytes().value(), end_, begun_, position.value()};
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
    if (writing_.empty()) {
        // The head is full, and no file follows it.
        failure_.observe(journal_error(errc::resource_exhausted));
        co_return;
    }
    auto data = co_await encode(here.padded(bytes), work);
    if (!data) {
        failure_.observe(data.error());
        co_return;
    }
    const auto size = data->size();
    // Room is counted from here on as if the write were done: nothing else goes
    // where it does.
    head_.end = *position.checked_add(size);
    recount_room();
    admit_waiting();
    const auto written = storage::latched(
      providers_.latch, co_await head_.file.write(position, std::move(*data)));
    if (!written)
        failure_.observe(written.error());
    else if (*written != size)
        failure_.observe(journal_error(errc::io_failure));
    else
        failure_.observe(storage::latch_proof(providers_.latch));
    if (failure_.failed()) co_return;
    ++statistics_.writes;
    statistics_.written_bytes += size.value();
    statistics_.records += std::exchange(records_encoded_, 0);
    statistics_.entries += std::exchange(entries_encoded_, 0);
    // Nothing suspends between the last look and the report: a batch accepted
    // in between would go on from entries that are no longer at hand.
    while (auto* change = unchained_on_write()) {
        const auto told = co_await chain_in_write(*change, work);
        if (!told) {
            failure_.observe(told.error());
            co_return;
        }
        change->previous = *told;
        --unchained_;
    }
    report();
    admit_waiting();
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
    // Whole pieces that the file takes as they are, a small write's its own
    // size.
    const auto fragment = std::min(byte_count{most}, fragment_);
    const auto fragments = (most + fragment.value() - 1) / fragment.value();
    encoding into{
      .out = bytes::fragmented_buffer_builder{
        {.initial_fragment_bytes = fragment,
         .max_fragment_bytes = fragment,
         .max_total_bytes = byte_count{most},
         .max_retained_bytes = byte_count{fragments * fragment.value()},
         .max_fragments = static_cast<std::size_t>(fragments)}},
      .file = file_context(),
      .begin = head_.end};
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
               && !next->replaces && !next->opens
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
    auto& place = *change.records[change.records_begun++];
    place.from = first;
    place.value = {
      .file = 0,
      .bytes = static_cast<std::uint32_t>(
        into.out.size().value() - size.value()),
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
  const read_size& size,
  codec::cooperative_work& work) {
    const auto window = fragment_.value();
    const auto end = place.position.value() + place.bytes;
    bytes::fragmented_buffer_builder whole{
      {.initial_fragment_bytes = byte_count{1},
       .max_fragment_bytes = byte_count{1},
       .max_total_bytes = byte_count{place.bytes},
       .max_retained_bytes = byte_count{size.pieces * window},
       .max_fragments = static_cast<std::size_t>(size.pieces)}};
    if (!whole.reserve_fragments(item_count{size.pieces}))
        co_return refused(errc::resource_exhausted);
    for (auto at = place.position.value(); at != end;) {
        const auto length = std::min(end, (at / window + 1) * window) - at;
        auto read = co_await head_.file.read(
          runtime::file_position{at}, byte_count{length});
        if (!read) co_return runtime::failure(read.error());
        if (read->data().size().value() != length)
            co_return refused(errc::truncated_data);
        if (!whole.append_buffer(std::move(*read).take_data()))
            co_return refused(errc::resource_exhausted);
        at += length;
    }
    auto data = whole.finish();
    if (!data) co_return refused(errc::resource_exhausted);
    bytes::fragmented_buffer_parser input{std::move(*data)};
    const auto admitted = codec::reserve_decode_input(
      input, work.policy(), {size.bytes(), size.metadata, bytes::charge});
    if (!admitted) co_return refused(admitted.error().code());
    auto decoded = co_await decode_journal_record(
      input,
      {.owner = providers_.owner,
       .file = head_.incarnation,
       .alignment = config_.alignment,
       .position = place.position,
       .group = group.id()},
      *admitted,
      work);
    if (!decoded) co_return refused(decoded.error().code());
    auto* entries = std::get_if<journal_entries>(&decoded->value);
    if (!entries) co_return refused(errc::corrupt_data);
    co_return std::move(*entries);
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
        const auto size = size_of_read(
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
        if (read->first_index() != from || first > next(read->last_index()))
            co_return refused(errc::corrupt_data);
        const auto chain = co_await fold_journal_entries(
          *read,
          0,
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
            const auto size = size_of_read(
              budget,
              place.position.value(),
              place.bytes,
              fragment_,
              config_.alignment);
            if (!size) co_return runtime::failure(size.error());
            auto held = budget.try_reserve(size->answered());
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
            if (read->first_index() != from || next(read->last_index()) < limit)
                co_return refused(errc::corrupt_data);
            if (!out.held)
                out.held = std::move(*held);
            else if (auto taken = out.held->adopt(std::move(*held)); !taken)
                co_return runtime::failure(taken.error());
            for (; index < limit; index = next(index)) {
                const auto& entry
                  = read->entries()[index.value() - from.value()];
                bytes += entry_head_bytes + entry.head.bytes;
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
