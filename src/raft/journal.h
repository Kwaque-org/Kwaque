#pragma once

#include "src/base/units.h"
#include "src/bytes/fragmented_buffer.h"
#include "src/bytes/fragmented_buffer_builder.h"
#include "src/codec/cooperative.h"
#include "src/raft/group_log.h"
#include "src/raft/journal_batch.h"
#include "src/raft/journal_files.h"
#include "src/raft/journal_format.h"
#include "src/raft/journal_room.h"
#include "src/raft/journal_types.h"
#include "src/raft/record_io.h"
#include "src/runtime/deadline_wheel.h"
#include "src/runtime/deadlines.h"
#include "src/runtime/error.h"
#include "src/runtime/file.h"
#include "src/runtime/file_position.h"
#include "src/runtime/first_failure.h"
#include "src/runtime/shard_affinity.h"
#include "src/runtime/time.h"
#include "src/runtime/waiting.h"
#include "src/storage/device_latch.h"
#include "src/storage/local_types.h"
#include "src/storage/workload_budget.h"
#include "src/storage/zero_fill.h"

#include <seastar/core/abort_source.hh>
#include <seastar/core/chunked_vector.hh>
#include <seastar/core/condition-variable.hh>
#include <seastar/core/future.hh>
#include <seastar/core/gate.hh>
#include <seastar/core/scheduling.hh>
#include <seastar/util/noncopyable_function.hh>

#include <boost/intrusive/list.hpp>

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <map>
#include <memory>
#include <optional>
#include <utility>
#include <vector>

namespace kwaque::raft {

// Which proposals a wait for units, room or memory holds back. A lane is first
// come, first served; one that waits never holds back another.
enum class journal_lane : std::uint8_t {
    ordinary,
    // Commands that free space or stop writes, which go on where ordinary ones
    // wait: a journal, or a device, that is full needs them.
    freeing
};

// What a journal needs given back before its proposals would wait for it.
struct journal_needs final {
    // Half its files are in use or more: the entries that hold the oldest are
    // to lie elsewhere, or in a snapshot.
    bool oldest_file{false};
    // Half of what the groups' histories may hold is taken.
    bool histories{false};

    [[nodiscard]] bool any() const noexcept { return oldest_file || histories; }
    bool operator==(const journal_needs&) const = default;
};

// The freeing commands accepted and not yet applied, beside the others.
inline constexpr std::uint32_t freeing_proposals = 256;
inline constexpr byte_count freeing_proposal_bytes{1_MiB};
// What one accepted proposal may take beside its commands and its places in the
// histories: its batch, of entries for two groups at the most, and what its
// driver keeps with it.
inline constexpr byte_count proposal_slot_bytes{1_KiB};
// The driver's part of it.
inline constexpr byte_count driver_slot_bytes{288};

// Of what became durable.
struct journal_statistics final {
    std::uint64_t writes{0}, written_bytes{0};
    std::uint64_t records{0}, entries{0};
    // Files begun, and files given back that are zeros again.
    std::uint64_t cuts{0}, zeroed{0};
    // Quiet seconds, and closes, that a footer certified.
    std::uint64_t certified{0};
    // What the writes took one after another, with the first write of a file
    // where one was begun for them; footers and zeros apart.
    std::uint64_t write_nanoseconds{0};
};
// A write that took longer than this is told.
inline constexpr std::chrono::seconds slow_write_after{1};

struct journal_entry final {
    log_term term;
    entry_kind kind;
    bytes::fragmented_buffer data;
};
enum class journal_read_end : std::uint8_t {
    // Whole, or cut: at the bytes asked for, where the budget holds no more, or
    // where a compaction passed the rest.
    read,
    // The range begins in entries that a snapshot holds.
    compacted,
    // It goes past the last durable entry.
    unavailable,
    // Entries of the group were replaced while it was read.
    replaced
};
struct journal_read final {
    journal_read_end end{journal_read_end::read};
    // From the first index asked for on.
    seastar::chunked_vector<journal_entry> entries;
    // What they are charged, as long as any of their data is held.
    std::optional<storage::workload_reservation> held;
};

// A shard's metadata journal: one log for every group on the shard.
//
// A batch is accepted in one step, after which nothing of the journal's can
// refuse it memory or room, and becomes durable whole. Batches are written in
// the order they were accepted, one gathered synchronized write at a time: what
// is accepted while one is in flight goes into the next, and nothing waits for
// company. The first failure ends the journal: it accepts nothing more, and no
// batch accepted and not reported ever is but with that failure.
//
// When the next batch does not fit the head, a free file is begun: its first
// write is durable, then a seal that names it goes into the old head beside the
// first batches in the new one, and those are reported once both are. So the
// file of any batch reported is named by a durable seal, and a start that does
// not find it knows that it was lost. The oldest file in use is given back once
// no group's first entry lies in it, and is written over with zeros before it
// is used again. None of that makes, renames or unlinks a file, allocates a
// block or flushes one.
//
// A write proves the ones before it durable, and the last one nobody: damage to
// it would read as what a crash leaves. So a second after a report that nothing
// follows, and at a close, a footer of the head says how far the file is
// durable. It takes no room of the log's.
class journal final : public runtime::shard_affine {
public:
    struct providers final {
        storage::workload_budget* budget;
        // The control device's store and this shard.
        storage::local_store_context owner;
        // Shared with every owner on the device: no report follows a failure
        // that any of them met.
        storage::device_latch_ptr latch;
        // Of the commit path. The files given back are zeroed in the budget's.
        seastar::scheduling_group commits;
        // The shard's, which outlive the journal.
        runtime::deadlines_handle deadlines;
        storage::zero_chunk_ptr zeros;
        // An incarnation never used before, for a file's next use.
        seastar::noncopyable_function<journal_incarnation_id() noexcept> mint;
        // Told the first failure once, when nothing more is accepted or
        // written and before anybody who waits is answered. The log is then of
        // no more use to its process: what a failed write left on the device
        // is for a start to find out. It neither closes nor destroys the
        // journal.
        seastar::noncopyable_function<void(
          const runtime::first_failure&) noexcept>
          failed{};
        // Told as a proposal finds no room in the files or in the histories,
        // and once there is room for it again, whether it still waits or not.
        seastar::noncopyable_function<void(bool held) noexcept> held_back{};
        // Told what each write took that was slow, once it is durable.
        seastar::noncopyable_function<void(
          runtime::monotonic_duration) noexcept>
          slow_write{};
    };

    // What make() reserves for the journal's life.
    [[nodiscard]] static runtime::result<storage::workload_charge>
    standing_charge(const storage::workload_budget&, const journal_config&);
    // What entries() holds of a budget for a record of that many bytes,
    // wherever it begins.
    [[nodiscard]] static runtime::result<storage::workload_charge> read_charge(
      const storage::workload_budget&,
      const journal_config&,
      byte_count record);
    // The least history_bytes a journal runs with: twice what the entries of
    // every slot can take, so that half of it is never all theirs, beside what
    // a group at rest holds.
    [[nodiscard]] static byte_count
    least_history(const journal_config&) noexcept;
    // What the places of as many records take as fill every file, a command
    // in each. More would be left over but for a term or a configuration a
    // group.
    [[nodiscard]] static byte_count
    most_history(const journal_config&) noexcept;
    // The least file_bytes, given the largest write and the groups.
    [[nodiscard]] static byte_count
    least_file_bytes(const journal_config&) noexcept;

    // Goes on from `state`, which a start read and repaired. Takes it only when
    // it does: a refusal leaves the files their caller's, to close.
    [[nodiscard]] static runtime::result<std::unique_ptr<journal>>
    make(providers, journal_config, journal_state& state);
    journal(const journal&) = delete;
    journal& operator=(const journal&) = delete;
    journal(journal&&) = delete;
    journal& operator=(journal&&) = delete;
    // Closed, and every batch it accepted destroyed or its units released.
    ~journal();

    // Starts the writer, and the zeroing of files. Nothing is accepted before.
    [[nodiscard]] seastar::future<runtime::result<void>> start();
    // Accepts nothing more: what waits ends closed. Every batch accepted is
    // written and reported, then the files are closed; a start goes on with one
    // that is not all zeros yet. Answers the journal's first failure.
    [[nodiscard]] seastar::future<runtime::result<void>> close();
    [[nodiscard]] const runtime::first_failure& failure() const noexcept {
        return failure_;
    }

    // The group of that number, one with no state where the journal holds none:
    // a hard state makes it. Refused for a number that is not one of this
    // shard's, and past the most groups it holds.
    [[nodiscard]] runtime::result<group_log_ptr> group(group_id);
    // The groups the journal holds, in order, at the time of the call.
    [[nodiscard]] std::vector<group_log_ptr> groups() const;
    // Shows each of them, in order, to a visitor that changes none.
    template<typename Visitor>
    void each_group(Visitor&& show) const {
        for (const auto& [id, group] : groups_)
            if (group->state()) show(group);
    }

    // Waits for units, then for room in the files and the histories, in the
    // proposal's lane, and answers once the batch is accepted. A deadline, an
    // abort or a close before that ends it with nothing written; after that
    // they change nothing. Its entries go after the last accepted one, so their
    // indexes are set as it is accepted. Refused when it is larger than a
    // write, or its group does not take it.
    [[nodiscard]] seastar::future<runtime::result<void>> propose(
      journal_batch&,
      journal_lane,
      seastar::abort_source* abort = nullptr,
      std::optional<runtime::monotonic_time> deadline = std::nullopt);
    // Accepts a batch of a group's own at once: a hard state, a snapshot's
    // marker, a compaction, its cleaning, or entries at a given index. It takes
    // no units and waits for no room, since such batches are what frees both.
    // It waits only where entries begin inside a durable record, for a read of
    // it, or behind an earlier batch that does: such batches are accepted in
    // the order of their calls. That read failing ends the journal, since what
    // was called behind it goes on from entries that are not there. Proposals
    // do not wait behind it: a group whose entries are replaced has none of its
    // own.
    [[nodiscard]] seastar::future<runtime::result<void>> write(journal_batch&);

    // The durable entries of [first, end), as many as `most` bytes hold, each
    // with its head, and at least one if there is any. They come from whole
    // records, each checked, whose memory `budget` holds as long as the answer
    // is kept; it has to hold the first one's.
    [[nodiscard]] seastar::future<runtime::result<journal_read>> entries(
      group_log_ptr,
      log_index first,
      log_index end,
      byte_count most,
      storage::workload_budget& budget,
      codec::cooperative_work& work);

    // Of the start that it goes on from. The entries accepted until the next
    // one are of this term where a group's only voter takes them.
    [[nodiscard]] std::uint64_t start_number() const noexcept {
        return start_number_;
    }
    // The shard's.
    [[nodiscard]] const runtime::deadlines_handle& deadlines() const noexcept {
        return providers_.deadlines;
    }
    // What is to be given back now, a thing at a time: nothing while a file is
    // begun, one given back is still to be zeroed or places given up are still
    // to be dropped, since the last free file holds the records of one such
    // thing only.
    [[nodiscard]] journal_needs needs() const noexcept;
    // What has no room for the proposal that was refused some last, as long as
    // held_back() holds.
    [[nodiscard]] journal_needs short_of() const noexcept;
    // Called where needs() may have become another, or the journal ended.
    void
    on_need(seastar::noncopyable_function<void() noexcept> changed) noexcept {
        need_changed_ = std::move(changed);
    }
    // Whether a write is in flight or due, whose report comes by itself.
    [[nodiscard]] bool writes() const noexcept {
        return !writing_.empty() || write_due();
    }
    // Whether the group's first entry lies in the oldest file in use.
    [[nodiscard]] bool holds_oldest(const group_log& group) const noexcept {
        return run_.size() > 1 && needs(group, run_.front());
    }
    // The most that the entries of a group may take to be carried. Every group
    // carried or snapshotted once fits the least of the files, which was made
    // for a smaller one than is asked for now if it is in use since: those that
    // are carried take half of it, and none more than its share of the whole
    // less the block that its write may leave open.
    [[nodiscard]] std::uint64_t carried_most() const noexcept;
    // The files in use, and those that the next ones are taken from.
    [[nodiscard]] std::size_t files_in_use() const noexcept {
        return run_.size();
    }
    [[nodiscard]] std::size_t files_free() const noexcept {
        return free_.size();
    }
    [[nodiscard]] const journal_statistics& statistics() const noexcept {
        return statistics_;
    }
    // Proposals that wait for units, for room or for memory.
    [[nodiscard]] std::size_t waiting() const noexcept;
    // What the groups' histories hold, and what they may.
    [[nodiscard]] byte_count history_held() const noexcept {
        return byte_count{history_held_};
    }
    [[nodiscard]] byte_count history_limit() const noexcept {
        return config_.history_bytes;
    }

private:
    struct standing;
    struct lane_wait final : runtime::waiter<void> {
        explicit lane_wait(journal_batch& of) noexcept
          : batch(&of) {}
        journal_batch* batch;
    };
    // Of a batch: its records' bytes, and what the histories are charged.
    struct room_wanted final {
        std::uint64_t bytes, places;
    };
    using lane_waits = boost::intrusive::
      list<lane_wait, boost::intrusive::constant_time_size<false>>;
    struct lane final {
        explicit lane(std::uint64_t bytes) noexcept
          : units(static_cast<std::size_t>(bytes)) {}
        runtime::unit_queue units;
        lane_waits waiting;
        // The least a proposal takes, the free files left to others, and what
        // the histories may hold with it.
        std::uint64_t least_units{0}, history_limit{0};
        std::uint32_t files_kept{0};
        // What there was no room for last, until there is again: whether or not
        // anyone still waits for it.
        std::optional<room_wanted> short_of{};
    };
    using batches = boost::intrusive::list<
      journal_batch,
      boost::intrusive::member_hook<
        journal_batch,
        boost::intrusive::list_member_hook<
          boost::intrusive::link_mode<boost::intrusive::normal_link>>,
        &journal_batch::link_>,
      boost::intrusive::constant_time_size<false>>;

    // The quiet second on the shard's deadline wheel.
    struct quiet_entry final : runtime::wheel_entry {
        explicit quiet_entry(journal& owner) noexcept
          : wheel_entry(&ended)
          , of(&owner) {}
        static void ended(runtime::wheel_entry& entry) noexcept {
            auto& of = *static_cast<quiet_entry&>(entry).of;
            of.quiet_due_ = true;
            of.changed_.signal();
        }
        journal* of;
    };

    // A file held against being given back while something of it is read.
    class pin final {
    public:
        pin(journal& of, std::uint32_t file) noexcept
          : of_(&of)
          , file_(file) {
            ++of_->pins_[file_];
        }
        pin(const pin&) = delete;
        pin& operator=(const pin&) = delete;
        pin(pin&&) = delete;
        pin& operator=(pin&&) = delete;
        ~pin() {
            if (--of_->pins_[file_] == 0) of_->unpinned();
        }

    private:
        journal* of_;
        std::uint32_t file_;
    };

    journal(
      providers,
      const journal_config&,
      const standing&,
      storage::workload_reservation held,
      journal_state,
      std::vector<std::uint32_t> pins,
      std::vector<group_log_ptr> trimming,
      std::vector<journal_entry_view> views) noexcept;

    [[nodiscard]] static runtime::result<standing>
    standing_of(const storage::workload_budget&, const journal_config&);
    [[nodiscard]] journal_file_context
    context_of(journal_incarnation_id incarnation) const noexcept {
        return {
          providers_.owner, incarnation, config_.alignment, config_.ring_size};
    }
    [[nodiscard]] journal_use& head() noexcept { return run_.back(); }
    [[nodiscard]] const journal_use& head() const noexcept {
        return run_.back();
    }
    // The file in use that holds a durable record.
    [[nodiscard]] const journal_use& use_of(const record_place&) const noexcept;
    // Where the present head's records and its seal end.
    [[nodiscard]] std::uint64_t records_end() const noexcept;
    [[nodiscard]] lane& of(journal_lane which) noexcept {
        return which == journal_lane::freeing ? freeing_ : ordinary_;
    }
    [[nodiscard]] bool admits() const noexcept {
        return accepting_ && !closing_ && !failure_.failed();
    }

    // Every failure ends the journal, and the first one is told, once nothing
    // more is asked of the device.
    template<typename Failure>
    void fail(Failure&& why) noexcept {
        if (failure_.failed()) return;
        failure_.observe(std::forward<Failure>(why));
        if (!failure_.failed()) return;
        stop_zeroing_.request_abort();
        // Nor what is left of a write that goes to its device in pieces.
        for (auto& file : files_)
            file.file.request_abort();
        given_back_.signal();
        changed_.signal();
        if (providers_.failed) providers_.failed(failure_);
    }

    [[nodiscard]] runtime::result<void> prepare(journal_batch&);
    [[nodiscard]] static runtime::result<void> check(journal_batch&) noexcept;
    [[nodiscard]] static room_wanted wanted_by(const journal_batch&) noexcept;
    // What does not hold as much more.
    [[nodiscard]] journal_needs lacks(room_wanted, const lane&) const noexcept;
    [[nodiscard]] bool
    has_room(room_wanted wanted, const lane& in) const noexcept {
        return !lacks(wanted, in).any();
    }
    void accept(journal_batch&) noexcept;
    // Accepts what waits in the lanes and has room now.
    void admit_waiting() noexcept;
    // Says whether proposals are held back, where that is news.
    void tell_waiting() noexcept;
    void tell_need() noexcept {
        if (need_changed_ && (needs().any() || !admits())) need_changed_();
    }
    void end_waiting() noexcept;
    // Of what the head takes from its end on.
    [[nodiscard]] journal_room room_at_head() const noexcept;
    void recount_room() noexcept;

    // A change whose chain a read must tell first, if there is one.
    [[nodiscard]] static journal_change* unread_of(journal_batch&) noexcept;

    seastar::future<> run();
    [[nodiscard]] bool write_due() const noexcept;
    seastar::future<> write_next(codec::cooperative_work&);
    [[nodiscard]] runtime::monotonic_duration
    since(runtime::monotonic_time began) const noexcept {
        return runtime::monotonic_duration{
          providers_.deadlines.now().nanoseconds() - began.nanoseconds()};
    }
    // Whether the last write is to be certified now.
    [[nodiscard]] bool certificate_due() const noexcept {
        return uncertified_ && (quiet_due_ || closing_);
    }
    // Writes the head's footer that says least over: how far the file is
    // durable. Nothing else is being written by this fiber.
    seastar::future<> certify();
    // Counts the quiet second from now, unless a write follows at once.
    void expect_quiet() noexcept;
    // Begins a free file and makes it the head. The file it leaves is to be
    // sealed beside the next write.
    seastar::future<runtime::result<void>> cut(codec::cooperative_work&);
    // The first write of `into`, after `before`.
    seastar::future<runtime::result<void>> write_first(
      journal_use& into, const journal_use& before, codec::cooperative_work&);
    // Whether the next batch goes into the head, with a block after it.
    [[nodiscard]] bool head_takes_next() const noexcept;
    // Whether no free file will come while nothing is written.
    [[nodiscard]] bool out_of_files() const noexcept;
    // One durable write of a record that is a write of its own.
    seastar::future<runtime::result<void>> write_alone(
      std::uint32_t file,
      journal_incarnation_id,
      const journal_fixed_record&,
      runtime::file_position,
      runtime::file_position certified_end);
    // Writes through a file's own handle, durable when it ends.
    seastar::future<runtime::result<void>> write_durably(
      std::uint32_t file, runtime::file_position, bytes::fragmented_buffer);

    // Gives back the oldest files that no group and no reader needs.
    void give_back_files() noexcept;
    // Nothing reads one of the files any more.
    void unpinned() noexcept;
    [[nodiscard]] bool
    needs(const group_log&, const journal_use&) const noexcept;
    seastar::future<> zero_files();
    seastar::future<runtime::result<void>>
    zero_file(std::uint32_t file, codec::cooperative_work&);
    [[nodiscard]] bytes::fragmented_buffer_builder
    gathering(std::uint64_t most) const;
    struct encoding;
    // The records of writing_, in `most` bytes before the last one's padding.
    seastar::future<runtime::result<bytes::fragmented_buffer>>
    encode(std::uint64_t most, codec::cooperative_work&);
    // The hard state a change opens with, and the change unless it appends.
    runtime::result<void> encode_fixed(encoding&, journal_change&);
    // One record, of the change's entries and of those that go on from them.
    seastar::future<runtime::result<void>>
    encode_entries(encoding&, journal_change&, codec::cooperative_work&);
    // The chain before the first entry of `change`, whose entries go on from
    // one that is in the write being made.
    seastar::future<runtime::result<entry_chain>>
    chain_in_write(journal_change&, codec::cooperative_work&);
    // A change still waiting that goes on from entries just written, whose
    // chain is told while those are at hand.
    [[nodiscard]] journal_change* unchained_on_write() noexcept;
    void report() noexcept;
    // Drops some of what trimming_ holds.
    void trim() noexcept;
    // Tells every accepted batch the journal's failure.
    void fail_accepted() noexcept;

    // The record at `place`, whose memory its caller holds.
    seastar::future<runtime::result<journal_entries>> read_record(
      const group_log&,
      record_place,
      record_read_size,
      codec::cooperative_work&);
    seastar::future<runtime::result<void>> read_chain(journal_change&);

    providers providers_;
    journal_config config_;
    // Declared before all it pays for.
    storage::workload_reservation held_;
    byte_count fragment_;
    std::vector<journal_file> files_;
    // The reads in flight of each.
    std::vector<std::uint32_t> pins_;
    std::vector<journal_use> run_;
    // First in, first out; the first of dirty_ may be half zeroed.
    std::vector<std::uint32_t> free_, dirty_;
    std::uint64_t start_number_;
    journal_room::next_file next_file_;
    journal_room room_;
    // From a new head's choice until the file it follows is sealed. Nothing
    // proves the new one before that, so no file is given back meanwhile.
    bool cutting_{false};
    // The head's that says least: a start's all say the same, and a new head's
    // nothing, and from there on they are written over in turn.
    std::uint32_t footer_{0};
    // Something was reported that nothing on the device certifies, and nothing
    // was written for a second since.
    bool uncertified_{false}, quiet_due_{false};
    quiet_entry quiet_{*this};
    // A group whose first entry lay in the oldest file when it was last asked.
    group_log_ptr holds_oldest_;
    std::map<group_id, group_log_ptr> groups_;
    // Groups whose histories hold places that no entry needs any more, each
    // kept by itself until they are dropped.
    std::vector<group_log_ptr> trimming_;

    lane ordinary_, freeing_;
    batches accepted_, writing_;
    // Of accepted_: the batches a write is made for, the bytes of the others,
    // and the entries that replace ones whose chain is not known yet.
    std::uint64_t awaited_{0}, unhurried_bytes_{0}, unchained_{0};
    std::uint64_t history_held_{0};
    // Of one record.
    std::vector<journal_entry_view> views_;
    // In the write being made.
    std::uint64_t records_encoded_{0}, entries_encoded_{0};

    journal_statistics statistics_;
    runtime::first_failure failure_;
    seastar::condition_variable changed_, given_back_;
    seastar::abort_source stop_zeroing_;
    seastar::gate operations_;
    seastar::future<> writer_, zeroer_;
    // Told once the writer runs, or that it cannot.
    seastar::promise<> running_;
    // The turn of the batch that waits for a read: one at a time, which is what
    // the budget holds.
    runtime::unit_queue reading_{1};
    bool started_{false}, accepting_{false}, closing_{false}, closed_{false};
    seastar::noncopyable_function<void() noexcept> need_changed_;
    bool told_waiting_{false};
};

} // namespace kwaque::raft
