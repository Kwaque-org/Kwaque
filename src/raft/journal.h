#pragma once

#include "src/base/units.h"
#include "src/bytes/fragmented_buffer.h"
#include "src/codec/cooperative.h"
#include "src/raft/group_log.h"
#include "src/raft/journal_batch.h"
#include "src/raft/journal_format.h"
#include "src/raft/journal_room.h"
#include "src/raft/journal_types.h"
#include "src/runtime/deadlines.h"
#include "src/runtime/error.h"
#include "src/runtime/file.h"
#include "src/runtime/first_failure.h"
#include "src/runtime/shard_affinity.h"
#include "src/runtime/time.h"
#include "src/runtime/waiting.h"
#include "src/storage/device_latch.h"
#include "src/storage/local_types.h"
#include "src/storage/workload_budget.h"

#include <seastar/core/abort_source.hh>
#include <seastar/core/chunked_vector.hh>
#include <seastar/core/condition-variable.hh>
#include <seastar/core/future.hh>
#include <seastar/core/gate.hh>
#include <seastar/core/scheduling.hh>

#include <boost/intrusive/list.hpp>

#include <cstddef>
#include <cstdint>
#include <map>
#include <memory>
#include <optional>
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
inline constexpr std::size_t journal_lanes = 2;

struct journal_config final {
    storage::storage_alignment alignment;
    std::uint32_t ring_size{256};
    // The files a journal keeps, and the size of each.
    std::uint32_t files{8};
    byte_count file_bytes{16_MiB};
    // The most one write holds, its padding included.
    byte_count cohort_bytes{1_MiB};
    // Ordinary proposals accepted and not yet applied, by number and by bytes.
    std::uint32_t pending_proposals{1024};
    byte_count pending_proposal_bytes{4_MiB};
    // The most groups the shard holds.
    std::uint32_t groups{257};
    // What the groups' histories may hold: the places of their records, terms
    // and configurations. The last eighth is the freeing commands'. It holds
    // proposals back, not the groups' own batches.
    byte_count history_bytes{1_MiB};
};
// The freeing commands accepted and not yet applied, beside the others.
inline constexpr std::uint32_t freeing_proposals = 256;
inline constexpr byte_count freeing_proposal_bytes{1_MiB};
// What one accepted proposal may take beside its commands and its places in the
// histories: its batch, of entries for two groups, and what its driver keeps
// with it.
inline constexpr byte_count proposal_slot_bytes{1_KiB};

// The file the journal goes on in.
struct journal_head final {
    // Opened synchronous: its completed writes are durable.
    runtime::file file;
    journal_incarnation_id incarnation;
    // Everything before it is durable, and everything from it to the footers
    // reads as zeros.
    runtime::file_position end;
};

// Of what became durable.
struct journal_statistics final {
    std::uint64_t writes{0}, written_bytes{0};
    std::uint64_t batches{0}, records{0}, entries{0};
};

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
class journal final : public runtime::shard_affine {
public:
    struct providers final {
        storage::workload_budget* budget;
        // The control device's store and this shard.
        storage::local_store_context owner;
        // Shared with every owner on the device: no report follows a failure
        // that any of them met.
        storage::device_latch_ptr latch;
        // Of the commit path.
        seastar::scheduling_group commits;
    };

    // What make() reserves for the journal's life.
    [[nodiscard]] static runtime::result<storage::workload_charge>
    standing_charge(const storage::workload_budget&, const journal_config&);
    // What a journal's budget holds, for all that is charged to it: make()'s
    // reservation, a read of the largest record, the zeros its files are
    // written over with, a slot for every proposal, a handle for every file and
    // the two more that a start repairs the head with, and one publication.
    [[nodiscard]] static runtime::result<storage::workload_charge>
    charge(const storage::workload_budget&, const journal_config&);
    // The least history_bytes a journal runs with: twice what the entries of
    // every slot can take, so that half of it is never all theirs, beside what
    // a group at rest holds.
    [[nodiscard]] static byte_count
    least_history(const journal_config&) noexcept;

    // Goes on in `head`, with `free_files` more to follow it. Takes `head` only
    // when it does: a refusal leaves the file its caller's, to close.
    [[nodiscard]] static runtime::result<std::unique_ptr<journal>> make(
      providers, journal_config, journal_head& head, std::uint32_t free_files);
    journal(const journal&) = delete;
    journal& operator=(const journal&) = delete;
    journal(journal&&) = delete;
    journal& operator=(journal&&) = delete;
    // Closed, and every batch it accepted destroyed or its units released.
    ~journal();

    // Starts the writer. Nothing is accepted before.
    [[nodiscard]] seastar::future<runtime::result<void>> start();
    // Accepts nothing more: what waits ends closed. Every batch accepted is
    // written and reported, then the head is closed. Answers the journal's
    // first failure.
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
      const runtime::deadlines_handle* deadlines = nullptr,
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

    [[nodiscard]] const journal_statistics& statistics() const noexcept {
        return statistics_;
    }
    // Of what the groups' histories hold.
    [[nodiscard]] byte_count history_held() const noexcept {
        return byte_count{history_held_};
    }

private:
    struct standing;
    struct lane_wait final : runtime::waiter<void> {
        explicit lane_wait(journal_batch& of) noexcept
          : batch(&of) {}
        journal_batch* batch;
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
    };
    using batches = boost::intrusive::list<
      journal_batch,
      boost::intrusive::member_hook<
        journal_batch,
        boost::intrusive::list_member_hook<
          boost::intrusive::link_mode<boost::intrusive::normal_link>>,
        &journal_batch::link_>,
      boost::intrusive::constant_time_size<false>>;

    journal(
      providers,
      const journal_config&,
      const standing&,
      storage::workload_reservation held,
      journal_head head,
      std::uint32_t free_files,
      std::vector<journal_entry_view> views) noexcept;

    [[nodiscard]] static runtime::result<standing>
    standing_of(const storage::workload_budget&, const journal_config&);
    [[nodiscard]] journal_file_context file_context() const noexcept {
        return {
          providers_.owner,
          head_.incarnation,
          config_.alignment,
          config_.ring_size};
    }
    [[nodiscard]] lane& of(journal_lane which) noexcept {
        return which == journal_lane::freeing ? freeing_ : ordinary_;
    }
    [[nodiscard]] bool admits() const noexcept {
        return accepting_ && !closing_ && !failure_.failed();
    }

    [[nodiscard]] runtime::result<void> prepare(journal_batch&);
    [[nodiscard]] static runtime::result<void> check(journal_batch&) noexcept;
    [[nodiscard]] bool
    has_room(const journal_batch&, const lane&) const noexcept;
    void accept(journal_batch&) noexcept;
    // Accepts what waits in the lanes and has room now.
    void admit_waiting() noexcept;
    void end_waiting() noexcept;
    void recount_room() noexcept;

    // A change whose chain a read must tell first, if there is one.
    [[nodiscard]] static journal_change* unread_of(journal_batch&) noexcept;

    seastar::future<> run();
    [[nodiscard]] bool write_due() const noexcept;
    seastar::future<> write_next(codec::cooperative_work&);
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

    struct read_size;
    // `piece` is the most one allocation is charged for.
    [[nodiscard]] static runtime::result<read_size> size_of_read(
      const storage::workload_budget&,
      std::uint64_t position,
      std::uint64_t bytes,
      byte_count piece,
      storage::storage_alignment);
    // The record at `place`, whose memory its caller holds.
    seastar::future<runtime::result<journal_entries>> read_record(
      const group_log&,
      record_place,
      const read_size&,
      codec::cooperative_work&);
    seastar::future<runtime::result<void>> read_chain(journal_change&);

    providers providers_;
    journal_config config_;
    // Declared before all it pays for.
    storage::workload_reservation held_;
    byte_count fragment_;
    journal_head head_;
    std::uint32_t free_files_;
    std::uint64_t end_, begun_;
    journal_room room_;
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
    seastar::condition_variable changed_;
    seastar::gate operations_;
    seastar::future<> writer_;
    // Told once the writer runs, or that it cannot.
    seastar::promise<> running_;
    // The turn of the batch that waits for a read: one at a time, which is what
    // the budget holds.
    runtime::unit_queue reading_{1};
    bool started_{false}, accepting_{false}, closing_{false}, closed_{false};
};

} // namespace kwaque::raft
