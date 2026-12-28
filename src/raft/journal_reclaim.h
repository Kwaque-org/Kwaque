#pragma once

#include "src/bytes/fragmented_buffer.h"
#include "src/raft/group_log.h"
#include "src/raft/journal.h"
#include "src/raft/journal_batch.h"
#include "src/raft/journal_files.h"
#include "src/raft/journal_format.h"
#include "src/raft/journal_types.h"
#include "src/raft/snapshot_source.h"
#include "src/runtime/deadline_wheel.h"
#include "src/runtime/error.h"
#include "src/runtime/first_failure.h"
#include "src/runtime/shard_affinity.h"
#include "src/storage/workload_budget.h"

#include <seastar/core/abort_source.hh>
#include <seastar/core/chunked_vector.hh>
#include <seastar/core/condition-variable.hh>
#include <seastar/core/future.hh>
#include <seastar/core/scheduling.hh>
#include <seastar/util/noncopyable_function.hh>

#include <cstdint>
#include <memory>
#include <utility>
#include <vector>

namespace kwaque::raft {

struct reclaim_statistics final {
    // Groups carried, the writes they went in, and carries dropped because
    // their group had moved on.
    std::uint64_t carried{0}, carries{0}, dropped{0};
    // Groups whose entries the device did not give back whole, and which were
    // snapshotted instead.
    std::uint64_t unread{0};
};

// Gives back what a shard's journal needs before its proposals wait for it: the
// oldest of its files, and what its groups' histories hold.
//
// A group whose retained entries are few is carried: they are read back and
// written once more, whole, so the file they lay in no longer matters. One with
// many is snapshotted. It does one of either at a time, the snapshots last, and
// asks for the next file only once the one before it is zeros again: everything
// it writes for one file fits the last free one, which is kept for that. A
// group that rests costs no snapshot, and one that is busy is given up only
// once it is in one. Files and histories have their turns, so that neither need
// hides the other where one of them cannot be met.
class journal_reclaimer final : public runtime::shard_affine {
public:
    struct providers final {
        // The journal's, which its charge() counts this in.
        storage::workload_budget* budget;
        // Snapshots a group.
        seastar::noncopyable_function<seastar::future<snapshot_end>(
          group_log_ptr)>
          snapshot;
        // Told what ended it, but for the journal's own end: nothing is given
        // back after that.
        seastar::noncopyable_function<void(
          const runtime::first_failure&) noexcept>
          failed;
        // Told of a group whose records did not read back, and why: its machine
        // has what they held, and it is snapshotted instead.
        seastar::noncopyable_function<void(
          const group_log&, const runtime::operation_error&) noexcept>
          unread;
    };

    // The journal outlives it.
    journal_reclaimer(journal& log, providers with) noexcept
      : log_(log)
      , providers_(std::move(with))
      , running_(seastar::make_ready_future<>()) {}
    journal_reclaimer(const journal_reclaimer&) = delete;
    journal_reclaimer& operator=(const journal_reclaimer&) = delete;
    journal_reclaimer(journal_reclaimer&&) = delete;
    journal_reclaimer& operator=(journal_reclaimer&&) = delete;
    ~journal_reclaimer();

    // What a carry holds of the journal's budget at once.
    [[nodiscard]] static runtime::result<storage::workload_charge>
    charge(const storage::workload_budget&, const journal_config&);

    // Works in the budget's group from here on: once the groups' machines have
    // all that the journal held at its start.
    void start();
    // Ends at its next step, before the journal is closed. A snapshot that it
    // waits for has to be ended by whoever writes it, before this is waited
    // for.
    [[nodiscard]] seastar::future<> stop();
    [[nodiscard]] const reclaim_statistics& statistics() const noexcept {
        return statistics_;
    }

private:
    // One group's entries on their way from their records into one batch.
    struct carry final {
        group_log_ptr group;
        log_index first, last;
        std::uint64_t replacements;
        struct head final {
            log_term term;
            entry_kind kind;
        };
        seastar::chunked_vector<head> heads;
        seastar::chunked_vector<bytes::fragmented_buffer> data;
        std::vector<journal_entry_view> views;
        journal_batch batch;
    };
    using carries = std::vector<std::unique_ptr<carry>>;
    enum class came : std::uint8_t {
        whole,
        // The group appended, or its log was cut, meanwhile.
        moved,
        // The device did not give a record of it back whole.
        unread,
        // For want of memory or of the device's units, or by a stop.
        refused
    };
    struct read_group final {
        came how;
        std::unique_ptr<carry> entries;
    };
    struct retry final : runtime::wheel_entry {
        explicit retry(journal_reclaimer& owner) noexcept
          : wheel_entry(&ended)
          , of(&owner) {}
        static void ended(runtime::wheel_entry& entry) noexcept {
            static_cast<retry&>(entry).of->changed_.signal();
        }
        journal_reclaimer* of;
    };

    seastar::future<> run();
    // By every group whose first entry lies in it, the ones with the oldest
    // first.
    seastar::future<> free_oldest();
    // By the group whose histories hold the most; and while a snapshot that was
    // refused is not asked again, by the one of those that a carry helps.
    seastar::future<> relieve();
    seastar::future<> relieve_by_carries();
    // Carries the groups, as many at a time as its memory holds, and answers
    // those that only a snapshot gives up: they move on faster than they are
    // read, or their entries do not read back. As long as the journal needs
    // it.
    seastar::future<std::vector<group_log_ptr>>
    carry_all(std::vector<group_log_ptr>, bool journal_needs::* need);
    seastar::future<read_group> read(group_log_ptr);
    // Writes what was read, and adds the groups that did not take it to
    // `moved`.
    seastar::future<> write(carries, std::vector<group_log_ptr>& moved);
    seastar::future<snapshot_end> snapshot(group_log_ptr);
    [[nodiscard]] bool is_light(const group_log& group) const noexcept {
        const auto most = log_.carried_most();
        return group.retained(most) <= most;
    }
    // Whether a carry gives up enough of what the group's histories hold.
    [[nodiscard]] static bool shrinks(const group_log&) noexcept;
    // Asks nothing more of the kind that was refused for a second.
    void hold_back() noexcept;

    journal& log_;
    providers providers_;
    seastar::abort_source stop_;
    seastar::condition_variable changed_;
    seastar::future<> running_;
    retry again_{*this};
    reclaim_statistics statistics_;
    // Groups carried or snapshotted.
    std::uint64_t given_up_{0};
    // Nothing helped but the snapshot that was refused.
    bool waits_for_it_{false};
    bool started_{false}, stopping_{false}, stopped_{false};
};

} // namespace kwaque::raft
