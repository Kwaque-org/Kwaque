#pragma once

#include "src/base/units.h"
#include "src/raft/group_log.h"
#include "src/raft/journal_format.h"
#include "src/raft/journal_types.h"
#include "src/runtime/error.h"
#include "src/runtime/waiting.h"

#include <seastar/core/future.hh>

#include <boost/intrusive/list.hpp>

#include <cstdint>
#include <span>
#include <vector>

namespace kwaque::raft {

enum class journal_durability : std::uint8_t {
    // Its write is durable before it is reported.
    now,
    // The same, but it waits for another write to go with, until there are
    // 64 KiB of such batches or the journal closes. For what a restart may
    // lose, as a commit index alone or a compaction.
    with_next_write
};

// Changes that become durable together or not at all: one write holds them.
// Built by its caller, who keeps it and what its entries name where they are
// until it is reported, or refused before it was accepted.
class journal_batch final {
public:
    // Runs as the batch is accepted, once the index of each of its entries is
    // set. It may write into the entries' data what depends on that, not change
    // their sizes; it neither suspends nor fails.
    using acceptance = void (*)(journal_batch&, void* context) noexcept;

    explicit journal_batch(
      journal_durability durability = journal_durability::now) noexcept
      : durability_(durability) {}
    journal_batch(const journal_batch&) = delete;
    journal_batch& operator=(const journal_batch&) = delete;
    journal_batch(journal_batch&&) = delete;
    journal_batch& operator=(journal_batch&&) = delete;
    ~journal_batch();

    // Changes of a group take effect in this order. A native allocation
    // failure throws.
    // Entries after the last one that the group has accepted by then.
    void append(group_log_ptr, std::span<const journal_entry_view>);
    // Entries from `first` on. They replace the group's entries from it up.
    void append_at(
      group_log_ptr, log_index first, std::span<const journal_entry_view>);
    // The group's whole retained log again, as it was read from `first` on when
    // its entries had been replaced `replacements` times. It is taken only if
    // the log is still that one.
    void carry(
      group_log_ptr,
      log_index first,
      std::span<const journal_entry_view>,
      std::uint64_t replacements);
    void put_hard_state(group_log_ptr, hard_state);
    void mark_snapshot(group_log_ptr, snapshot_marker);
    void compact(group_log_ptr, log_index index);
    void clean(group_log_ptr);
    void on_accept(acceptance hook, void* context) noexcept {
        accepted_ = hook;
        context_ = context;
    }

    [[nodiscard]] std::span<const journal_change> changes() const noexcept {
        return changes_;
    }
    // Ready once the batch is durable, or with the failure of the journal's
    // that ended it, when nothing says whether a restart will find it. Taken
    // once; reports come in the order of acceptance, and a batch that is not
    // accepted has none.
    [[nodiscard]] seastar::future<runtime::result<void>> reported() noexcept {
        return reported_.get_future();
    }
    // Gives back the units a proposal holds, which bound the proposals that are
    // accepted and not yet applied. Destroying the batch does too.
    void release_units() noexcept { units_.return_all(); }

private:
    void add(group_log_ptr, journal_change::kinds);
    friend class journal;
    enum class state : std::uint8_t { built, accepted, ended };

    // Allocates what the batch needs from here on and works out its size.
    [[nodiscard]] runtime::result<void> prepare(const journal_file_context&);
    // What its records take, with a hard state for each group that opens with
    // one now.
    [[nodiscard]] std::uint64_t bytes() const noexcept;

    std::vector<journal_change> changes_;
    journal_durability durability_;
    acceptance accepted_{nullptr};
    void* context_{nullptr};
    state state_{state::built};
    // Of its records, before padding, and the most that opening its groups
    // adds.
    std::uint64_t record_bytes_{0}, opening_bytes_{0};
    // What its histories' places are charged.
    byte_count places_charge_;
    runtime::unit_queue::units units_;
    seastar::promise<runtime::result<void>> reported_;
    boost::intrusive::list_member_hook<
      boost::intrusive::link_mode<boost::intrusive::normal_link>>
      link_;
};

} // namespace kwaque::raft
