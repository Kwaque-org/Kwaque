#pragma once

#include "src/base/units.h"
#include "src/bytes/allocation_profile.h"
#include "src/raft/journal_format.h"
#include "src/raft/journal_types.h"
#include "src/raft/log_history.h"
#include "src/runtime/error.h"
#include "src/runtime/file_position.h"

#include <seastar/core/shared_ptr.hh>

#include <boost/intrusive/list.hpp>

#include <cstddef>
#include <cstdint>
#include <expected>
#include <memory>
#include <optional>
#include <span>
#include <utility>
#include <variant>
#include <vector>

namespace kwaque::raft {

struct log_point final {
    log_term term;
    log_index index;
    bool operator==(const log_point&) const = default;
};

// Where a record of a group's entries lies, held from its first entry's index,
// or from the log's first where a start found the record to begin before it. An
// overwrite may have replaced its last entries: the next record says where it
// ends.
struct record_place final {
    // The end of its file's sequence: the files in use are one short run.
    std::uint16_t file{0};
    // The zeros behind its entries, where it ended its write.
    std::uint16_t padding{0};
    // Of the whole record, its padding included.
    std::uint32_t bytes{0};
    runtime::file_position position;
    // The group's chain before the entry it is held from.
    entry_chain before{empty_chain};
};
[[nodiscard]] constexpr std::uint16_t
sequence_end(std::uint64_t sequence) noexcept {
    return static_cast<std::uint16_t>(sequence);
}
// The place in the run of files whose first has `sequence`.
[[nodiscard]] constexpr std::size_t
place_in_run(const record_place& of, std::uint64_t sequence) noexcept {
    return static_cast<std::uint16_t>(of.file - sequence_end(sequence));
}
using record_history = log_history<record_place>;
using term_history = log_history<log_term>;
using configuration_history = log_history<group_configuration>;

// What the histories' places are charged, each an allocation of its own.
inline constexpr byte_count record_place_charge = bytes::charge(
  byte_count{sizeof(record_history::place)});
inline constexpr byte_count term_place_charge = bytes::charge(
  byte_count{sizeof(term_history::place)});
[[nodiscard]] inline byte_count
configuration_place_charge(const group_configuration& held) noexcept {
    return byte_count{
      bytes::charge(byte_count{sizeof(configuration_history::place)}).value()
      + bytes::charge(byte_count{held.members().size_bytes()}).value()};
}

// What a log answers of an index that it does not hold.
enum class log_absence : std::uint8_t {
    // It left the log: a snapshot holds it.
    compacted,
    // It is not durable, or was never appended.
    unavailable
};
template<typename T>
using log_answer = std::expected<T, log_absence>;

class group_log;
using group_log_ptr = seastar::lw_shared_ptr<group_log>;

// Entries to append, which stay where they are, with their data, until the
// batch they are in is reported.
struct appended_entries final {
    // None for the index after the last one the group has accepted by then.
    std::optional<log_index> first;
    std::span<const journal_entry_view> entries;
    // Of a carry: the group's whole retained log once more, which changes where
    // its entries lie and nothing else. The group's count of replacements when
    // they were read.
    std::optional<std::uint64_t> carried{};
};
// Kept apart, since few changes are one.
using marked_snapshot = std::unique_ptr<snapshot_marker>;

// One change of one group's log, from its preparation, which allocates all that
// it will need, to its report.
struct journal_change final
  : boost::intrusive::list_base_hook<
      boost::intrusive::link_mode<boost::intrusive::normal_link>> {
    // A compaction's term and chain are set when it is accepted.
    using kinds = std::variant<
      appended_entries,
      hard_state,
      marked_snapshot,
      group_compaction,
      group_clean>;

    journal_change(group_log_ptr of, kinds change) noexcept
      : group(std::move(of))
      , what(std::move(change)) {}

    // Whether it only says again what the log has.
    [[nodiscard]] bool carries() const noexcept {
        const auto* append = std::get_if<appended_entries>(&what);
        return append && append->carried;
    }

    group_log_ptr group;
    kinds what;
    std::vector<record_history::place_ptr> records;
    // The first is for the first entry's term, used only where it differs from
    // the term before it.
    std::vector<term_history::place_ptr> terms;
    std::vector<configuration_history::place_ptr> configurations;

    // Set when it is accepted.
    log_index first;
    // The group's count of replacements when a read told `previous`.
    std::uint64_t read_at{0};
    // The chain before the first entry of ones that replace others. Known when
    // they are accepted unless that entry was not durable then.
    std::optional<entry_chain> previous;
    // It is the group's first in this life: its hard state goes before it.
    bool opens{false};
    bool replaces{false};

    // Set when it is written.
    bool writing{false};
    // After its last entry, unless a record goes on past it.
    std::optional<entry_chain> chain;
    std::uint32_t entries_encoded{0}, records_begun{0};

    // The last entry of the group's that was durable, with every change to it
    // accepted by then, when this one was reported.
    log_point durable;
};
using journal_changes = boost::intrusive::
  list<journal_change, boost::intrusive::constant_time_size<false>>;

// A group's newest snapshot, once it is durable: its own or an installed one.
struct durable_snapshot final {
    snapshot_reference snapshot;
    entry_chain chain;
    group_configuration configuration;
    bool operator==(const durable_snapshot&) const = default;
};

// What tells the chain before an entry to append.
struct chain_source final {
    struct link final {
        log_term term;
        entry_chain chain;
    };
    // Of the entry before it.
    std::optional<link> known;
    // Else the durable record that the entry before it lies in, whose entries
    // up to there must be read. With neither, that entry is accepted and not
    // durable: its chain comes with its encoding, and this is its term.
    const record_history::place* inside{nullptr};
    log_term accepted{};
};

// One replica of one group, as its shard's journal holds it: pure and
// synchronous. Its log is the durable one. What was accepted and is not durable
// yet stays its caller's; only what may be accepted next depends on it.
//
// The journal owns it and hands it out, so that no completion finds a group by
// its number: that of a group that left may be another replica's by then.
class group_log final {
public:
    explicit group_log(group_id id) noexcept
      : id_(id) {}
    group_log(const group_log&) = delete;
    group_log& operator=(const group_log&) = delete;
    group_log(group_log&&) = delete;
    group_log& operator=(group_log&&) = delete;
    ~group_log();

    [[nodiscard]] group_id id() const noexcept { return id_; }
    // None until its first hard state is durable, and once it was cleaned. Its
    // commit index is no less than what its newest snapshot holds.
    [[nodiscard]] const std::optional<hard_state>& state() const noexcept {
        return state_;
    }
    // Of its entries; with none, last_index() is the one before first_index().
    [[nodiscard]] log_index first_index() const noexcept { return first_; }
    [[nodiscard]] log_index last_index() const noexcept { return last_; }
    // From the entry before the first one to the last one.
    [[nodiscard]] log_answer<log_term> term(log_index) const noexcept;
    // The latest configuration at or before an entry, committed or not, from
    // the snapshot's last entry on. Valid until the group's next report.
    [[nodiscard]] log_answer<const group_configuration*>
      configuration_at(log_index) const noexcept;
    // Whose state it has.
    [[nodiscard]] group_replica replica() const noexcept {
        return {id(), state()->replica};
    }
    // The newest durable one.
    [[nodiscard]] const std::optional<durable_snapshot>&
    snapshot() const noexcept {
        return snapshot_;
    }
    // The last durable entry that no accepted change replaces.
    [[nodiscard]] log_point durable() const noexcept;
    // Rises whenever entries that were durable are replaced or discarded.
    [[nodiscard]] std::uint64_t replacements() const noexcept {
        return replacements_;
    }
    // The last index accepted, durable or not.
    [[nodiscard]] log_index accepted_index() const noexcept {
        return accepted_.last;
    }
    // Whether nothing that was accepted is still on its way.
    [[nodiscard]] bool at_rest() const noexcept { return pending_.empty(); }
    // The last entry that the group's machine was given: all before it were.
    [[nodiscard]] log_index applied() const noexcept { return applied_; }
    // It is given the next one, which is durable.
    void apply(log_index) noexcept;
    // What the entries retained take in their records, with those beside them
    // that left the log in the first one's; counted until it is above `most`.
    [[nodiscard]] std::uint64_t retained(std::uint64_t most) const noexcept;
    // What the places in its histories are charged.
    [[nodiscard]] byte_count histories() const noexcept { return histories_; }

    // The hard state that the next change accepted, of any kind, opens with:
    // both are durable or neither is.
    void open_with(hard_state) noexcept;
    [[nodiscard]] bool opens() const noexcept { return opens_; }

    // What follows is the journal's to call, in the order of its writes.

    // Whether a batch may be accepted now: begin_check() for the group of each
    // of its changes, check() for each in order, end_check() for each group.
    // An append that leaves a gap, starts in the compacted part of the log or
    // replaces entries with ones of a term before the last one left is a defect
    // of its caller's, and is left to accept().
    void begin_check() noexcept;
    [[nodiscard]] runtime::result<void> check(const journal_change&) noexcept;
    [[nodiscard]] runtime::result<void> end_check() const noexcept;
    [[nodiscard]] chain_source chain_before(log_index first) const noexcept;
    void accept(journal_change&) noexcept;
    // Makes an accepted change part of the log, which its write made durable,
    // and returns what its unused places and the ones it dropped were charged.
    [[nodiscard]] byte_count settle(journal_change&) noexcept;
    // Forgets an accepted change that will never be settled.
    void abandon(journal_change&) noexcept;
    // Drops places that no entry of the log needs, at most `most` of each
    // history, adding what they were charged to `freed`. False while more are
    // left.
    [[nodiscard]] bool trim(std::size_t most, byte_count& freed) noexcept;
    // Of a change that opens the group.
    [[nodiscard]] const hard_state& opening() const noexcept {
        return *opening_;
    }
    // The changes accepted and not settled, in order.
    [[nodiscard]] journal_changes& pending() noexcept { return pending_; }
    [[nodiscard]] const record_history& records() const noexcept {
        return records_;
    }
    // The chain after the last of its entries that was encoded.
    [[nodiscard]] entry_chain encoded_chain() const noexcept {
        return encoded_ ? *encoded_ : *last_chain_;
    }
    void encoded(entry_chain chain) noexcept { encoded_ = chain; }
    // Whether the journal is to trim it.
    bool trimming{false};
    // Of the durable log, as a file's first write holds it. None between two
    // reports of one record's entries.
    [[nodiscard]] group_summary summary() const;
    // The chain at the last entry, under the same condition.
    [[nodiscard]] entry_chain last_chain() const noexcept {
        return *last_chain_;
    }
    // The place of the record that holds the first entry, if there is any.
    [[nodiscard]] const record_history::place* first_record() const noexcept {
        return last_ < first_ ? nullptr : records_.at_or_before(first_);
    }

    // A start's, before anything is accepted. First what the journal's head
    // says that the log goes on from, with no entry; `configuration`, a place
    // for the snapshot's, is given exactly when there is a snapshot.
    struct base final {
        hard_state state;
        log_index first;
        log_term prior_term;
        entry_chain prior_chain;
        std::optional<durable_snapshot> snapshot;
    };
    void restore(base, configuration_history::place_ptr configuration) noexcept;
    // Then the entries of each record read back, at or after the first index
    // and at most one past the last, in place of those from there on. The
    // change has one record, its first index and the chain after it; its
    // replaces is set here. Returns what the places dropped were charged.
    [[nodiscard]] byte_count replay(journal_change&) noexcept;
    // Drops the entries from an index on, which end no later than the log.
    [[nodiscard]] byte_count cut_back(
      log_index from, log_term last_term, entry_chain last_chain) noexcept;
    // Once the entries tell it.
    void snapshot_chain(entry_chain chain) noexcept {
        snapshot_->chain = chain;
    }
    // At last, whatever the log then is may be gone on from. Its machine has
    // the entries up to `applied`.
    void restored(log_index applied) noexcept;

private:
    // The group as it will be once everything accepted is durable.
    struct accepted final {
        std::optional<hard_state> state;
        log_index first{1}, last;
        log_term last_term;
        // The newest snapshot's last entry, and the chain there.
        log_point snapshot;
        entry_chain snapshot_chain{empty_chain};
        // The last durable entry that the changes since begin_check() leave.
        log_index kept;
        // It was cleaned: another replica of the group is another group_log.
        bool left{false};
    };
    // Each takes a change into a view of the group, or refuses it.
    [[nodiscard]] runtime::result<void>
    advance(accepted&, const journal_change&) const noexcept;
    [[nodiscard]] static runtime::result<void>
    take(accepted&, const hard_state&) noexcept;
    [[nodiscard]] runtime::result<void>
    take(accepted&, const appended_entries&) const noexcept;
    [[nodiscard]] runtime::result<void>
    take(accepted&, const marked_snapshot&) const noexcept;
    [[nodiscard]] runtime::result<void>
    take(accepted&, const group_compaction&) const noexcept;
    [[nodiscard]] static runtime::result<void>
    take(accepted&, const group_clean&) noexcept;
    // What a compaction to `index` leaves the log to go on from; nothing where
    // the log does not tell its chain.
    [[nodiscard]] std::optional<std::pair<log_point, entry_chain>>
    anchor(const accepted&, log_index index) const noexcept;
    void truncate(log_index from, byte_count& freed) noexcept;
    // Places that come into the histories, or leave them.
    void hold(byte_count more) noexcept {
        histories_ = byte_count{histories_.value() + more.value()};
    }
    void drop(byte_count less, byte_count& freed) noexcept {
        histories_ = byte_count{histories_.value() - less.value()};
        freed = byte_count{freed.value() + less.value()};
    }
    // Durable entries, in place of those from their first index on.
    void take_durable(journal_change&, byte_count& freed) noexcept;

    group_id id_;
    std::optional<hard_state> state_;
    // What the first change of this life goes after, until that is durable; and
    // whether that change is still to be accepted.
    std::optional<hard_state> opening_;
    bool opens_{false};
    std::optional<durable_snapshot> snapshot_;
    log_index first_{1}, last_;
    log_term last_term_;
    // Of the entry before the first one.
    log_term prior_term_;
    entry_chain prior_chain_{empty_chain};
    // At the last entry. None between the reports of two batches whose entries
    // one record holds.
    std::optional<entry_chain> last_chain_{empty_chain};
    record_history records_;
    term_history terms_;
    configuration_history configurations_;
    byte_count histories_;
    log_index applied_;
    std::uint64_t replacements_{0};
    std::optional<entry_chain> encoded_;

    accepted accepted_, checked_;
    journal_changes pending_;
    // Of them, those that replace or discard entries.
    std::size_t replacing_{0};
};

} // namespace kwaque::raft
