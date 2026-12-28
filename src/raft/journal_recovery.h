#pragma once

#include "src/base/units.h"
#include "src/codec/cooperative.h"
#include "src/raft/group_log.h"
#include "src/raft/journal_files.h"
#include "src/raft/journal_format.h"
#include "src/raft/journal_types.h"
#include "src/raft/snapshot_pages.h"
#include "src/runtime/error.h"
#include "src/runtime/file.h"
#include "src/runtime/file_position.h"
#include "src/storage/device_latch.h"
#include "src/storage/local_types.h"
#include "src/storage/workload_budget.h"
#include "src/storage/zero_fill.h"

#include <seastar/core/future.hh>
#include <seastar/util/noncopyable_function.hh>

#include <array>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <memory>
#include <optional>
#include <vector>

// What a start makes of a shard's journal. It reads first and writes nothing,
// so that every shard is judged before any is changed; an inspection stops
// there. Then it repairs the head, which the journal goes on in, and only then
// may anything be accepted.
//
// Every record says how much of its file was durable when its write began, a
// file's first write says where the one before it ends, a seal says that its
// successor was begun, and a footer how far a quiet file was durable. Damage
// below what any of them proves lost something that was promised; past it, it
// is what a crash leaves of a write it cut short. A record also states its
// group's chain, which nothing but the group's whole log up to there gives:
// entries whose chain meets what the head says of the group are the group's,
// whatever else in the files is damaged.
namespace kwaque::raft {

// How a head ends.
enum class journal_tail : std::uint8_t {
    // Zeros from its content to its footers.
    unwritten,
    // Of what was being written a sector reads as zeros: a crash cut it short.
    torn,
    // It does not, and nothing says whether the write was ever complete.
    damaged
};

enum class journal_damage_kind : std::uint8_t {
    // Bytes of a file in use that are no record of it.
    record,
    // A file in use whose first write does not say what it must.
    file_begin,
    // One that another shard's journal began, or another store's. It has no
    // sequence here.
    foreign_file,
    // The seal of a file that was left.
    seal,
    // More of a file's footers than a crash can leave so.
    footers,
    // A file that is not there, or not the one that another names.
    missing_file,
    // A file whose size is not the one it had when it was begun.
    file_size,
    // The same use of a file as another one's: one of them is a copy.
    copied_file
};
struct journal_damage final {
    journal_damage_kind kind;
    std::uint64_t sequence;
    // In the file's name; none of one that is not there.
    std::optional<std::uint32_t> file;
    runtime::file_position position;
    byte_count bytes;
    bool operator==(const journal_damage&) const = default;
};

// Entries that a group's log should hold and the files do not.
struct missing_entries final {
    log_index first, last;
    // Of the entries before and after them; zero where that is not known.
    log_term before, after;
    bool operator==(const missing_entries&) const = default;
};
struct recovered_group final {
    group_id id;
    // Where the journal says that the log ends.
    log_point end;
    std::optional<missing_entries> missing;
    // Where the files of its snapshot are not what its marker names.
    std::optional<snapshot_damage> snapshot;
    // It lost something: entries, its snapshot, or what its log or its snapshot
    // must agree with.
    bool lost{false};
};

enum class journal_verdict : std::uint8_t {
    // Everything that was promised is there.
    sound,
    // No file was ever begun.
    unmade,
    // Something is not.
    lost,
    // It holds a vnode outside the ring.
    other_ring
};

inline constexpr std::size_t journal_damage_kept = 1024;

struct recovered_file final {
    std::uint32_t number;
    std::uint64_t sequence;
    // Where its records end, and what a start proved durable of it.
    runtime::file_position content_end, proven_end;
};
struct journal_report final {
    journal_verdict verdict{journal_verdict::unmade};
    // Whether any file begins with a journal's header, this one's or another's.
    // Where none does there is no journal, and one that is not unmade either is
    // what is left of a header.
    bool begun{false};
    // Of the run, oldest first; the last is the head.
    std::vector<recovered_file> files;
    journal_tail tail{journal_tail::unwritten};
    // Past the head's content, up to where nothing but zeros follows.
    runtime::file_position tail_end;
    // The greatest number of a start that the head knows of.
    std::uint64_t start_number{0};
    // In files that a group needs, the first of them; and how many there are.
    std::vector<journal_damage> damage;
    std::uint64_t damages{0};
    // Of groups that are not gone, in order.
    std::deque<recovered_group> groups;
    std::optional<group_id> outside_ring;
    // What was read of the files that a group needs, and the snapshots that
    // groups were given back from.
    std::uint64_t records{0}, bytes{0};
    std::uint32_t snapshots{0};
};

// Takes a group's entries as they are read, each once and in order: those of
// `entries` from the index on. For groups of one voter, whose durable log is
// committed; what other groups hold may be replaced further on.
using journal_apply
  = seastar::noncopyable_function<seastar::future<runtime::result<void>>(
    const group_log&, log_index from, journal_entries&)>;

// What gives every group's state back to its machine as the journal is read.
struct journal_replay final {
    // Opens the snapshots' files.
    journal_opener open;
    // Gives a group its newest snapshot, before any of its entries: it draws
    // every page. That the bytes are other than were written is told by an
    // error of corrupt, malformed or misplaced data; any other ends the start.
    seastar::noncopyable_function<seastar::future<runtime::result<void>>(
      const group_log&, snapshot_pages&)>
      restore;
    journal_apply apply;
};

struct journal_reading final {
    storage::local_store_context owner;
    journal_config config;
    // Whether entries take the number of the start that accepts them for their
    // term: one of a later term than the head's number was then lost with it.
    bool terms_are_numbers{false};
};

// A shard's journal as it was read. Its files stay open; whoever holds it
// closes them, or hands state() to the journal that goes on from it.
class recovered_journal final {
public:
    [[nodiscard]] const journal_report& report() const noexcept {
        return report_;
    }
    // Of a sound journal, once repair_journal() is done with it.
    [[nodiscard]] journal_state& state() noexcept { return state_; }
    [[nodiscard]] const journal_state& state() const noexcept { return state_; }
    // Whether the file before the head was left without its seal.
    [[nodiscard]] bool seal_missing() const noexcept { return seal_missing_; }

    // The head's footers by their place, those that say least first.
    [[nodiscard]] const std::array<std::uint32_t, journal_footers>&
    footers_by_age() const noexcept {
        return footers_;
    }
    // Gives back what the read held of its budget; the journal's own charge
    // covers the groups from then on.
    void release() noexcept { held_.reset(); }
    seastar::future<> close() noexcept;

private:
    friend class journal_reader;
    friend seastar::future<runtime::result<std::unique_ptr<recovered_journal>>>
    read_journal(
      std::vector<journal_file>,
      journal_reading,
      storage::workload_budget&,
      journal_replay*,
      codec::cooperative_work&);
    journal_report report_;
    journal_state state_;

    std::array<std::uint32_t, journal_footers> footers_{};
    std::optional<storage::workload_reservation> held_;
    bool seal_missing_{false};
};

// What a start's read holds of the journal's budget at once, its files apart.
[[nodiscard]] runtime::result<storage::workload_charge>
journal_reading_charge(const storage::workload_budget&, const journal_config&);

// Whether the file's first record names a use of it, by this journal or by
// another one, whatever became of the rest.
[[nodiscard]] seastar::future<runtime::result<bool>> names_a_use(
  journal_file&,
  const journal_reading&,
  storage::workload_budget&,
  codec::cooperative_work&);

// Reads a journal of these files, and changes none. Takes them whatever comes
// of it. Without a `replay` the log alone is judged, and no snapshot is read.
// An error says nothing of the journal: a read that failed, a record of a newer
// build, an abort, or the budget.
[[nodiscard]] seastar::future<
  runtime::result<std::unique_ptr<recovered_journal>>>
read_journal(
  std::vector<journal_file> files,
  journal_reading,
  storage::workload_budget&,
  journal_replay* replay,
  codec::cooperative_work&);

// Makes a sound journal's head one that can be gone on in, each step durable
// before the next: zeros over what follows its content, a flush of it, the seal
// of the file before it when a crash left that out, a flush of that file, and
// the start's number in each footer of the head, the oldest first. The handles
// are ordinary ones of the head and of the file before it, if there is any: a
// synchronous one has nothing to flush, and what a dead process left readable
// is durable only then. A crash at any step leaves what the same start does
// again. Allocates no block.
[[nodiscard]] seastar::future<runtime::result<void>> repair_journal(
  recovered_journal&,
  journal_reading,
  runtime::file& head,
  runtime::file* previous,
  storage::device_latch_ptr,
  storage::zero_chunk&,
  codec::cooperative_work&);

// Writes the header of a new journal's first file, which is the moment the
// journal exists: what the rest of the file holds is durable already.
[[nodiscard]] seastar::future<runtime::result<void>> begin_journal(
  journal_file&,
  const journal_reading&,
  journal_incarnation_id,
  storage::device_latch_ptr);

} // namespace kwaque::raft
