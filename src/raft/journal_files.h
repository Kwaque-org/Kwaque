#pragma once

#include "src/base/units.h"
#include "src/codec/digest.h"
#include "src/raft/group_log.h"
#include "src/raft/journal_format.h"
#include "src/raft/journal_types.h"
#include "src/runtime/error.h"
#include "src/runtime/file.h"
#include "src/runtime/file_position.h"
#include "src/storage/local_types.h"
#include "src/storage/workload_budget.h"

#include <seastar/core/future.hh>

#include <cstdint>
#include <map>
#include <optional>
#include <string_view>
#include <vector>

namespace kwaque::raft {

// A journal's files are a fixed set, written in place and used again and again.
// Those in use are one run of sequences that ends at the head. A file's first
// write says which use of it this is, where the file before it ends and what
// every group was; records follow; one that is left ends in a seal that names
// its successor. A file that is given back reads as zeros before it is used
// again. Its last alignment units are its footers.

// One in use, one for the groups' own records alone, one more for the commands
// that relieve a full device, and one for everything else.
inline constexpr std::uint32_t journal_files_min = 4;
inline constexpr std::uint32_t journal_files_max = 64;
inline constexpr std::uint32_t journal_footers = 3;

// Names say nothing of a file's place in the log.
[[nodiscard]] runtime::file_name journal_file_name(std::uint32_t number);
// What a file is made under before it has its name.
[[nodiscard]] runtime::file_name journal_temporary_name(std::uint32_t number);
struct parsed_journal_name final {
    std::uint32_t number;
    bool temporary;
    bool operator==(const parsed_journal_name&) const = default;
};
[[nodiscard]] std::optional<parsed_journal_name>
  parse_journal_name(std::string_view);

// One file of a group's snapshot, which lies beside the journal's own. Its name
// says whose it is and as of what index, so that a start can tell which ones a
// marker names, and so that nothing done to the files of a replica that left
// meets those of the next one.
struct snapshot_file final {
    group_replica of;
    log_index last_index;
    std::uint32_t ordinal;
    bool operator==(const snapshot_file&) const = default;
};
[[nodiscard]] runtime::file_name snapshot_file_name(const snapshot_file&);
struct parsed_snapshot_name final {
    snapshot_file file;
    // Under the name it had until it was whole.
    bool temporary;
    bool operator==(const parsed_snapshot_name&) const = default;
};
[[nodiscard]] std::optional<parsed_snapshot_name>
  parse_snapshot_name(std::string_view);

// The most a file's first write takes in a journal of `groups` groups, whatever
// they come to hold.
[[nodiscard]] std::uint64_t
journal_first_write_max(storage::storage_alignment, std::uint32_t groups);

struct journal_config final {
    storage::storage_alignment alignment;
    std::uint32_t ring_size{256};
    // The files a journal keeps, and the size of each: at least four of the
    // largest writes, and 16 KiB for each group beside its footers, which holds
    // the groups' summaries, and what a whole reclaim writes.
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

// One file of the set, open for as long as the journal is.
struct journal_file final {
    // In its name.
    std::uint32_t number;
    byte_count capacity;
    // Opened synchronous: its completed writes are durable.
    runtime::file file;
};
// Where a file's records and its seal end, and its footers begin.
[[nodiscard]] constexpr std::uint64_t
journal_records_end(byte_count capacity, byte_count alignment) noexcept {
    return capacity.value() - journal_footers * alignment.value();
}

// A file in use, as its first write names it.
struct journal_use final {
    // Its place in the set.
    std::uint32_t file;
    std::uint64_t sequence;
    journal_incarnation_id incarnation;
    codec::immutable_object_digest header;
    // Where its records end: of the head the next write goes there, of another
    // its seal stands there.
    runtime::file_position end;
};

// What a journal goes on from.
struct journal_state final {
    std::vector<journal_file> files;
    // Those in use, oldest first; the last is the head, whose content is
    // durable, and zeros from its end to its footers.
    std::vector<journal_use> run;
    // The others: those that read as zeros, and those to be zeroed.
    std::vector<std::uint32_t> free, dirty;
    // Of the start that goes on from it, which every footer of the head holds.
    std::uint64_t start_number{0};
    std::map<group_id, group_log_ptr> groups;
    // What the groups' histories are charged.
    byte_count history_held;
};

// The handles of a start: of every file, and the ordinary ones that it repairs
// the head and closes the file before it through.
[[nodiscard]] constexpr std::uint32_t
journal_start_handles(const journal_config& config) noexcept {
    return config.files + 2;
}
// What their owner is charged beside them.
inline constexpr byte_count journal_handles_bytes{4_KiB};
[[nodiscard]] runtime::result<storage::workload_charge>
journal_handles_charge(const storage::workload_budget&, const journal_config&);

// Closes each of them, whatever another's close answers; the first failure.
[[nodiscard]] seastar::future<runtime::result<void>>
close_files(std::vector<journal_file>&) noexcept;

} // namespace kwaque::raft
