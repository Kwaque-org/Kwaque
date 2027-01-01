#pragma once

#include "src/base/result.h"
#include "src/base/units.h"
#include "src/bytes/fragmented_buffer.h"
#include "src/bytes/fragmented_buffer_builder.h"
#include "src/bytes/fragmented_buffer_parser.h"
#include "src/codec/cooperative.h"
#include "src/codec/digest.h"
#include "src/codec/error.h"
#include "src/codec/integer.h"
#include "src/codec/limits.h"
#include "src/codec/transaction.h"
#include "src/model/identity.h"
#include "src/model/position.h"
#include "src/raft/journal_types.h"
#include "src/runtime/file_position.h"
#include "src/runtime/time.h"
#include "src/storage/format_context.h"
#include "src/storage/local_types.h"

#include <seastar/core/future.hh>

#include <cstddef>
#include <cstdint>
#include <optional>
#include <span>
#include <string>
#include <utility>
#include <variant>
#include <vector>

namespace kwaque::raft {
namespace detail {
struct journal_entries_access;
} // namespace detail

// A journal file is written in place, one gathered write at a time. Each write
// is whole records, the last of which says so and pads to the alignment. Every
// record names its shard, its file's use and its position, so that one left by
// another use of the file, or read from another place, is never taken for it.

inline constexpr byte_count journal_payload_bytes_max{1_MiB};
inline constexpr std::uint32_t journal_record_entries_max = 1024;
inline constexpr byte_count journal_command_bytes_min{40};
inline constexpr byte_count journal_command_bytes_max{64_KiB};
// What frames a record: its envelope and the header every record has.
inline constexpr byte_count journal_record_overhead{112};
// A file header, and the largest group's summary, before padding.
inline constexpr byte_count journal_file_header_bytes{248};
inline constexpr byte_count journal_summary_bytes_max{2384};
// A hard state's record, before padding.
inline constexpr byte_count journal_hard_state_bytes{184};
// What an entry takes in its record beside its data and the zeros after that.
inline constexpr std::uint64_t journal_entry_head_bytes = 16;
// What a record of entries takes beside them and its padding.
inline constexpr std::uint64_t journal_entries_record_bytes = 136;

enum class journal_record_kind : std::uint16_t {
    file_header = 1,
    group_summary = 2,
    entries = 3,
    hard_state = 4,
    snapshot_marker = 5,
    compact = 6,
    clean = 7,
    sealed = 8,
    operator_request = 9,
    footer = 10
};

enum class journal_field : std::uint16_t {
    common = 40,
    payload,
    configuration,
    entry_head,
    entry_data,
    padding
};

// The file before this one in the journal.
struct journal_predecessor final {
    journal_incarnation_id file;
    // Where its content ends and its seal stands.
    runtime::file_position sealed_end;
    codec::immutable_object_digest header;
    bool operator==(const journal_predecessor&) const = default;
};
struct journal_file_header final {
    std::uint64_t sequence;
    byte_count capacity;
    // None in a store's first file alone.
    std::optional<journal_predecessor> predecessor;
    // The start that wrote it.
    std::uint64_t start_number;
    bool operator==(const journal_file_header&) const = default;
};
// A group as it is when a file begins, whatever older files say of it.
struct group_summary final {
    group_id group;
    hard_state state;
    // Empty when first_index is last_index + 1.
    log_index first_index, last_index;
    log_term last_term;
    entry_chain last_chain;
    // Of the entry before first_index: what the retained log starts from.
    log_term prior_term;
    entry_chain prior_chain;
    // Neither while the configuration is still among the group's entries.
    std::optional<snapshot_reference> snapshot;
    std::optional<group_configuration> configuration;
    bool operator==(const group_summary&) const = default;
};
// Whether a file may hold the summary: what it says of the group agrees.
[[nodiscard]] bool is_sound(const group_summary&) noexcept;
struct hard_state_record final {
    group_id group;
    hard_state state;
    bool operator==(const hard_state_record&) const = default;
};
enum class snapshot_marker_kind : std::uint16_t {
    // Of the group's own state.
    taken = 1,
    // Of another replica's: the group's entries are discarded, and its log
    // goes on from the snapshot's last index.
    installed = 2
};
struct snapshot_marker final {
    group_id group;
    snapshot_marker_kind kind;
    snapshot_reference snapshot;
    entry_chain chain;
    group_configuration configuration;
    bool operator==(const snapshot_marker&) const = default;
};
// The group's entries up to `index` leave it.
struct group_compaction final {
    group_id group;
    log_index index;
    log_term term;
    entry_chain chain;
    bool operator==(const group_compaction&) const = default;
};
// The group leaves the store, with its entries and snapshots.
struct group_clean final {
    group_id group;
    bool operator==(const group_clean&) const = default;
};
// Ends a file that was left, and names the one that follows it.
struct journal_seal final {
    std::uint64_t successor_sequence;
    codec::immutable_object_digest successor_header;
    bool operator==(const journal_seal&) const = default;
};
// In one of a file's last alignment units, written over in place: its stamp
// says how far the file was durable, and it holds the number of the start that
// wrote it.
struct journal_footer final {
    std::uint64_t start_number;
    bool operator==(const journal_footer&) const = default;
};
using journal_fixed_record = std::variant<
  journal_file_header,
  group_summary,
  hard_state_record,
  snapshot_marker,
  group_compaction,
  group_clean,
  journal_seal,
  journal_footer>;

enum class entry_kind : std::uint16_t {
    command = 1,
    configuration = 2,
    no_op = 3
};
struct journal_entry_head final {
    log_term term;
    entry_kind kind;
    std::uint32_t bytes;
    bool operator==(const journal_entry_head&) const = default;
};
// An entry read back: its head, and where its data lies among the record's.
struct journal_entry_place final {
    journal_entry_head head;
    std::uint32_t offset;
    bool operator==(const journal_entry_place&) const = default;
};
// An entry to encode. Its bytes stay where they are until the call ends.
struct journal_entry_view final {
    log_term term;
    entry_kind kind;
    const bytes::fragmented_buffer* data;
};
// Consecutive entries of one group. A record for an index replaces the group's
// entries from it on.
class journal_entries final {
public:
    [[nodiscard]] group_id group() const noexcept { return group_; }
    [[nodiscard]] log_index first_index() const noexcept { return first_; }
    [[nodiscard]] log_index last_index() const noexcept {
        return log_index{first_.value() + places_.size() - 1};
    }
    // The group's chain at last_index, as the record states it.
    [[nodiscard]] entry_chain chain() const noexcept { return chain_; }
    [[nodiscard]] std::span<const journal_entry_place>
    entries() const noexcept {
        return places_;
    }
    // Zero-copy, of one of entries().
    [[nodiscard]] result<bytes::fragmented_buffer>
    data(const journal_entry_place& entry) {
        return encoded_.share(
          byte_count{entry.offset}, byte_count{entry.head.bytes});
    }

private:
    friend struct detail::journal_entries_access;
    journal_entries(
      group_id group,
      log_index first,
      entry_chain chain,
      std::vector<journal_entry_place> places,
      bytes::fragmented_buffer encoded) noexcept
      : group_(group)
      , first_(first)
      , chain_(chain)
      , places_(std::move(places))
      , encoded_(std::move(encoded)) {}
    group_id group_;
    log_index first_;
    entry_chain chain_;
    std::vector<journal_entry_place> places_;
    // Every entry's head, data and padding, as they lie in the record.
    bytes::fragmented_buffer encoded_;
};
using journal_record = std::variant<
  journal_file_header,
  group_summary,
  hard_state_record,
  snapshot_marker,
  group_compaction,
  group_clean,
  journal_seal,
  journal_footer,
  journal_entries>;

// Whether the group can be one of this shard's, in a ring of `ring_size`.
[[nodiscard]] inline bool belongs(
  const group_id& group,
  const storage::local_store_context& owner,
  std::uint32_t ring_size) noexcept {
    return is_valid(group)
           && (group.kind == group_kind::vnode ? group.number < ring_size : group.number == owner.shard());
}

// The file a record is written to. A group outside it, or outside the ring, is
// refused.
struct journal_file_context final {
    // The control device's store and the shard.
    storage::local_store_context owner;
    journal_incarnation_id file;
    storage::storage_alignment alignment;
    std::uint32_t ring_size;
};
struct journal_stamps final {
    // The record is the last of its write, and alone pads.
    bool ends_write{false};
    // An end of this file that completed writes had made durable, no later
    // than the start of the record's own write. Zero in a file's first write.
    runtime::file_position certified_end;
    bool operator==(const journal_stamps&) const = default;
};

// What entries take in a record: their heads, and their data rounded up to
// eight bytes each.
[[nodiscard]] constexpr std::uint64_t
journal_entry_bytes(std::uint64_t data) noexcept {
    return journal_entry_head_bytes + (data + 7) / 8 * 8;
}
// What a record takes at `position`, its padding included.
[[nodiscard]] codec::result<byte_count> journal_record_bytes(
  const journal_fixed_record&,
  const journal_file_context&,
  runtime::file_position position,
  bool ends_write) noexcept;
[[nodiscard]] codec::result<byte_count> journal_entries_bytes(
  std::span<const journal_entry_view>,
  const journal_file_context&,
  runtime::file_position position,
  bool ends_write) noexcept;

// Appends one record to the write that `out` gathers. After a failure `out` has
// either its old size and nothing of the record, as when it has no room for
// it, or a part of the record, as when an allocation fails or its limits on
// fragments are met half-way: that write is abandoned. At most about 2 KiB and
// its padding: the caller yields between records.
[[nodiscard]] codec::result<void> append_journal_record(
  bytes::fragmented_buffer_builder& out,
  const journal_fixed_record&,
  const journal_file_context&,
  runtime::file_position position,
  journal_stamps,
  const codec::limits&);
// The same for a file header; returns what its successor and its predecessor's
// seal name it by.
[[nodiscard]] codec::result<codec::immutable_object_digest>
append_journal_file_header(
  bytes::fragmented_buffer_builder& out,
  const journal_file_header&,
  const journal_file_context&,
  runtime::file_position position,
  journal_stamps,
  const codec::limits&);
// The same for a group's entries from `first_index` on, after the entry whose
// chain is `previous`; returns the chain after them. Each byte of the entries
// is read once for the sums and copied once. An abort while they are copied
// leaves a part of the record too. The entries, `out` and `work` stay alive,
// unmoved and exclusive until the call ends.
[[nodiscard]] seastar::future<codec::result<entry_chain>>
append_journal_entries(
  bytes::fragmented_buffer_builder& out,
  group_id group,
  log_index first_index,
  entry_chain previous,
  std::span<const journal_entry_view> entries,
  journal_file_context,
  runtime::file_position position,
  journal_stamps,
  codec::cooperative_work& work);

// The chain after `count` entries from `ordinal` on, given the one before them.
// The record's entries stay alive and unmoved until the call ends.
[[nodiscard]] seastar::future<codec::result<entry_chain>> fold_journal_entries(
  const journal_entries&,
  std::size_t ordinal,
  std::size_t count,
  entry_chain previous,
  codec::cooperative_work& work);
// The same over entries still to be written, the first of them at `first`.
[[nodiscard]] seastar::future<codec::result<entry_chain>> fold_journal_entries(
  std::span<const journal_entry_view>,
  log_index first,
  entry_chain previous,
  codec::cooperative_work& work);

// The data of an entry of kind configuration. The record codecs take no other
// for one.
[[nodiscard]] codec::result<bytes::fragmented_buffer>
encode_configuration_entry(const group_configuration&);
[[nodiscard]] codec::result<group_configuration>
decode_configuration_entry(const bytes::fragmented_buffer&);

struct journal_expectation final {
    storage::local_store_context owner;
    // None for a file's first record alone, which names the file's use.
    std::optional<journal_incarnation_id> file;
    storage::storage_alignment alignment;
    runtime::file_position position;
    std::optional<group_id> group;
};
struct decoded_journal_record final {
    journal_incarnation_id file;
    journal_stamps stamps;
    model::file_byte_span extent;
    journal_record value;
    codec::decode_budget remaining;
};
// One record. What its bytes cannot be is malformed, unsupported or corrupt;
// a sound record of another place, file, shard, store or group is
// wrong_context, and its place is judged before its payload. A vnode beyond the
// store's ring is neither: it says that the ring's size was changed, not that
// the record is stale, and is its reader's to refuse. A failure restores the
// input. The input is reserved once before entry; work stays exclusive until
// the end.
[[nodiscard]] seastar::future<codec::result<decoded_journal_record>>
decode_journal_record(
  bytes::fragmented_buffer_parser&,
  journal_expectation,
  codec::decode_budget,
  codec::cooperative_work&,
  codec::field_context = {},
  codec::input_boundary = codec::input_boundary::open);

// How much of a record is not padding, by a head that nothing vouches for: its
// sums do not hold, or were not looked at. Nothing where it contradicts itself.
struct journal_record_claim final {
    // Of a journal_record_kind, or no kind at all.
    std::uint16_t kind;
    byte_count data;
    bool ends_write;
};
[[nodiscard]] std::optional<journal_record_claim> claim_of(
  const bytes::fragmented_buffer& record, storage::storage_alignment) noexcept;

enum class operator_action : std::uint16_t {
    quarantine_segment = 1,
    quarantine_device = 2,
    release_segment = 3
};
inline constexpr std::size_t operator_reason_bytes_max = 256;
// A file of its own, which the command-line tool leaves for the next start.
struct operator_request final {
    operator_request_id request;
    operator_action action;
    // A device for quarantine_device, else a segment.
    std::variant<model::segment_id, storage::device_store_id> target;
    // The tool's clock; informational.
    runtime::wall_time created_at;
    // UTF-8.
    std::string reason;
    bool operator==(const operator_request&) const = default;
};
// The control device's store, whole: `shard` names none of its shards.
[[nodiscard]] codec::result<bytes::fragmented_buffer> encode_operator_request(
  const operator_request&,
  const storage::local_store_context& owner,
  const codec::limits&);
struct decoded_operator_request final {
    operator_request value;
    codec::decode_budget remaining;
};
// Reads the request and leaves what follows it: a file of its own holds nothing
// more.
[[nodiscard]] seastar::future<codec::result<decoded_operator_request>>
decode_operator_request(
  bytes::fragmented_buffer_parser&,
  storage::local_store_context owner,
  codec::decode_budget,
  codec::cooperative_work&,
  codec::field_context = {},
  codec::input_boundary = codec::input_boundary::complete);

} // namespace kwaque::raft
