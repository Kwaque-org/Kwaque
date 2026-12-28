#pragma once

#include "src/codec/envelope.h"
#include "src/raft/journal_format.h"
#include "src/raft/journal_wire.h"
#include "src/storage/format_size.h"

#include <cstddef>
#include <cstdint>
#include <optional>
#include <span>
#include <utility>
#include <vector>

namespace kwaque::raft::detail {

struct journal_entries_access final {
    static journal_entries make(
      group_id group,
      log_index first,
      entry_chain chain,
      std::vector<journal_entry_place> places,
      bytes::fragmented_buffer encoded) noexcept {
        return journal_entries{
          group, first, chain, std::move(places), std::move(encoded)};
    }
    static const bytes::fragmented_buffer&
    encoded(const journal_entries& entries) noexcept {
        return entries.encoded_;
    }
};

inline constexpr auto journal_family = codec::format_family::metadata_journal;
inline constexpr std::size_t common_bytes = 80;
inline constexpr std::size_t entry_head_bytes = 16;
inline constexpr std::size_t entries_head_bytes = 24;
inline constexpr std::size_t request_fixed_bytes = 96;
// The reason's length, the reason, and zeros to a multiple of eight.
inline constexpr std::size_t request_reason_bytes_max
  = (2 + operator_reason_bytes_max + 7) / 8 * 8;
static_assert(
  codec::envelope_prefix_bytes + common_bytes
  == journal_record_overhead.value());

// The payload before a configuration's members.
[[nodiscard]] constexpr std::size_t
fixed_payload_bytes(journal_record_kind kind) noexcept {
    switch (kind) {
    case journal_record_kind::file_header:
        return 136;
    case journal_record_kind::group_summary:
        return 224;
    case journal_record_kind::entries:
        return entries_head_bytes;
    case journal_record_kind::hard_state:
        return 72;
    case journal_record_kind::snapshot_marker:
        return 104;
    case journal_record_kind::compact:
        return 24;
    case journal_record_kind::clean:
        return 16;
    case journal_record_kind::sealed:
        return 40;
    case journal_record_kind::operator_request:
        return request_fixed_bytes;
    case journal_record_kind::footer:
        return 8;
    }
    return 0;
}
inline constexpr std::size_t payload_bytes_max
  = fixed_payload_bytes(journal_record_kind::group_summary)
    + configuration_members_max * voter_bytes;
inline constexpr codec::envelope_extent_limits record_limits{
  byte_count{common_bytes + journal_payload_bytes_max.value() + 64_KiB},
  byte_count{
    journal_record_overhead.value() + journal_payload_bytes_max.value()
    + 64_KiB}};

[[nodiscard]] constexpr std::size_t padded(std::size_t data) noexcept {
    return (data + 7) / 8 * 8;
}

inline codec::field_context
journal_context(codec::field_context c = {}) noexcept {
    c.family = static_cast<std::uint16_t>(journal_family);
    return c;
}
inline codec::error journal_error(
  errc code,
  codec::field_context c,
  journal_field field = journal_field::common,
  std::uint64_t offset = 0) noexcept {
    return codec::error{
      code, c.family, static_cast<std::uint16_t>(field), c.origin + offset};
}

struct common_fields final {
    journal_record_kind kind;
    bool ends_write;
    std::uint32_t shard;
    // None for a record of no journal file.
    std::optional<journal_incarnation_id> file;
    runtime::file_position position, certified_end;
    std::uint32_t payload, padding;
    entry_chain chain{empty_chain};
};

// What must hold of a record whatever its place; the encoder refuses to write
// it otherwise and the decoder to read it. `alignment` is the file's.
[[nodiscard]] bool
holds(const common_fields&, storage::storage_alignment alignment) noexcept;
[[nodiscard]] bool
holds(const journal_fixed_record&, storage::storage_alignment) noexcept;
[[nodiscard]] bool holds(const journal_entry_head&) noexcept;
[[nodiscard]] bool holds(const operator_request&) noexcept;

inline constexpr std::size_t configuration_entry_bytes_max
  = configuration_head_bytes + configuration_members_max * voter_bytes;
// Whether a configuration entry's data is a configuration, read as such.
[[nodiscard]] codec::result<void> check_configuration_entry(
  std::span<const char> data, codec::field_context) noexcept;

[[nodiscard]] result<storage::aligned_envelope_layout> record_layout(
  byte_count header,
  std::uint64_t payload,
  storage::storage_alignment alignment,
  runtime::file_position position,
  bool ends_write,
  const codec::limits& policy) noexcept;

// Whether the group can be one of this shard's, in a ring of `ring_size`.
[[nodiscard]] inline bool belongs(
  const group_id& group,
  const storage::local_store_context& owner,
  std::uint32_t ring_size) noexcept {
    return is_valid(group)
           && (group.kind == group_kind::vnode ? group.number < ring_size : group.number == owner.shard());
}

} // namespace kwaque::raft::detail
