#pragma once

#include "src/base/units.h"
#include "src/codec/error.h"
#include "src/codec/wire.h"
#include "src/metadata/objects_manifest.h"
#include "src/metadata/state_account.h"
#include "src/model/epoch.h"
#include "src/model/identity.h"
#include "src/model/keyspace.h"
#include "src/model/metadata_group.h"
#include "src/model/position.h"
#include "src/model/range_descriptor.h"
#include "src/model/served_time.h"
#include "src/model/topic_policy.h"
#include "src/model/topic_state.h"
#include "src/runtime/time.h"

#include <array>
#include <cstddef>
#include <cstdint>
#include <optional>
#include <span>
#include <string>
#include <vector>

namespace kwaque::metadata {

// The segment that takes a range's appends.
struct range_segment final {
    model::segment_id segment;
    model::segment_generation generation;
    model::range_logical_end origin;
    // Of the command that made it the active one.
    model::log_index opened;
    // As the command gave them.
    byte_count maximum_data;
    runtime::monotonic_duration maximum_lifetime;
    std::uint8_t retry_depth{0};
    bool operator==(const range_segment&) const = default;
};

// Why records left a range, kept by it.
enum class retention_action : std::uint16_t {
    expired = 1,
    trimmed = 2,
    // Declared lost with their device.
    lost = 3,
};
struct retention_record final {
    retention_action action;
    // Of an expiry, by which of the policy's rules.
    bool by_time{false}, by_bytes{false};
    // Passed whole, or declared lost.
    std::uint32_t segments{0};
    // The commands that this record is of, merged: the first and the last, when
    // they were proposed, and the least and the greatest offset that any of
    // them was about. What left by another reason may lie in between.
    model::log_index first, last;
    model::served_time since, until;
    model::range_logical_end from, to;
    byte_count bytes;
    // The policy that allowed it, by its version, and what it said then.
    model::policy_version version;
    runtime::monotonic_duration retention_time;
    byte_count retention_bytes;
    runtime::monotonic_duration retry_window;
    model::command_id command;
    // An operator's, of a trim and of a loss.
    std::string reason, by;
    bool operator==(const retention_record&) const = default;
};
inline constexpr std::size_t retention_records_max = 4;
inline constexpr std::size_t reason_bytes_max = 256;
inline constexpr std::size_t operator_bytes_max = 64;
// Whether two are kept as one: what was done, by which version of the policy
// and in whose words. One that recurs then keeps its place among the newest,
// however often it does.
[[nodiscard]] bool
is_kept_with(const retention_record&, const retention_record&) noexcept;

struct range final {
    model::range_id id;
    model::topic_id topic;
    model::keyspace_interval interval{model::keyspace_interval::root()};
    model::range_state state{model::range_state::active};
    // While it is sealing: it is to be deleted once its end is fixed.
    bool deletion_asked{false};
    // Its closed segments that are kept, and how many they are: a snapshot has
    // them apart, after every range.
    std::uint32_t closed_segments{0};
    manifest segments;
    model::range_generation generation;
    model::range_routing_epoch routing_epoch;
    model::range_epoch epoch;
    // Its topic's policy, or one that the topic had before.
    model::policy_version policy_version;
    model::topic_policy policy;
    std::array<model::range_id, 2> parents{};
    std::array<model::range_id, 2> children{};
    model::served_time created_at;
    // When its end was fixed for good; not valid before.
    model::served_time sealed_at;
    // Where its readable records begin, and where its newest closed segment
    // ends: its end, once it is sealed.
    model::range_logical_end begin;
    model::range_logical_end end;
    model::segment_generation next_generation;
    // Of the newest closed segment that was let go; not valid before the first.
    model::segment_generation released_generation;
    // The newest time by a server's clock that a completed segment holds.
    runtime::wall_time last_append;
    std::optional<range_segment> active;
    // By their last commands, the oldest first. No two could be kept as one.
    std::vector<retention_record> records;

    [[nodiscard]] const model::range_id& key() const noexcept { return id; }
    bool operator==(const range&) const = default;
};

inline constexpr byte_count range_bytes_max{
  272 + 64
  + retention_records_max
      * (120 + (2 + reason_bytes_max + 7) / 8 * 8 + (2 + operator_bytes_max + 7) / 8 * 8)};
// Whether a range is still to take its topic's policy, which has that version.
[[nodiscard]] inline bool
is_behind(const range& of, model::policy_version of_topic) noexcept {
    return of.state != model::range_state::deleting
           && of.policy_version < of_topic;
}
// Whether a range holds with the segments that it counts.
[[nodiscard]] bool is_valid(const range&) noexcept;
[[nodiscard]] bool is_valid(const std::vector<retention_record>&) noexcept;
// Of one command, the newest of the range. The oldest goes if there are too
// many.
void keep_record(range&, retention_record&&);
[[nodiscard]] byte_count encoded_bytes(const range&) noexcept;
// What its closed segments take in a snapshot, with what says whose they are.
[[nodiscard]] byte_count listed_bytes(const range&) noexcept;
// With the row of the segment that it has, once that ends.
[[nodiscard]] byte_count allocated_bytes(const range&) noexcept;
// For a walk, which keeps the range as it is now: its closed segments are the
// same rows until one of the two changes them.
[[nodiscard]] range shared_copy(range&);
// Of such a copy: all but what it has in common with the range.
[[nodiscard]] byte_count copied_bytes(const range&) noexcept;
// What one with the longest texts that it may keep is charged beside its
// segments.
[[nodiscard]] byte_count records_charge_max() noexcept;
// What one more record adds to that at the most, whatever others are kept
// before it.
[[nodiscard]] byte_count one_record_more(
  const range&, std::size_t reason_bytes, std::size_t operator_bytes) noexcept;
// The closed segments that a range of this policy comes to hold if it never
// stops taking appends: one a lifetime, the shortest that is drawn, for as long
// as they are retained or for a week if that is less, the one that is closing
// and the one that is expiring.
[[nodiscard]] std::uint32_t
segments_planned(const model::topic_policy&) noexcept;
// What so many are charged: their rows in the range's list, and what the shards
// that they are placed on keep of each.
[[nodiscard]] planned_load segments_charge(std::uint32_t closed) noexcept;
// Whether it may still close segments that it does not have.
[[nodiscard]] bool takes_appends(const range&) noexcept;
// Of the segments that the range is planned for: one that takes no more appends
// has what it has.
[[nodiscard]] planned_load planned_for(const range&) noexcept;
void write(codec::wire_writer&, const range&) noexcept;
// Without the segments that it says it has. May throw what an allocation does.
[[nodiscard]] codec::result<range> read_range(std::span<const char> object);

// What a generation of a range's segments is to it.
enum class generation_state : std::uint8_t {
    // No segment has it yet.
    unknown,
    active,
    // It is a closed one's.
    closed,
    // Its segment ended with nothing in it, so nothing of it was acknowledged.
    discarded,
    // Its segment was let go of.
    collected,
};
[[nodiscard]] generation_state
state_of(const range&, model::segment_generation) noexcept;
// How many of the closed segments, the oldest first, have an end that cannot
// fall any more: that of the last may while the roll that fixed it is not
// through.
[[nodiscard]] std::uint32_t fixed_segments(const range&) noexcept;

} // namespace kwaque::metadata
