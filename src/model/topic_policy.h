#pragma once

#include "src/base/units.h"
#include "src/runtime/time.h"

#include <absl/functional/function_ref.h>

#include <algorithm>
#include <bit>
#include <cstddef>
#include <cstdint>
#include <expected>
#include <initializer_list>
#include <limits>
#include <optional>

namespace kwaque::model {

// The settings of a topic. A field's value is its bit in a set of fields and
// what a refusal of a policy carries, so both are part of the metadata
// commands' format.
enum class policy_field : std::uint8_t {
    retry_depth = 0,
    maximum_record_bytes = 1,
    maximum_batch_bytes = 2,
    segment_bytes = 3,
    segment_lifetime = 4,
    retention_time = 5,
    retention_bytes = 6,
    retry_window = 7,
};
inline constexpr std::size_t policy_field_count = 8;

class policy_field_set final {
public:
    constexpr policy_field_set() noexcept = default;
    constexpr policy_field_set(
      std::initializer_list<policy_field> fields) noexcept {
        for (const auto field : fields)
            add(field);
    }

    // Nothing for bits that no field has.
    [[nodiscard]] static constexpr std::optional<policy_field_set>
    of_bits(std::uint32_t bits) noexcept {
        if (bits >> policy_field_count != 0) return std::nullopt;
        policy_field_set made;
        made.bits_ = bits;
        return made;
    }
    [[nodiscard]] constexpr std::uint32_t bits() const noexcept {
        return bits_;
    }
    [[nodiscard]] constexpr bool empty() const noexcept { return bits_ == 0; }
    [[nodiscard]] constexpr bool contains(policy_field field) const noexcept {
        return (bits_ & bit(field)) != 0;
    }
    constexpr void add(policy_field field) noexcept { bits_ |= bit(field); }
    constexpr void remove(policy_field field) noexcept { bits_ &= ~bit(field); }
    // The first in the fields' order; the set is not empty.
    [[nodiscard]] constexpr policy_field first() const noexcept {
        return static_cast<policy_field>(std::countr_zero(bits_));
    }

    friend constexpr policy_field_set
    operator&(policy_field_set left, policy_field_set right) noexcept {
        left.bits_ &= right.bits_;
        return left;
    }
    friend constexpr policy_field_set
    operator|(policy_field_set left, policy_field_set right) noexcept {
        left.bits_ |= right.bits_;
        return left;
    }
    bool operator==(const policy_field_set&) const noexcept = default;

private:
    [[nodiscard]] static constexpr std::uint32_t
    bit(policy_field field) noexcept {
        return std::uint32_t{1} << static_cast<std::uint32_t>(field);
    }

    std::uint32_t bits_{0};
};

// A retention that nothing ends.
inline constexpr auto unlimited_time = runtime::monotonic_duration::maximum();
inline constexpr byte_count unlimited_bytes{
  std::numeric_limits<std::uint64_t>::max()};

// The fields' values, of a policy or of a request for one.
struct topic_policy_values final {
    // Those that somebody named: in a policy the topic's user, in a request
    // whoever makes it. A policy's others hold what they were given when it
    // was resolved, so a changed default changes no topic.
    policy_field_set set;
    // Completed retries that a segment keeps for each producer stream.
    std::uint8_t retry_depth{0};
    // Of one record's whole encoding, its framing and headers included.
    byte_count maximum_record_bytes;
    // Of a batch as it is submitted.
    byte_count maximum_batch_bytes;
    byte_count segment_bytes;
    // Durations are of the time that the metadata's owner has served.
    runtime::monotonic_duration segment_lifetime;
    runtime::monotonic_duration retention_time;
    // Of the topic, all its ranges together.
    byte_count retention_bytes;
    // How long after a segment's end a retry into it is still answered.
    runtime::monotonic_duration retry_window;

    // A field's number: retries, bytes or nanoseconds.
    [[nodiscard]] constexpr std::uint64_t
    number(policy_field field) const noexcept {
        switch (field) {
        case policy_field::retry_depth:
            return retry_depth;
        case policy_field::maximum_record_bytes:
            return maximum_record_bytes.value();
        case policy_field::maximum_batch_bytes:
            return maximum_batch_bytes.value();
        case policy_field::segment_bytes:
            return segment_bytes.value();
        case policy_field::segment_lifetime:
            return segment_lifetime.nanoseconds();
        case policy_field::retention_time:
            return retention_time.nanoseconds();
        case policy_field::retention_bytes:
            return retention_bytes.value();
        case policy_field::retry_window:
            return retry_window.nanoseconds();
        }
        return 0;
    }
    // A depth that its byte does not hold is the most that one does, which no
    // bound allows either.
    constexpr void assign(policy_field field, std::uint64_t number) noexcept {
        switch (field) {
        case policy_field::retry_depth:
            retry_depth = static_cast<std::uint8_t>(std::min<std::uint64_t>(
              number, std::numeric_limits<std::uint8_t>::max()));
            break;
        case policy_field::maximum_record_bytes:
            maximum_record_bytes = byte_count{number};
            break;
        case policy_field::maximum_batch_bytes:
            maximum_batch_bytes = byte_count{number};
            break;
        case policy_field::segment_bytes:
            segment_bytes = byte_count{number};
            break;
        case policy_field::segment_lifetime:
            segment_lifetime = runtime::monotonic_duration{number};
            break;
        case policy_field::retention_time:
            retention_time = runtime::monotonic_duration{number};
            break;
        case policy_field::retention_bytes:
            retention_bytes = byte_count{number};
            break;
        case policy_field::retry_window:
            retry_window = runtime::monotonic_duration{number};
            break;
        }
    }
    constexpr void name(policy_field field, std::uint64_t number) noexcept {
        set.add(field);
        assign(field, number);
    }

    bool operator==(const topic_policy_values&) const noexcept = default;
};

// What an unnamed field of a topic is, where the operator names nothing
// either.
inline constexpr topic_policy_values standard_topic_policy{
  .set = {},
  .retry_depth = 8,
  .maximum_record_bytes = byte_count{1'048'576},
  .maximum_batch_bytes = byte_count{1'052'672},
  .segment_bytes = byte_count{1'000'000'000},
  .segment_lifetime = runtime::monotonic_duration{3'600'000'000'000},
  .retention_time = runtime::monotonic_duration{604'800'000'000'000},
  .retention_bytes = unlimited_bytes,
  .retry_window = runtime::monotonic_duration{86'400'000'000'000},
};

// The bytes of a submitted batch that are not its records.
inline constexpr std::uint64_t policy_batch_overhead_bytes = 200;
// What a batch grows by when its place in the range is assigned.
inline constexpr std::uint64_t policy_batch_assignment_bytes = 16;
// The segments of the least size drawn that a range may keep: 65,536 less a
// twentieth.
inline constexpr std::uint64_t policy_retained_segments_max = 62'259;

// The least and the most of a field on its own, in bytes, nanoseconds or
// retries. A retention may also be unlimited.
struct policy_bounds final {
    std::uint64_t least;
    std::uint64_t most;
};
// The bounds are part of the commands' first version: a later build that
// moved one would refuse what a log or a snapshot already holds, so another
// table takes another version.
[[nodiscard]] constexpr policy_bounds bounds_of(policy_field field) noexcept {
    constexpr std::uint64_t second = 1'000'000'000;
    constexpr std::uint64_t day = 86'400 * second;
    constexpr policy_bounds segment{1'048'576, 2'000'000'000};
    switch (field) {
    case policy_field::retry_depth:
        return {1, 32};
    case policy_field::maximum_record_bytes:
        return {1, 1'048'576};
    case policy_field::maximum_batch_bytes:
        return {
          policy_batch_overhead_bytes + 1,
          8'388'608 + policy_batch_overhead_bytes};
    case policy_field::segment_bytes:
        return segment;
    case policy_field::segment_lifetime:
    case policy_field::retry_window:
        return {60 * second, 365 * day};
    case policy_field::retention_time:
        return {60 * second, 36'500 * day};
    case policy_field::retention_bytes:
        return {segment.least, policy_retained_segments_max * segment.most};
    }
    return {1, 0};
}

// A policy that holds every rule, so whoever has one checks none again.
class topic_policy final {
public:
    // Beside each field's own bounds: a record fits a batch alone; a segment
    // ends, and a retry of it is forgotten, no later than retention may take
    // it; the retained bytes hold at least one segment and no more than a
    // range lists. Refuses with the first field out of its bounds, or else the
    // first that breaks a rule beside another.
    [[nodiscard]] static std::expected<topic_policy, policy_field>
    make(const topic_policy_values& values) noexcept;

    [[nodiscard]] constexpr const topic_policy_values& values() const noexcept {
        return values_;
    }

    bool operator==(const topic_policy&) const noexcept = default;

private:
    constexpr explicit topic_policy(const topic_policy_values& values) noexcept
      : values_(values) {}

    topic_policy_values values_;
};

// What a broker takes beside the table's bounds. It is asked of a creation and
// of what an alteration changes, never of a policy that stands.
struct policy_limits final {
    byte_count maximum_batch_bytes;
    // The largest assigned batch that an empty segment of a topic with these
    // segment bytes takes, whichever size is drawn for it and whatever its
    // device's alignment.
    absl::FunctionRef<byte_count(byte_count segment_bytes)> empty_segment_takes;
};

struct policy_refusal final {
    policy_field field;
    // The most that the others left the field, and what they had come to.
    std::uint64_t most;
    topic_policy_values beside;

    bool operator==(const policy_refusal&) const noexcept = default;
};

// The policy that a request makes: of a new topic, with no `base`, over the
// defaults; of an altered one over `base`, the fields of `reset` taking the
// defaults again. A field that the request names is taken as it is or refused,
// and refused too if it is reset beside. One that nobody named, now or before,
// is only lowered, to what the others and the limits leave it; where it stood
// as low as the others held it, it first rises with them, no further than to
// its default. So a refusal is of a field that somebody named, but where the
// limits leave no room for any batch.
[[nodiscard]] std::expected<topic_policy, policy_refusal> resolve_policy(
  const topic_policy* base,
  const topic_policy_values& request,
  policy_field_set reset,
  const topic_policy& defaults,
  const policy_limits& limits);

} // namespace kwaque::model
