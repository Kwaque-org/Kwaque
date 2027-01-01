#pragma once

#include "src/base/error.h"
#include "src/base/result.h"
#include "src/base/units.h"

#include <algorithm>
#include <compare>
#include <cstdint>
#include <utility>

namespace kwaque::model {

namespace detail {

// Zero is uninitialized staging.
template<typename Tag>
class positive_counter final {
public:
    using rep = std::uint64_t;

    constexpr positive_counter() noexcept = default;

    [[nodiscard]] static result<positive_counter> make(rep value) noexcept {
        if (value == 0) {
            return failure(errc::invalid_argument);
        }
        return positive_counter{value};
    }

    [[nodiscard]] constexpr rep value() const noexcept {
        return value_.value();
    }
    [[nodiscard]] constexpr bool is_valid() const noexcept {
        return value() != 0;
    }

    [[nodiscard]] result<positive_counter> checked_successor() const noexcept {
        if (!is_valid()) {
            return failure(errc::invalid_argument);
        }
        const auto next = value_.checked_add(count_type{1});
        if (!next) {
            return failure(errc::out_of_range);
        }
        return positive_counter{next->value()};
    }

    auto operator<=>(const positive_counter&) const = default;

    template<typename H>
    friend H AbslHashValue(H state, const positive_counter& value) {
        return H::combine(std::move(state), value.value());
    }

private:
    using count_type = kwaque::detail::strong_count<Tag>;

    constexpr explicit positive_counter(rep value) noexcept
      : value_(value) {}

    count_type value_;
};

struct segment_generation_tag;
struct range_routing_epoch_tag;
struct lease_epoch_tag;
struct producer_epoch_tag;
struct range_manifest_generation_tag;
struct range_generation_tag;
struct topic_epoch_tag;
struct range_epoch_tag;
struct policy_version_tag;

} // namespace detail

// Each comparison requires the matching owner context; equal scalar values
// belonging to different objects do not share authority.
// One segment's immutable write/layout incarnation.
using segment_generation
  = detail::positive_counter<detail::segment_generation_tag>;
// Routing authority within one topic/range identity.
using range_routing_epoch
  = detail::positive_counter<detail::range_routing_epoch_tag>;
// Write-lease authority within one segment/generation.
using lease_epoch = detail::positive_counter<detail::lease_epoch_tag>;
// Fenced incarnation of one durable producer.
using producer_epoch = detail::positive_counter<detail::producer_epoch_tag>;
// Publication sequence of immutable manifests for one topic/range.
using range_manifest_generation
  = detail::positive_counter<detail::range_manifest_generation_tag>;
// A range's place in the history of its topic's splits and merges, fixed when
// the range is made. A topic's first range is of the first generation.
using range_generation = detail::positive_counter<detail::range_generation_tag>;
// Rises with a topic's state. What changes that state compares it; what changes
// its policy compares the policy's version.
using topic_epoch = detail::positive_counter<detail::topic_epoch_tag>;
// Rises with a range's state, routing and lineage.
using range_epoch = detail::positive_counter<detail::range_epoch_tag>;
// Counts the policies that a topic had. A range holds its topic's or an earlier
// one.
using policy_version = detail::positive_counter<detail::policy_version_tag>;

// Of both ranges that a split makes, and of the one that a merge makes: later
// than every range whose keys it takes.
[[nodiscard]] inline result<range_generation>
split_child(range_generation parent) noexcept {
    return parent.checked_successor();
}
[[nodiscard]] inline result<range_generation>
merge_child(range_generation left, range_generation right) noexcept {
    if (!left.is_valid() || !right.is_valid()) {
        return failure(errc::invalid_argument);
    }
    return std::max(left, right).checked_successor();
}

} // namespace kwaque::model
