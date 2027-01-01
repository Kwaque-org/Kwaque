#include "src/model/range_descriptor.h"

#include <algorithm>
#include <cstddef>

namespace kwaque::model {

namespace {

// How many of two slots are taken, the first before the second; nothing when
// they are not, or name `self` or one range twice.
std::optional<std::size_t>
taken(const std::array<range_id, 2>& slots, const range_id& self) noexcept {
    const auto& [first, second] = slots;
    if (first.is_nil())
        return second.is_nil() ? std::optional{0U} : std::nullopt;
    if (first == self || second == self || first == second) return std::nullopt;
    return second.is_nil() ? 1U : 2U;
}

// Whether a range over `interval` can have come from, or gone into, this many
// others: one is twice as wide as it, and of two each is half.
bool has_room(keyspace_interval interval, std::size_t others) noexcept {
    return others == 0
           || (others == 1 ? interval.depth() != 0 : interval.depth() != 64);
}

// Whether two intervals are the lower and the upper half of a third.
bool halves(
  keyspace_interval lower,
  keyspace_interval upper,
  keyspace_interval whole) noexcept {
    return lower.is_buddy_of(upper) && lower.prefix() < upper.prefix()
           && lower.depth() == whole.depth() + 1 && whole.contains(lower);
}

} // namespace

bool is_valid(const range_place& of) noexcept {
    const auto parents = taken(of.parents, of.range);
    // The ranges that a topic began with are its first generation, and no other
    // is.
    return !of.range.is_nil() && !of.topic.is_nil() && of.generation.is_valid()
           && parents && (*parents == 0) == (of.generation.value() == 1)
           && has_room(of.interval, *parents);
}

bool is_valid(const range_descriptor& of) noexcept {
    const auto children = taken(of.children, of.range);
    const bool ended = of.state == range_state::sealed
                       || of.state == range_state::deleting;
    return is_valid(of.place()) && is_valid(of.state)
           && of.routing_epoch.is_valid() && of.created_at.is_valid()
           && of.sealed_at.has_value() == ended
           && of.sealed_end.has_value() == ended
           && (!ended || *of.sealed_at >= of.created_at) && children
           && has_room(of.interval, *children) && (*children == 0 || ended);
}

std::optional<lineage_fault> check_lineage(
  std::span<const range_place> parents,
  std::span<const range_place> children) noexcept {
    const bool split = parents.size() == 1 && children.size() == 2;
    const bool merge = parents.size() == 2 && children.size() == 1;
    if (!split && !merge) return lineage_fault::shape;
    const auto& topic = parents.front().topic;
    for (const auto side : {parents, children})
        for (const auto& range : side) {
            if (!is_valid(range)) return lineage_fault::place;
            if (range.topic != topic) return lineage_fault::topic;
        }
    for (const auto& parent : parents)
        if (!parent.retired) return lineage_fault::live_parent;
    const std::array named{
      parents.front().range, merge ? parents.back().range : range_id{}};
    for (const auto& child : children)
        if (child.parents != named) return lineage_fault::links;
    const auto two = split ? children : parents;
    const auto& one = split ? parents.front() : children.front();
    if (!halves(two[0].interval, two[1].interval, one.interval))
        return lineage_fault::interval;
    const auto next = split ? split_child(parents[0].generation)
                            : merge_child(
                                parents[0].generation, parents[1].generation);
    if (!next || !std::ranges::all_of(children, [&](const auto& child) {
            return child.generation == *next;
        }))
        return lineage_fault::generation;
    return std::nullopt;
}

overlap_order compare_overlapping(
  const range_version& left, const range_version& right) noexcept {
    if (left.range == right.range)
        return left == right ? overlap_order::same : overlap_order::corrupt;
    if (!left.interval.overlaps(right.interval))
        return overlap_order::not_overlapping;
    if (left.generation == right.generation) return overlap_order::corrupt;
    return left.generation < right.generation ? overlap_order::older
                                              : overlap_order::newer;
}

} // namespace kwaque::model
