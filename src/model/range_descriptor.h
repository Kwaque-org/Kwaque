#pragma once

#include "src/model/epoch.h"
#include "src/model/identity.h"
#include "src/model/keyspace.h"
#include "src/model/position.h"
#include "src/model/served_time.h"
#include "src/model/topic_state.h"

#include <array>
#include <cstdint>
#include <optional>
#include <span>

namespace kwaque::model {

// A range's place in its topic's lineage: what a topic keeps of each of its
// ranges, and enough to check how they came from one another. A range's
// identity, interval, generation and parents never change: a split or a merge
// retires it and makes others.
struct range_place final {
    range_id range;
    topic_id topic;
    keyspace_interval interval{keyspace_interval::root()};
    range_generation generation;
    // In the order of their intervals, nil past the last: none of a range that
    // the topic began with, one of a split's child, two of a merge's.
    std::array<range_id, 2> parents{};
    // Whether a split or a merge took its keys. The others are the leaves.
    bool retired{false};

    bool operator==(const range_place&) const noexcept = default;
};

// Whether a place can be one, whatever the topic's others say.
[[nodiscard]] bool is_valid(const range_place& of) noexcept;

// What of a split or a merge does not hold.
enum class lineage_fault : std::uint8_t {
    // Neither one parent and its two children nor two and their one, which
    // includes one that is missing.
    shape,
    // One of them is no place.
    place,
    // They are of two topics.
    topic,
    // A parent takes its keys still.
    live_parent,
    // A child names other parents.
    links,
    // The children do not cover their parent, or the parents their child,
    // in two halves and in order.
    interval,
    generation,
};

// Checks one split or merge, given both sides in the order of their intervals;
// nothing when it holds. A range's own group sees neither its parents nor its
// sibling, so this is asked where a topic's ranges lie together. Their times
// are not compared: each is of its own group.
[[nodiscard]] std::optional<lineage_fault> check_lineage(
  std::span<const range_place> parents,
  std::span<const range_place> children) noexcept;

// One range, as its own group has it.
struct range_descriptor final {
    range_id range;
    topic_id topic;
    keyspace_interval interval{keyspace_interval::root()};
    range_state state{range_state::active};
    range_routing_epoch routing_epoch;
    range_generation generation;
    std::array<range_id, 2> parents{};
    // As the parents: two of a range that was split, one of one merged.
    std::array<range_id, 2> children{};
    // When the commands that made it and that fixed its end were proposed.
    served_time created_at;
    std::optional<served_time> sealed_at;
    std::optional<range_logical_end> sealed_end;

    [[nodiscard]] range_place place() const noexcept {
        return {
          .range = range,
          .topic = topic,
          .interval = interval,
          .generation = generation,
          .parents = parents,
          .retired = !children.front().is_nil()};
    }

    bool operator==(const range_descriptor&) const noexcept = default;
};

[[nodiscard]] bool is_valid(const range_descriptor& of) noexcept;

// What a holder of a topic's ranges, a cache or a route, compares two by.
struct range_version final {
    range_id range;
    keyspace_interval interval{keyspace_interval::root()};
    range_generation generation;

    bool operator==(const range_version&) const noexcept = default;
};

enum class overlap_order : std::uint8_t {
    older,
    newer,
    same,
    not_overlapping,
    // Two ranges of one generation never cover one key, nor is one range ever
    // of two intervals or generations: one of the two was never true.
    corrupt,
};

// Which of two ranges of one topic replaced the other, seen from `left`. Every
// range is of a later generation than those it came from, so where two overlap
// the later is the newer, however many splits and merges lie between them.
[[nodiscard]] overlap_order compare_overlapping(
  const range_version& left, const range_version& right) noexcept;

} // namespace kwaque::model
