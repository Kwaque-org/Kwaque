#pragma once

#include "src/base/units.h"
#include "src/metadata/objects.h"
#include "src/metadata/objects_producer.h"
#include "src/metadata/objects_range.h"
#include "src/metadata/objects_table.h"
#include "src/metadata/objects_topic.h"
#include "src/metadata/objects_wire.h"
#include "src/metadata/state_account.h"
#include "src/model/identity.h"
#include "src/model/metadata_group.h"
#include "src/model/topic_name.h"
#include "src/model/vnode.h"

#include <absl/container/btree_set.h>

#include <cstdint>
#include <optional>
#include <variant>

namespace kwaque::metadata {

using topic_table = object_table<model::topic_id, topic, canonical_order>;
using topic_range_table
  = object_table<topic_range_key, topic_range, canonical_order>;
// Whether a range is not sealed, and the segments that it has, with the one
// that takes appends.
[[nodiscard]] inline object_tally tally_of(const range& of) noexcept {
    return {
      of.state == model::range_state::sealed ? 0U : 1U,
      of.closed_segments + (of.active ? 1U : 0U)};
}
using range_table = object_table<model::range_id, range, canonical_order>;
using producer_table
  = object_table<model::producer_id, producer, canonical_order>;
// What each producer is charged.
[[nodiscard]] constexpr byte_count producer_charge() noexcept {
    return producer_table::charge(byte_count{});
}

// The names of a group's topics, in order: of those that are not being deleted,
// whose name is free. It points into the table, where a topic stays where it is
// and never changes its name.
class topic_names final {
    struct by_name {
        using is_transparent = void;
        [[nodiscard]] static model::name_key of(const topic* named) noexcept {
            return named->key();
        }
        [[nodiscard]] static const model::name_key&
        of(const model::name_key& name) noexcept {
            return name;
        }
        template<typename One, typename Other>
        [[nodiscard]] bool
        operator()(const One& one, const Other& other) const noexcept {
            return of(one) < of(other);
        }
    };

public:
    [[nodiscard]] const topic* find(const model::name_key& name) const {
        const auto at = topics_.find(name);
        return at == topics_.end() ? nullptr : *at;
    }
    // Whether the name was free.
    bool claim(const topic& named) { return topics_.insert(&named).second; }
    void release(const topic& named) { topics_.erase(&named); }
    [[nodiscard]] std::size_t size() const noexcept { return topics_.size(); }

    // What a name is charged beside its topic.
    [[nodiscard]] static constexpr byte_count charge() noexcept {
        return detail::tree_place_charge<const topic*>();
    }
    // And what all are together, while there is any.
    [[nodiscard]] static constexpr byte_count nodes() noexcept {
        return detail::tree_nodes_charge<const topic*>();
    }
    [[nodiscard]] std::uint64_t held() const noexcept {
        return topics_.empty()
                 ? 0
                 : nodes().value() + topics_.size() * charge().value();
    }

private:
    absl::btree_set<const topic*, by_name> topics_;
};

// A topic of one range that has closed nothing, its name, its answers and its
// records at the most.
[[nodiscard]] inline byte_count topic_plan_charge() noexcept {
    return byte_count{
      topic_table::charge(
        topic_allocates(model::topic_name_bytes_max, topic_answers_max))
        .value()
      + topic_range_table::charge(byte_count{}).value()
      + range_table::charge(records_charge_max()).value()
      + topic_names::charge().value()};
}
// What every shard keeps of a topic of one range: how it is seen, where its
// keys go and who has the range.
[[nodiscard]] byte_count topic_copy_charge() noexcept;
// What a new topic of this policy is planned for on a broker of so many shards,
// beside the nodes of tables that had none.
[[nodiscard]] planned_load
creation_plan(const model::topic_policy&, std::uint32_t shards) noexcept;

// By how much more a policy has a range that takes appends be planned for than
// another does; nothing where it is less.
[[nodiscard]] planned_load plan_growth(
  const model::topic_policy& from, const model::topic_policy& to) noexcept;

// Topics, ranges that are not sealed, and segments.
struct object_counts final {
    std::uint64_t topics{0}, ranges{0}, segments{0};
    object_counts& operator+=(const object_counts& more) noexcept {
        topics += more.topics;
        ranges += more.ranges;
        segments += more.segments;
        return *this;
    }
    object_counts& operator-=(const object_counts& less) noexcept {
        topics -= less.topics;
        ranges -= less.ranges;
        segments -= less.segments;
        return *this;
    }
    bool operator==(const object_counts&) const = default;
};

// What a group holds. Nothing before its first command.
struct group_objects final {
    explicit group_objects(const model::group_id& of) noexcept
      : group(of) {}

    model::group_id group;
    std::optional<group_state> self;
    topic_table topics;
    topic_range_table topic_ranges;
    range_table ranges;
    producer_table producers;
    topic_names names;
    // What the ranges here will be planned for beyond what they are, once each
    // has the policy that its topic has already: until then a range is planned
    // for by the larger of the two. Kept by whatever changes either.
    planned_load ahead;

    // Whether it is the vnode of a key of that hash.
    [[nodiscard]] bool is_place_of(std::uint64_t hash) const noexcept {
        const auto* vnode = self ? std::get_if<vnode_identity>(&self->identity)
                                 : nullptr;
        return vnode && model::vnode_of(vnode->ring_size, hash) == group.number;
    }

    // What the objects take in memory at the most, those that a walk keeps
    // among them.
    [[nodiscard]] std::uint64_t held() const noexcept {
        return topics.bytes().held + topic_ranges.bytes().held
               + ranges.bytes().held + producers.bytes().held + names.held();
    }
    // What they are planned to hold on a broker of so many shards, what they
    // hold already among it.
    [[nodiscard]] planned_load planned(std::uint32_t shards) const noexcept {
        auto all = ranges.bytes().planned;
        all += ahead;
        all += {
          .own = ranges.size() * topic_plan_charge().value() + nodes(0),
          .shared = ranges.size() * shards * topic_copy_charge().value()};
        return all;
    }
    // Of one range, of the ranges of a topic, and of all that are here.
    [[nodiscard]] planned_load ahead_of(const model::range_id&) const noexcept;
    [[nodiscard]] planned_load ahead_of(const model::topic_id&) const noexcept;
    [[nodiscard]] planned_load ahead_of_all() const noexcept;
    // How many ranges of a topic that lie here take appends.
    [[nodiscard]] std::uint64_t
    writable_of(const model::topic_id&) const noexcept;

    [[nodiscard]] object_counts counts() const noexcept {
        const auto of_ranges = ranges.bytes().tally;
        return {topics.size(), of_ranges.open, of_ranges.parts};
    }

    // By how much that grows with one more topic of this policy.
    [[nodiscard]] planned_load planned_with(
      const model::topic_policy& policy, std::uint32_t shards) const noexcept {
        auto more = creation_plan(policy, shards);
        more.own += nodes(1) - nodes(0);
        return more;
    }

private:
    // Of the tables that have an object, once each has so many more.
    [[nodiscard]] std::uint64_t nodes(std::size_t more) const noexcept {
        const auto of = [more](std::size_t objects, byte_count nodes) {
            return objects + more == 0 ? 0 : nodes.value();
        };
        return of(topics.size(), topic_table::nodes())
               + of(topic_ranges.size(), topic_range_table::nodes())
               + of(ranges.size(), range_table::nodes())
               + of(names.size(), topic_names::nodes());
    }
};

} // namespace kwaque::metadata
