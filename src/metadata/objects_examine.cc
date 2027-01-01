#include "src/metadata/objects_examine.h"

#include "src/metadata/commands_next.h"
#include "src/metadata/objects.h"
#include "src/metadata/objects_held.h"
#include "src/metadata/objects_range.h"
#include "src/metadata/objects_table.h"
#include "src/metadata/objects_topic.h"
#include "src/model/identity.h"
#include "src/model/metadata_group.h"
#include "src/model/topic_state.h"
#include "src/model/vnode.h"

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <optional>
#include <span>
#include <string_view>
#include <variant>

namespace kwaque::metadata {

namespace {
const vnode_identity* identity_of(const group_objects* of) noexcept {
    return of && of->self ? std::get_if<vnode_identity>(&of->self->identity)
                          : nullptr;
}

model::topic_id key_of(const topic& of) noexcept { return of.id; }
topic_range_key key_of(const topic_range& of) noexcept { return of.key(); }
model::range_id key_of(const range& of) noexcept { return of.id; }
model::producer_id key_of(const producer& of) noexcept { return of.id; }
model::topic_id topic_of(const topic& of) noexcept { return of.id; }
model::topic_id topic_of(const topic_range& of) noexcept {
    return of.place.topic;
}
model::topic_id topic_of(const range& of) noexcept { return of.topic; }
model::topic_id topic_of(const producer&) noexcept { return {}; }
model::range_id range_of(const topic&) noexcept { return {}; }
model::range_id range_of(const topic_range& of) noexcept {
    return of.place.range;
}
model::range_id range_of(const range& of) noexcept { return of.id; }
model::range_id range_of(const producer&) noexcept { return {}; }

// Of a range that a topic lists and that has not taken all of its steps yet:
// those are owed, and no fault.
bool is_allowed(
  model::topic_state topic, bool retired, model::range_state range) noexcept {
    if (retired) return range != model::range_state::active;
    switch (topic) {
    case model::topic_state::active:
        return range == model::range_state::active;
    case model::topic_state::sealing:
        return range != model::range_state::deleting;
    case model::topic_state::sealed:
        return range == model::range_state::sealed;
    case model::topic_state::deleting:
        break;
    }
    return true;
}
} // namespace

std::string_view to_string(relation what) noexcept {
    switch (what) {
    case relation::vnode:
        return "a vnode is missing or is not one of this broker's ring";
    case relation::object:
        return "an object is none of its kind, or is under another's key";
    case relation::place:
        return "an object lies in another vnode than its key's";
    case relation::name:
        return "a topic does not have its name";
    case relation::named:
        return "a name is of no topic, or of one that is being deleted";
    case relation::row:
        return "a topic that is not there lists a range";
    case relation::history:
        return "the ranges of a topic are not one history";
    case relation::listed:
        return "a range that a topic lists is not there";
    case relation::description:
        return "a range is not as its topic lists it";
    case relation::state:
        return "a range is in a state that its topic's does not leave it";
    case relation::range:
        return "no topic lists a range";
    case relation::policy:
        return "a range has a policy that its topic never had";
    case relation::time:
        return "an object is newer than its group's newest command";
    case relation::sum:
        return "a table does not take what its objects do";
    }
    return "unknown";
}

examination::examination(std::span<const group_objects* const> vnodes) {
    const group_objects* first = nullptr;
    for (const auto* one : vnodes)
        if (
          identity_of(one)
          && (!first || one->group.number < first->group.number))
            first = one;
    first_ = identity_of(first);
    vnodes_.resize(
      first_ ? std::clamp(first_->ring_size, 1U, model::ring_size_max)
             : vnodes.size());
    for (const auto* one : vnodes) {
        // One of another ring, or that is there twice.
        if (one->group.number >= vnodes_.size() || vnodes_[one->group.number])
            faults_.push_back({relation::vnode, one->group, {}, {}});
        else
            vnodes_[one->group.number] = one;
    }
}

void examination::fault(
  relation what, const model::topic_id& topic, const model::range_id& range) {
    faults_.push_back(
      {what,
       {model::group_kind::vnode, static_cast<std::uint32_t>(now_)},
       topic,
       range});
}
const group_objects* examination::at(std::uint64_t hash) const noexcept {
    return vnodes_[model::vnode_of(
      static_cast<std::uint32_t>(vnodes_.size()), hash)];
}
bool examination::is_here(std::uint64_t hash) const noexcept {
    return at(hash) == vnodes_[now_];
}

void examination::look_at_group() {
    const auto* mine = identity_of(vnodes_[now_]);
    if (
      !mine || mine->ring_size != vnodes_.size()
      || mine->cluster != first_->cluster
      || mine->default_tenant.has_value() != (now_ == 0))
        fault(relation::vnode);
}

void examination::look_at(const topic& of) {
    const auto& group = *vnodes_[now_];
    if (!is_here(model::key_hash(of.id)) || !is_here(model::key_hash(of.key())))
        fault(relation::place, of.id);
    if (
      of.created_at > of.changed_at
      || of.changed_at > group.self->last_proposed_at)
        fault(relation::time, of.id);
    const bool deleting = of.state == model::topic_state::deleting;
    const bool has_name = group.names.find(of.key()) == &of;
    if (has_name) ++names_;
    if (has_name == deleting)
        fault(deleting ? relation::named : relation::name, of.id);

    listed_.clear();
    group.topic_ranges.each(
      topic_range_key{of.id, {}},
      [&](const topic_range_key& key, const topic_range& row) {
          if (key.topic != of.id) return false;
          listed_.push_back(&row);
          return true;
      });
    unfinished_ = 0;
    if (!deleting && !is_one_history(listed_)) fault(relation::history, of.id);
    for (const auto* row : listed_)
        look_at_listed(of, *row);
    if (const auto step = next_step(of.state, unfinished_))
        owed_.push_back({*step, of.id, {}});
}

void examination::look_at_listed(const topic& of, const topic_range& row) {
    const auto& place = row.place;
    const auto* group = at(model::key_hash(place.range));
    const auto* found = group ? group->ranges.find(place.range) : nullptr;
    if (!found) {
        // One that was deleted is gone before its row, and so may one be whose
        // keys others took.
        if (of.state != model::topic_state::deleting && !place.retired)
            fault(relation::listed, of.id, place.range);
        return;
    }
    if (
      found->topic != of.id || found->interval != place.interval
      || found->generation != place.generation
      || found->parents != place.parents
      || found->routing_epoch != row.routing_epoch
      || found->children[0].is_nil() == place.retired)
        fault(relation::description, of.id, place.range);
    // One is marked for its deletion for its topic's alone.
    if (
      !is_allowed(of.state, place.retired, found->state)
      || (found->deletion_asked && of.state != model::topic_state::deleting))
        fault(relation::state, of.id, place.range);
    if (
      found->policy_version > of.policy_version
      || (found->policy_version == of.policy_version && !(found->policy == of.policy)))
        fault(relation::policy, of.id, place.range);
    if (is_unfinished(of.state, *found)) ++unfinished_;
    if (const auto step = next_step(of.state, of.policy_version, *found))
        owed_.push_back({*step, of.id, place.range});
}

void examination::look_at(const topic_range& of) {
    const auto& group = *vnodes_[now_];
    if (!group.topics.find(of.place.topic))
        fault(relation::row, of.place.topic, of.place.range);
    if (std::max(of.created_at, of.retired_at) > group.self->last_proposed_at)
        fault(relation::time, of.place.topic, of.place.range);
}

void examination::look_at(const range& of) {
    if (!is_here(model::key_hash(of.id)))
        fault(relation::place, of.topic, of.id);
    auto newest = std::max(of.created_at, of.sealed_at);
    if (!of.segments.empty())
        newest = std::max(newest, of.segments.back().ended_at);
    if (!of.records.empty()) newest = std::max(newest, of.records.back().until);
    if (newest > vnodes_[now_]->self->last_proposed_at)
        fault(relation::time, of.topic, of.id);
    ahead_ += vnodes_[now_]->ahead_of(of.id);
    const auto* group = at(model::key_hash(of.topic));
    if (!group || !group->topic_ranges.find({of.topic, of.id}))
        fault(relation::range, of.topic, of.id);
}

void examination::look_at(const producer& of) {
    const auto fault_of = [&](relation what) {
        fault(what);
        faults_.back().producer = of.id;
    };
    if (!is_here(model::key_hash(of.id))) fault_of(relation::place);
    if (of.active_at > vnodes_[now_]->self->last_proposed_at)
        fault_of(relation::time);
}

void examination::look_at_sums() {
    const auto& group = *vnodes_[now_];
    const auto agree = [this](const auto& table, table_bytes sum) {
        // What a walk keeps is counted beside the objects that are there.
        const auto told = table.bytes();
        if (table.size() != 0) sum.held += table.nodes().value();
        if (table.walked()) sum.held = told.held;
        if (told != sum) fault(relation::sum);
    };
    agree(group.topics, topics_);
    agree(group.topic_ranges, rows_);
    agree(group.ranges, ranges_);
    agree(group.producers, producers_);
    if (group.ahead != ahead_) fault(relation::sum);
    if (group.names.size() != names_) fault(relation::named);
}

template<typename Table, typename Key>
bool examination::look_at_next(
  const Table& table, std::optional<Key>& last, table_bytes& sum) {
    bool one = false;
    table.each(last, [&](const Key& key, const auto& object) {
        one = true;
        sum += Table::bytes_of(object);
        if (!is_valid(object) || !(key_of(object) == key)) {
            fault(relation::object, topic_of(object), range_of(object));
            if constexpr (std::same_as<Key, model::producer_id>)
                faults_.back().producer = key;
        }
        look_at(object);
        last = key;
        return false;
    });
    return one;
}

bool examination::next() {
    while (now_ != vnodes_.size()) {
        const auto* group = vnodes_[now_];
        switch (stage_) {
        case stage::group:
            look_at_group();
            // Without its own state there is nothing to hold it to.
            stage_ = group && group->self ? stage::topics : stage::done;
            return true;
        case stage::topics:
            if (look_at_next(group->topics, last_topic_, topics_)) return true;
            stage_ = stage::rows;
            break;
        case stage::rows:
            if (look_at_next(group->topic_ranges, last_row_, rows_))
                return true;
            stage_ = stage::ranges;
            break;
        case stage::ranges:
            if (look_at_next(group->ranges, last_range_, ranges_)) return true;
            stage_ = stage::producers;
            break;
        case stage::producers:
            if (look_at_next(group->producers, last_producer_, producers_))
                return true;
            stage_ = stage::sums;
            break;
        case stage::sums:
            look_at_sums();
            stage_ = stage::done;
            return true;
        case stage::done:
            last_topic_.reset();
            last_row_.reset();
            last_range_.reset();
            last_producer_.reset();
            topics_ = rows_ = ranges_ = producers_ = {};
            ahead_ = {};
            names_ = 0;
            stage_ = stage::group;
            ++now_;
            break;
        }
    }
    return false;
}

} // namespace kwaque::metadata
