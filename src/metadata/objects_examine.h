#pragma once

#include "src/metadata/commands_next.h"
#include "src/metadata/objects.h"
#include "src/metadata/objects_held.h"
#include "src/metadata/objects_table.h"
#include "src/metadata/objects_topic.h"
#include "src/model/identity.h"
#include "src/model/metadata_group.h"

#include <cstddef>
#include <cstdint>
#include <deque>
#include <optional>
#include <span>
#include <string_view>
#include <vector>

namespace kwaque::metadata {

// What holds between the objects of a broker's metadata whatever the commands
// were, and what no command by itself could see.
enum class relation : std::uint8_t {
    // Every vnode of the ring is there once, as its first command made it, and
    // all are of one cluster and one ring.
    vnode,
    // An object is one that a snapshot's reader takes, under its own key, and a
    // range has the closed segments that it counts, one after another.
    object,
    // An object lies in the vnode of its key.
    place,
    // A topic that is not being deleted has its name.
    name,
    // A name is a topic's that is not being deleted.
    named,
    // The rows of a topic's ranges are of a topic that is there, and those of
    // one that is not being deleted are one history.
    row,
    history,
    // A range that a topic lists is there, as the topic lists it, and in a
    // state that the topic's leaves it.
    listed,
    description,
    state,
    // A range is one that a topic lists.
    range,
    // A range has the policy of a version that its topic has had.
    policy,
    // Nothing is newer than its group's newest command.
    time,
    // What a table says that its objects take is what they do.
    sum,
};
[[nodiscard]] std::string_view to_string(relation) noexcept;

// One that does not hold: a defect of the code that made the state, not damage
// to where it is kept. The identities are nil where it is not of such.
struct examined_fault final {
    relation what;
    model::group_id group;
    model::topic_id topic;
    model::range_id range;
    model::producer_id producer{};
    bool operator==(const examined_fault&) const = default;
};
// A step that a workflow still owes, which is no fault.
struct examined_step final {
    workflow_step step;
    model::topic_id topic;
    model::range_id range;
    bool operator==(const examined_step&) const = default;
};

// Looks at the state of all vnodes together, an object at a time, so that
// whoever runs it decides how long it goes on for. Nothing of the state changes
// until it is done.
class examination final {
public:
    // All that there are, in any order. How many there should be is what they
    // say themselves: one that is not given is a fault.
    explicit examination(std::span<const group_objects* const> vnodes);

    // Looks at the next object, with a topic at all of its rows. False once
    // there is none.
    bool next();

    [[nodiscard]] const std::deque<examined_fault>& faults() const noexcept {
        return faults_;
    }
    [[nodiscard]] const std::deque<examined_step>& owed() const noexcept {
        return owed_;
    }

private:
    enum class stage : std::uint8_t {
        group,
        topics,
        rows,
        ranges,
        producers,
        sums,
        done
    };

    void
    fault(relation, const model::topic_id& = {}, const model::range_id& = {});
    [[nodiscard]] const group_objects* at(std::uint64_t hash) const noexcept;
    [[nodiscard]] bool is_here(std::uint64_t hash) const noexcept;

    void look_at_group();
    void look_at(const topic&);
    void look_at_listed(const topic&, const topic_range&);
    void look_at(const topic_range&);
    void look_at(const range&);
    void look_at(const producer&);
    void look_at_sums();
    // Answers whether there was one more.
    template<typename Table, typename Key>
    bool look_at_next(const Table&, std::optional<Key>& last, table_bytes& sum);

    // By number; null for one that is missing.
    std::vector<const group_objects*> vnodes_;
    // Of those that say who they are, the first by number.
    const vnode_identity* first_{nullptr};
    std::size_t now_{0};
    stage stage_{stage::group};
    // Of the group that is looked at: where, and what was found so far.
    std::optional<model::topic_id> last_topic_;
    std::optional<topic_range_key> last_row_;
    std::optional<model::range_id> last_range_;
    std::optional<model::producer_id> last_producer_;
    table_bytes topics_, rows_, ranges_, producers_;
    planned_load ahead_;
    std::size_t names_{0};
    std::vector<const topic_range*> listed_;
    std::size_t unfinished_{0};

    std::deque<examined_fault> faults_;
    std::deque<examined_step> owed_;
};

} // namespace kwaque::metadata
