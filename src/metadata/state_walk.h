#pragma once

#include "src/base/units.h"
#include "src/metadata/objects.h"
#include "src/metadata/objects_held.h"
#include "src/metadata/state_account.h"
#include "src/model/identity.h"
#include "src/model/metadata_group.h"
#include "src/raft/snapshot_format.h"
#include "src/raft/snapshot_source.h"

#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>

namespace kwaque::metadata {

// A walk over what a group holds, for a snapshot of it: as it is when the walk
// begins, the command at `at` the last that was applied, whatever is applied
// while pages are taken. The tables keep for it what is changed ahead of it,
// and it gives that back to the account as it passes.
//
// A page holds whole objects of one class, in the order of their keys, as many
// as fit; the closed segments of a range go on in the next page where one ends.
// So a state has one encoding, whoever holds it and whenever it is written.
//
// The group and the account outlive it.
class state_walk final : public raft::snapshot_source {
public:
    state_walk(group_objects& of, state_account&, model::log_index at) noexcept;
    state_walk(const state_walk&) = delete;
    state_walk& operator=(const state_walk&) = delete;
    state_walk(state_walk&&) = delete;
    state_walk& operator=(state_walk&&) = delete;
    ~state_walk() override;

    [[nodiscard]] std::optional<raft::snapshot_objects> next() override;

private:
    template<typename Key>
    struct place final {
        std::optional<Key> last;
        std::uint64_t count{0};
    };
    // Of the ranges' closed segments.
    struct segments_place final {
        // All of the ranges up to this one were given out, and of the one after
        // it so many.
        std::optional<model::range_id> last;
        std::uint32_t given{0};
        std::uint64_t runs{0};
        // What those ranges said that they have.
        std::uint64_t listed{0};
    };
    // The class's next page, or nothing once all of it was given out. The walk
    // is done with its objects then, but with those that `more` is to be told
    // of.
    template<typename Table, typename Key>
    std::optional<raft::snapshot_objects> page_of(
      Table&,
      raft::snapshot_class,
      std::uint32_t width,
      place<Key>&,
      bool more = false);
    std::optional<raft::snapshot_objects> page_of_segments();

    group_objects& of_;
    state_account& account_;
    // As it was: it is small, and every command changes it.
    std::optional<group_state> self_;
    raft::snapshot_class class_{raft::snapshot_class::group_state};
    place<model::topic_id> topics_;
    place<topic_range_key> topic_ranges_;
    place<model::range_id> ranges_;
    place<model::producer_id> producers_;
    segments_place segments_;
    // What the ranges say that they have of them all.
    std::uint64_t listed_;
    // What a page's objects are written into.
    std::unique_ptr<char[]> page_;
};

// No less than what a snapshot of the group would take on its device now.
[[nodiscard]] byte_count snapshot_bytes(const group_objects&) noexcept;

} // namespace kwaque::metadata
