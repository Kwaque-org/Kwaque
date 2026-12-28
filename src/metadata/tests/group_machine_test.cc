#include "src/base/error.h"
#include "src/bytes/fragmented_buffer.h"
#include "src/metadata/commands.h"
#include "src/metadata/group_machine.h"
#include "src/metadata/objects.h"
#include "src/model/identity.h"
#include "src/raft/journal_types.h"
#include "src/raft/single_voter.h"
#include "src/raft/snapshot_source.h"
#include "src/runtime/time.h"

#include <gtest/gtest.h>

#include <array>
#include <cstdint>
#include <expected>
#include <initializer_list>
#include <optional>
#include <utility>

namespace kwaque::metadata {
namespace {
runtime::wall_time clock_now;

template<typename Id>
Id numbered(std::uint8_t value) {
    std::array<std::uint8_t, Id::width> bytes{};
    bytes.fill(value);
    return Id::make(bytes).value();
}
constexpr raft::group_id vnode(std::uint32_t number) {
    return {raft::group_kind::vnode, number};
}

class GroupMachineTest : public testing::Test {
protected:
    GroupMachineTest() { clock_now = runtime::wall_time{100}; }

    // A command of `group` that makes a vnode what it is.
    static bytes::fragmented_buffer first_of(std::uint32_t number) {
        return encode_command(
                 {.id = numbered<model::command_id>(1),
                  .proposed_at = runtime::wall_time{1},
                  .body
                  = vnode_bootstrap{number, {numbered<model::cluster_id>(2), 4, number == 0 ? std::optional{numbered<model::tenant_id>(3)} : std::nullopt}}})
          .value();
    }
    // The stamp it is given as the group's `index`th entry; applied then.
    std::int64_t
    taken(raft::group_id group, std::uint64_t index, bool applied = true) {
        auto data = first_of(group.number);
        const raft::log_command what{
          group, {raft::log_term{1}, raft::log_index{index}}, data};
        machine.stamp(what);
        if (applied) last = machine.apply(what);
        return decode_command(data).value().proposed_at.unix_nanoseconds();
    }

    group_machine machine{[]() noexcept { return clock_now; }};
    std::expected<void, errc> last;
};

TEST_F(GroupMachineTest, AStampIsAboveTheGroupsLastWhateverTheClockDoes) {
    EXPECT_EQ(taken(vnode(1), 2), 100);
    ASSERT_TRUE(last);
    EXPECT_EQ(
      machine.find(vnode(1))->last_proposed_at, runtime::wall_time{100});
    EXPECT_EQ(taken(vnode(1), 3, false), 101);
    // Accepted, and applied or not, it counts.
    EXPECT_EQ(taken(vnode(1), 4, false), 102);
    clock_now = runtime::wall_time{50};
    EXPECT_EQ(taken(vnode(1), 5, false), 103);
    EXPECT_EQ(taken(vnode(2), 2), 50);
    clock_now = runtime::wall_time{1000};
    EXPECT_EQ(taken(vnode(1), 6, false), 1000);
    EXPECT_EQ(taken(vnode(2), 3, false), 1000);
    clock_now = runtime::wall_time{-7};
    EXPECT_EQ(taken(vnode(3), 2), 1);
}

TEST_F(GroupMachineTest, TheFirstRefusalIsKept) {
    taken(vnode(0), 2);
    taken(vnode(1), 2);
    EXPECT_FALSE(machine.refused());
    taken(vnode(1), 3);
    EXPECT_EQ(last, std::unexpected(errc::malformed_data));
    taken(vnode(0), 3);
    ASSERT_TRUE(machine.refused());
    EXPECT_EQ(machine.refused()->group, vnode(1));
    EXPECT_EQ(machine.refused()->at, raft::log_index{3});
    EXPECT_EQ(machine.refused()->reason, errc::malformed_data);
}

// What a snapshot is told of a group goes on being what it was when the walk
// began; one with no command has nothing to tell.
TEST_F(GroupMachineTest, AWalkIsOverTheStateItBeganWith) {
    taken(vnode(1), 2);
    const auto walk = machine.walk(vnode(1));
    const auto state = *machine.find(vnode(1));
    machine = group_machine{[]() noexcept { return clock_now; }};
    const auto page = walk->next();
    ASSERT_TRUE(page);
    EXPECT_EQ(page->objects, raft::snapshot_class::group_state);
    EXPECT_EQ(page->count, 1U);
    EXPECT_EQ(
      decode_group_state({group_kind::vnode, 1}, page->encoded).value(), state);
    EXPECT_FALSE(walk->next());
    EXPECT_EQ(machine.find(vnode(1)), nullptr);
    EXPECT_FALSE(machine.walk(vnode(1))->next());
}
} // namespace
} // namespace kwaque::metadata
