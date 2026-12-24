#include "src/broker/device_states.h"
#include "src/observability/event.h"
#include "src/runtime/time.h"

#include <gtest/gtest.h>

#include <array>
#include <cstddef>
#include <cstdint>
#include <vector>

namespace {

using kwaque::broker::broker_device_states;
using kwaque::broker::device_event_reason;
using kwaque::broker::device_event_state;
using kwaque::broker::device_state_change;
using kwaque::broker::told_bit;
using kwaque::broker::told_devices;
using kwaque::broker::told_flag;

// A view that tells a state the pass it changes.
constexpr kwaque::runtime::monotonic_duration no_delay{};

// Every shard's answer in turn, as one sampler pass asks them, gathering what
// changed, one pass a second.
struct pass final {
    broker_device_states& view;
    std::vector<device_state_change>& changes;
    std::uint64_t seconds{0};

    void operator()(unsigned shards, const std::vector<told_devices>& told) {
        for (unsigned shard = 0; shard != shards; ++shard)
            view.told(shard, told[shard]);
        const auto found = view.judge(
          kwaque::runtime::monotonic_time{++seconds * 1'000'000'000});
        for (const auto& changed : found.view())
            changes.push_back(changed);
    }
};

told_devices flags(std::size_t device, kwaque::broker::told_flags set) {
    told_devices told;
    told.flags[device] = set;
    return told;
}

// A device fills and is freed: low on every shard, then full raised by one
// shard's refused write, then room again. low, full and in_service once each,
// whatever the shard count.
TEST(DeviceStatesTest, AFillAndFreeCycleIsThreeChangesAtAnyShardCount) {
    for (const unsigned shards : {1U, 4U}) {
        broker_device_states view{shards, 2, no_delay};
        std::vector<device_state_change> changes;
        pass asked{view, changes};
        const auto low = told_bit(told_flag::low);
        const auto full = told_bit(told_flag::full);
        std::vector<told_devices> told(shards, flags(1, low));
        asked(shards, told);
        asked(shards, told);
        told[shards - 1] = flags(
          1,
          static_cast<kwaque::broker::told_flags>(
            low | full | told_bit(told_flag::quota)));
        asked(shards, told);
        asked(shards, told);
        told.assign(shards, told_devices{});
        asked(shards, told);
        asked(shards, told);
        ASSERT_EQ(changes.size(), 3U) << shards;
        EXPECT_EQ(changes[0].state, device_event_state::low);
        EXPECT_EQ(changes[1].state, device_event_state::full);
        EXPECT_TRUE(changes[1].quota);
        EXPECT_EQ(changes[2].state, device_event_state::in_service);
        for (const auto& changed : changes)
            EXPECT_EQ(changed.ordinal, 1U);
    }
}

// The worst state any shard holds is the device's: a state moving from one
// shard to another inside a pass changes nothing, and a lesser state left
// after the worst clears is one change.
TEST(DeviceStatesTest, TheWorstStateAnyShardHoldsIsTheDevices) {
    broker_device_states view{3, 1, no_delay};
    std::vector<device_state_change> changes;
    pass asked{view, changes};
    std::vector<told_devices> told(3);
    told[0] = flags(0, told_bit(told_flag::stale));
    told[2] = flags(0, told_bit(told_flag::low));
    asked(3, told);
    told[1] = flags(0, told_bit(told_flag::stale));
    told[0] = {};
    asked(3, told);
    told[1] = {};
    asked(3, told);
    ASSERT_EQ(changes.size(), 2U);
    EXPECT_EQ(changes[0].state, device_event_state::stale);
    EXPECT_EQ(changes[1].state, device_event_state::low);
}

// A pool whose read fails is stale once, and in service once it reads again.
TEST(DeviceStatesTest, AStalePoolIsTwoChanges) {
    broker_device_states view{2, 1, no_delay};
    std::vector<device_state_change> changes;
    pass asked{view, changes};
    std::vector<told_devices> told(2, flags(0, told_bit(told_flag::stale)));
    for (int round = 0; round != 5; ++round)
        asked(2, told);
    told.assign(2, told_devices{});
    for (int round = 0; round != 5; ++round)
        asked(2, told);
    ASSERT_EQ(changes.size(), 2U);
    EXPECT_EQ(changes[0].state, device_event_state::stale);
    EXPECT_EQ(changes[1].state, device_event_state::in_service);
}

// A device set aside, as three shards report it, is told once; nothing a
// shard tells of it later changes it.
TEST(DeviceStatesTest, ASetAsideIsToldOnceAndIsFinal) {
    broker_device_states view{3, 2, no_delay};
    std::vector<device_state_change> changes;
    pass asked{view, changes};
    EXPECT_TRUE(view.set_aside(1));
    EXPECT_FALSE(view.set_aside(1));
    EXPECT_FALSE(view.set_aside(1));
    EXPECT_FALSE(view.set_aside(7));
    asked(3, std::vector<told_devices>(3, flags(1, told_bit(told_flag::low))));
    EXPECT_TRUE(changes.empty());
    EXPECT_EQ(view.current(1), device_event_state::set_aside);
    EXPECT_TRUE(view.aside(1));
}

// A stall moves the gauge, not the state the device's events tell.
TEST(DeviceStatesTest, AStallChangesNoEventedState) {
    broker_device_states view{2, 1, no_delay};
    std::vector<device_state_change> changes;
    pass asked{view, changes};
    std::vector<told_devices> told(2);
    told[1] = flags(0, told_bit(told_flag::stalled));
    for (int round = 0; round != 60; ++round) {
        asked(2, told);
        told[1].flags[0] = static_cast<kwaque::broker::told_flags>(
          told[1].flags[0] ^ told_bit(told_flag::stalled));
    }
    EXPECT_TRUE(changes.empty());
}

// Each state and reason has its closed event text, in its role, and the log
// lines say its words.
TEST(DeviceStatesTest, EveryStateAndReasonHasItsEventText) {
    using kwaque::observability::event_field_key;
    for (const auto state :
         {device_event_state::in_service,
          device_event_state::low,
          device_event_state::stale,
          device_event_state::full,
          device_event_state::set_aside}) {
        const auto* text = kwaque::observability::descriptor_for(
          kwaque::broker::device_state_text(state));
        ASSERT_NE(text, nullptr);
        EXPECT_EQ(text->role, event_field_key::state);
        EXPECT_EQ(text->value, kwaque::broker::device_words(state));
    }
    EXPECT_FALSE(kwaque::broker::device_reason_text(device_event_reason::none));
    EXPECT_EQ(kwaque::broker::device_words(device_event_reason::none), "none");
    for (const auto reason :
         {device_event_reason::space,
          device_event_reason::quota,
          device_event_reason::inodes,
          device_event_reason::unsampled,
          device_event_reason::io_error,
          device_event_reason::read_only,
          device_event_reason::gone,
          device_event_reason::permission}) {
        const auto id = kwaque::broker::device_reason_text(reason);
        ASSERT_TRUE(id);
        const auto* text = kwaque::observability::descriptor_for(*id);
        ASSERT_NE(text, nullptr);
        EXPECT_EQ(text->role, event_field_key::reason);
        EXPECT_EQ(text->value, kwaque::broker::device_words(reason));
    }
    EXPECT_TRUE(
      kwaque::observability::event_field_is_allowed(
        kwaque::observability::event_kind::device_state_changed,
        event_field_key::device));
}

// A filesystem hovering at its floor, low and with room on alternate passes
// for a minute: low once, and in service once, 10 s after the last pass that
// found it low. A worse state inside the 10 s is told at once.
TEST(DeviceStatesTest, ABetterStateIsToldOnlyAfterItsDelay) {
    broker_device_states view{
      2, 1, kwaque::runtime::monotonic_duration{10'000'000'000}};
    std::vector<device_state_change> changes;
    pass asked{view, changes};
    const std::vector<told_devices> low(2, flags(0, told_bit(told_flag::low)));
    const std::vector<told_devices> room(2);
    for (int flap = 0; flap != 30; ++flap) {
        asked(2, low);
        asked(2, room);
    }
    ASSERT_EQ(changes.size(), 1U);
    EXPECT_EQ(changes[0].state, device_event_state::low);
    // The last low pass was at 59 s: nothing is told before 69 s.
    for (int quiet = 0; quiet != 8; ++quiet)
        asked(2, room);
    EXPECT_EQ(changes.size(), 1U);
    EXPECT_EQ(view.current(0), device_event_state::in_service);
    asked(2, room);
    ASSERT_EQ(changes.size(), 2U);
    EXPECT_EQ(changes[1].state, device_event_state::in_service);
    // Worse at once, even inside a delay.
    std::vector<told_devices> full(2);
    full[1] = flags(0, told_bit(told_flag::full));
    asked(2, low);
    asked(2, room);
    asked(2, full);
    ASSERT_EQ(changes.size(), 4U);
    EXPECT_EQ(changes[2].state, device_event_state::low);
    EXPECT_EQ(changes[3].state, device_event_state::full);
}

// A better state is told only once nothing worse held within the delay, and
// what is told is the worst held within it: from full, nine passes low and one
// with room tell low 10 s after full last held, and in service 10 s after
// low last held, never in service while low held a second before.
TEST(DeviceStatesTest, TheWorstStateHeldWithinTheDelayIsTold) {
    broker_device_states view{
      1, 1, kwaque::runtime::monotonic_duration{10'000'000'000}};
    std::vector<device_state_change> changes;
    pass asked{view, changes};
    const std::vector<told_devices> full{flags(0, told_bit(told_flag::full))};
    const std::vector<told_devices> low{flags(0, told_bit(told_flag::low))};
    const std::vector<told_devices> room(1);
    asked(1, full);
    for (int pass = 0; pass != 9; ++pass)
        asked(1, low);
    asked(1, room);
    ASSERT_EQ(changes.size(), 2U);
    EXPECT_EQ(changes[0].state, device_event_state::full);
    EXPECT_EQ(changes[1].state, device_event_state::low);
    // Low last held at 10 s: in service at 20 s and not before.
    for (int pass = 0; pass != 8; ++pass)
        asked(1, room);
    EXPECT_EQ(changes.size(), 2U);
    asked(1, room);
    ASSERT_EQ(changes.size(), 3U);
    EXPECT_EQ(changes[2].state, device_event_state::in_service);
    // The gauge reads what held at the last judgement, with no delay.
    EXPECT_EQ(view.current(0), device_event_state::in_service);
}

// The gauge shows the worst of what holds, in its value order.
TEST(DeviceStatesTest, TheGaugeShowsTheWorstOfWhatHolds) {
    using kwaque::metric_device_state;
    using kwaque::broker::device_gauge_input;
    using kwaque::broker::device_gauge_state;
    const device_gauge_input sampled{.sampled = true};
    EXPECT_EQ(device_gauge_state(sampled), metric_device_state::healthy);
    EXPECT_EQ(
      device_gauge_state({.sampled = true, .alert = true}),
      metric_device_state::alert);
    EXPECT_EQ(
      device_gauge_state(
        {.held = device_event_state::low, .sampled = true, .alert = true}),
      metric_device_state::low);
    EXPECT_EQ(
      device_gauge_state({.held = device_event_state::low}),
      metric_device_state::stale);
    EXPECT_EQ(
      device_gauge_state({.held = device_event_state::stale, .sampled = true}),
      metric_device_state::stale);
    EXPECT_EQ(
      device_gauge_state({.held = device_event_state::full}),
      metric_device_state::full);
    EXPECT_EQ(
      device_gauge_state({.stalled = true, .held = device_event_state::full}),
      metric_device_state::stalled);
    EXPECT_EQ(
      device_gauge_state({.aside = true, .stalled = true, .sampled = true}),
      metric_device_state::failed);
    EXPECT_EQ(
      device_gauge_state(
        {.held = device_event_state::set_aside, .sampled = true}),
      metric_device_state::failed);
}

} // namespace
