#include "src/base/units.h"
#include "src/codec/digest.h"
#include "src/metadata/apply.h"
#include "src/metadata/commands.h"
#include "src/metadata/objects_held.h"
#include "src/metadata/objects_manifest.h"
#include "src/metadata/objects_topic.h"
#include "src/metadata/tests/group_fixture.h"
#include "src/metadata/tests/range_fixture.h"
#include "src/metadata/tests/state_fixture.h"
#include "src/metadata/tests/state_model.h"
#include "src/model/epoch.h"
#include "src/model/identity.h"
#include "src/model/metadata_group.h"
#include "src/model/outcome.h"
#include "src/model/served_time.h"
#include "src/model/topic_name.h"
#include "src/model/vnode.h"
#include "src/runtime/time.h"

#include <gtest/gtest.h>

#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <deque>
#include <memory>
#include <optional>
#include <set>
#include <string>
#include <utility>
#include <vector>

namespace kwaque::metadata::testing {
namespace {
constexpr std::uint32_t ring = 2;
constexpr model::group_id mine{model::group_kind::vnode, 0};

// Every command over a few names, topics, ranges and requests: right and wrong,
// of this vnode and of the other. The ranges take no segments.
class universe final {
public:
    universe(std::size_t requests, std::size_t name_count)
      : tenant(identity<model::tenant_id>(ids_)) {
        for (std::size_t i = 0; i != requests; ++i)
            requests_.push_back(identity<model::command_id>(ids_));
        std::vector names{name(0, "one"), name(0, "two")};
        names.resize(name_count, names.front());
        const std::array topics{id<model::topic_id>(0), id<model::topic_id>(0)};
        const std::array ranges{id<model::range_id>(0), id<model::range_id>(0)};
        const auto elsewhere = id<model::topic_id>(1);
        for (const auto& request : requests_) {
            for (const auto& topic : topics)
                for (const auto& range : ranges)
                    for (const auto& name : names)
                        put(request, made(topic, name, range));
            for (const auto& topic : topics)
                for (std::uint64_t seen = 1; seen != 6; ++seen) {
                    put(request, seal_topic{topic, epoch(seen), {}});
                    put(request, delete_topic{topic, epoch(seen), {}});
                }
        }
        const auto& request = requests_.front();
        for (const auto& topic : topics) {
            put(request, topic_sealed{topic});
            put(request, purge_topic{topic});
        }
        for (const auto& range : ranges) {
            put(request, seal_range{range});
            put(request, delete_range{range});
        }
        put(request, tick{});
        // What no proposer makes.
        put(request, made(elsewhere, names[0], ranges[0]));
        put(request, made(topics[0], name(1, "far"), ranges[0]));
        put(request, made(topics[0], names[0], id<model::range_id>(1)));
        put(request, seal_topic{elsewhere, epoch(1), {}});
        put(request, topic_sealed{elsewhere});
        put(request, delete_topic{elsewhere, epoch(1), {}});
        put(request, purge_topic{elsewhere});
        put(request, seal_range{id<model::range_id>(1)});
        const auto first = model::policy_version::make(1).value();
        put(
          request, alter_topic_policy{elsewhere, first, standard_policy(), {}});
        put(
          request,
          update_range_policy{
            id<model::range_id>(1), first, standard_policy()});
        const auto far = id<model::range_id>(1);
        put(request, expire_segments{far, offset(1)});
        put(request, trim_range{far, offset(1), {}});
        put(request, segments_deleted{far, offset(1)});
        put(
          request,
          declare_lost{far, {}, {{{}, identity<model::segment_id>(ids_)}}});
        const auto cluster = identity<model::cluster_id>(ids_);
        put(request, vnode_bootstrap{0, {cluster, ring, tenant}});
        put(request, vnode_bootstrap{1, {cluster, ring, std::nullopt}});
        put(
          request,
          catalog_bootstrap{0, {cluster, identity<model::broker_id>(ids_), 1}});
    }
    [[nodiscard]] const std::vector<command>& commands() const {
        return commands_;
    }

private:
    template<typename Id>
    Id id(std::uint32_t vnode) {
        for (;;) {
            const auto drawn = identity<Id>(ids_);
            if (model::vnode_of(ring, model::key_hash(drawn)) == vnode)
                return drawn;
        }
    }
    model::topic_name name(std::uint32_t vnode, const std::string& begins) {
        for (int i = 0;; ++i) {
            auto drawn = named(begins + std::to_string(i));
            if (
              model::vnode_of(
                ring, model::key_hash(model::name_key{tenant, drawn}))
              == vnode)
                return drawn;
        }
    }
    create_topic
    made(model::topic_id topic, model::topic_name name, model::range_id range) {
        return {topic, tenant, std::move(name), range, standard_policy(), {}};
    }
    void put(const model::command_id& request, command_body body) {
        commands_.push_back(
          {.id = request,
           .proposed_at = {},
           .wall_at = {},
           .body = std::move(body)});
    }

    draws ids_{29};

public:
    model::tenant_id tenant;

private:
    std::vector<model::command_id> requests_;
    std::vector<command> commands_;
};

struct reached final {
    state_model model;
    // None before the group is made.
    std::vector<page> pages;
    // The last command.
    model::log_index at{};
};

// Of the state as a reader has it, whoever changes it on.
std::unique_ptr<bare_group> group_of_state(const reached& at) {
    if (at.pages.empty()) return std::make_unique<bare_group>(mine);
    return loaded(mine, at.pages, at.at);
}

// Every state that these commands lead to, from none at all, each with every
// command: the machine answers and does what the model says, a command that is
// not applied changes nothing, one that comes twice does no more than once, and
// what is written of a state is read back as it is. In `left_behind` are the
// states of a range that is planned for by a policy which it does not have.
void every_command_in_every_state(
  const std::vector<command>& commands,
  reached first,
  std::size_t& states,
  std::uint64_t* left_behind = nullptr) {
    // The other vnode of the ring, which nothing is done to.
    held_group beside{1, ring};
    std::deque<reached> next;
    std::set<std::string> seen;
    next.push_back(std::move(first));
    seen.insert(next.front().model.key());
    std::uint64_t steps = 0, changed_by = 0, defects = 0, behind = 0;
    while (!next.empty()) {
        auto from = std::move(next.front());
        next.pop_front();
        auto still = group_of_state(from);
        ASSERT_TRUE(still);
        ASSERT_EQ(from.model.differs_from(still->objects), "");
        if (still->objects.ahead != planned_load{}) ++behind;
        if (!from.pages.empty()) {
            ASSERT_EQ(bytes_of(still->snapshot()), bytes_of(from.pages));
            // The other vnode is of another cluster, which is a fault of its
            // own that every state has.
            const std::array<const group_objects*, 2> vnodes{
              &still->objects, &beside.objects};
            examination of{vnodes};
            while (of.next()) {
            }
            std::vector<examined_fault> faults;
            std::vector<examined_step> owed;
            from.model.examined(faults, owed);
            faults.push_back({relation::vnode, beside.objects.group, {}, {}});
            ASSERT_EQ(of.faults().size(), faults.size())
              << "after " << seen.size() << " states, "
              << from.model.topics().size() << " topics, "
              << from.model.ranges().size() << " ranges";
            for (const auto& one : of.faults())
                ASSERT_TRUE(std::ranges::contains(faults, one))
                  << to_string(one.what);
            ASSERT_EQ(of.owed().size(), owed.size());
            for (const auto& one : of.owed())
                ASSERT_TRUE(std::ranges::contains(owed, one));
        }
        auto stands = from.model;
        for (const auto& one : commands) {
            ++steps;
            auto what = one;
            // A tick states how much later it comes: nothing else ages what
            // there is.
            const bool ages = one.proposed_at.is_valid();
            const auto now = stands.newest() + 1'000
                             + one.proposed_at.nanoseconds();
            what.proposed_at = model::served_time{now};
            const auto judged = judge(still->objects, what);
            auto model = stands;
            const auto expected = model.apply(what);
            ASSERT_EQ(judged, expected);
            // Nobody who is told that a roll failed throws away a segment that
            // the range goes on with.
            if (
              const auto* failed = std::get_if<fail_roll>(&what.body);
              failed && judged
              && judged->result == model::metadata_result::applied) {
                const auto after = model.ranges().find(failed->range);
                const auto* open = after == model.ranges().end()
                                     ? nullptr
                                     : after->second.open();
                ASSERT_TRUE(!open || open->id != failed->successor);
            }
            if (!judged) ++defects;
            const bool goes = ages ? model.key() != stands.key()
                                   : model.key(now) != stands.key(now);
            // Whoever asks whether there is anything to do is told right; some
            // have only a time to keep.
            const auto kind = kind_of(what.body);
            const bool keeps_time = kind == command_kind::tick
                                    || kind == command_kind::init_producer
                                    || kind == command_kind::producers_active;
            if (judged && judged->result == model::metadata_result::applied) {
                const bool changes = metadata::changes(still->objects, what);
                ASSERT_TRUE(keeps_time ? changes || !goes : changes == goes);
            }
            if (!goes) {
                ASSERT_EQ(still->apply(what), expected);
                ASSERT_EQ(model.differs_from(still->objects), "");
                // What it says of when a producer was in use.
                if (model.producers() != stands.producers())
                    from = {model, still->snapshot(), still->at};
                stands = std::move(model);
                continue;
            }
            ++changed_by;
            auto changed = group_of_state(from);
            // As late as the commands before it have made it.
            changed->objects.self = still->objects.self;
            ASSERT_EQ(changed->apply(what), expected);
            ASSERT_EQ(model.differs_from(changed->objects), "");
            reached to{model, changed->snapshot(), changed->at};
            // Again, as one that was sent twice.
            what.proposed_at = model::served_time{model.newest() + 1'000};
            const auto twice = model.apply(what);
            ASSERT_EQ(model.key(), to.model.key());
            ASSERT_EQ(changed->apply(what), twice);
            ASSERT_EQ(model.differs_from(changed->objects), "");
            if (seen.insert(to.model.key()).second)
                next.push_back(std::move(to));
        }
        // One that comes with a time that has been changes nothing at all.
        auto late = commands.front();
        late.proposed_at = model::served_time{stands.newest()};
        ASSERT_FALSE(still->apply(late));
        ASSERT_EQ(stands.differs_from(still->objects), "");
    }
    std::printf(
      "%zu states, %llu commands, %llu of them changes, %llu defects, %llu "
      "with a range behind\n",
      seen.size(),
      static_cast<unsigned long long>(steps),
      static_cast<unsigned long long>(changed_by),
      static_cast<unsigned long long>(defects),
      static_cast<unsigned long long>(behind));
    states = seen.size();
    if (left_behind) *left_behind = behind;
}

TEST(StateSpaceTest, EveryCommandInEveryState) {
    std::size_t states = 0;
    every_command_in_every_state(
      universe{1, 2}.commands(), {state_model{0, ring}, {}}, states);
    EXPECT_EQ(states, 1'910U);
}
// Of two clients that ask for one name.
TEST(StateSpaceTest, EveryCommandOfTwoRequestsInEveryState) {
    const bool full = std::getenv("KWAQUE_FULL_SWEEPS") != nullptr;
    std::size_t states = 0;
    every_command_in_every_state(
      universe{2, full ? 2U : 1U}.commands(),
      {state_model{0, ring}, {}},
      states);
    EXPECT_EQ(states, full ? 55'074U : 13'650U);
}

// The same of one topic whose range takes segments, of which there are a few
// that are opened, rolled, failed and sealed at a few offsets, by whoever is
// right about the range and whoever is not.
enum class takes : std::uint8_t { rolls, retention };
std::size_t states_of_a_range(
  takes which_of, std::uint64_t generations, std::uint64_t offsets) {
    held_group group{0, ring, 31};
    const auto made = group.topic_of(group.name("t"));
    EXPECT_TRUE(group.run(made));
    const auto topic = made.topic;
    const auto range = made.first_range;
    const std::array segments{
      identity<model::segment_id>(group.ids),
      identity<model::segment_id>(group.ids)};
    std::vector<command> commands;
    const auto put = [&](command_body body) {
        commands.push_back(
          {.id = identity<model::command_id>(group.ids),
           .proposed_at = {},
           .wall_at = {},
           .body = std::move(body)});
    };
    const bool retains = which_of == takes::retention;
    // Of its topic only what lets the range go.
    for (std::uint64_t seen = 1; seen != (retains ? 2U : 4U); ++seen) {
        if (!retains) put(seal_topic{topic, epoch(seen), {}});
        put(delete_topic{topic, epoch(seen), {}});
    }
    if (!retains) put(topic_sealed{topic});
    if (!retains) put(purge_topic{topic});
    put(seal_range{range});
    put(delete_range{range});
    for (std::uint64_t which = 1; which <= generations; ++which)
        for (const auto& one : segments) {
            for (std::uint64_t at = 0; at != offsets; ++at)
                put(
                  open_segment{
                    .range = range,
                    .segment = one,
                    .generation = generation(which),
                    .origin = offset(at),
                    .limits = limits()});
            for (std::uint64_t at = 0; at != offsets; ++at)
                for (const auto& next : segments)
                    if (next != one && which != generations)
                        put(
                          begin_roll{
                            .range = range,
                            .active = one,
                            .active_generation = generation(which),
                            .cut = offset(at),
                            .successor = next,
                            .successor_generation = generation(which + 1),
                            .limits = limits(),
                            .reasons = end_reasons{end_reason::size}});
            for (std::uint64_t begin = 0; begin != offsets; ++begin)
                for (auto end = begin; end != offsets; ++end)
                    for (const bool ends : {false, true})
                        if (!retains || !ends)
                            put(
                              seal_segment{
                                .range = range,
                                .segment = one,
                                .generation = generation(which),
                                .begin = offset(begin),
                                .end = offset(end),
                                .facts = facts_of(begin, end),
                                .reasons = ends ? end_reasons{end_reason::stop}
                                                : end_reasons{}});
            // One that says that there was something else in it.
            auto other = facts_of(0, 1);
            other.content = codec::segment_content_digest{{9}};
            put(
              seal_segment{
                .range = range,
                .segment = one,
                .generation = generation(which),
                .begin = offset(0),
                .end = offset(1),
                .facts = other,
                .reasons = {}});
        }
    for (const auto& one : segments)
        for (std::uint64_t at = 0; at != offsets; ++at)
            for (const auto why :
                 {segment_failure::device, segment_failure::recovered}) {
                if (retains && why == segment_failure::recovered) continue;
                put(fail_roll{range, one, {}, offset(at), why});
                for (const auto& next : segments)
                    if (next != one)
                        put(fail_roll{range, one, next, offset(at), why});
            }
    if (retains) {
        // After one that was lost as it took appends.
        for (const auto& one : segments)
            for (std::uint64_t begin = 0; begin + 1 != offsets; ++begin)
                put(
                  open_segment{
                    .range = range,
                    .segment = one,
                    .generation = generation(generations),
                    .origin = offset(begin + segment_offsets_max),
                    .limits = limits()});
        for (std::uint64_t at = 1; at != offsets + 1; ++at) {
            put(segments_deleted{range, offset(at)});
            put(trim_range{range, offset(at), {}});
            put(expire_segments{range, offset(at)});
        }
        put(trim_range{range, offset(segment_offsets_max + 1), {}});
        put(segments_deleted{range, offset(segment_offsets_max)});
        for (const auto& one : segments)
            for (std::uint64_t at = 0; at + 1 != offsets; ++at) {
                put(declare_lost{range, {}, {{offset(at), one}}});
                put(
                  declare_lost{
                    range,
                    {},
                    {{offset(at), one},
                     {offset(at + 1), segments[one == segments[0] ? 1 : 0]}}});
            }
        // Longer than records are kept.
        put(tick{});
        commands.back().proposed_at = model::served_time{1'000'000'000'000'000};
    }
    const auto vnode = std::get<vnode_identity>(group.objects.self->identity);
    state_model model{0, ring};
    EXPECT_TRUE(model.apply(
      {.id = identity<model::command_id>(group.ids),
       .proposed_at = model::served_time{1'000},
       .wall_at = {},
       .body = vnode_bootstrap{0, vnode}}));
    EXPECT_TRUE(model.apply(
      {.id = group.objects.topics.find(topic)->creating_command,
       .proposed_at = model::served_time{2'000},
       .wall_at = {},
       .body = made}));
    std::size_t states = 0;
    every_command_in_every_state(
      commands, {std::move(model), group.snapshot(), group.at}, states);
    return states;
}
TEST(StateSpaceTest, EveryCommandOfARangeInEveryState) {
    EXPECT_EQ(states_of_a_range(takes::rolls, 3, 2), 3'506U);
    if (!std::getenv("KWAQUE_FULL_SWEEPS")) return;
    EXPECT_EQ(states_of_a_range(takes::rolls, 4, 2), 6'566U);
    EXPECT_EQ(states_of_a_range(takes::rolls, 3, 3), 33'418U);
}
// With what raises a range's start, takes its rows away or loses them.
TEST(StateSpaceTest, EveryCommandOfRetentionInEveryState) {
    EXPECT_EQ(states_of_a_range(takes::retention, 2, 2), 10'187U);
}

// The policy of one topic altered by three requests over a few of its versions,
// each of which is one policy, and taken by its range in any order, also before
// the topic has it, while both are sealed and deleted.
TEST(StateSpaceTest, EveryCommandOfAPolicyInEveryState) {
    held_group group{0, ring, 43};
    const auto policy = [](std::uint64_t version) {
        auto values = model::standard_topic_policy;
        // Less than the first, more than that, and less again.
        constexpr std::array<std::uint64_t, 5> days{0, 3, 1, 6, 2};
        values.name(
          model::policy_field::retention_time,
          days.at(version) * 86'400'000'000'000);
        values.name(
          model::policy_field::maximum_batch_bytes,
          version == 3 ? 2'000'000 : 1'500'000);
        return model::topic_policy::make(values).value();
    };
    const auto version = [](std::uint64_t value) {
        return model::policy_version::make(value).value();
    };
    const auto made = group.topic_of(group.name("t"), policy(1));
    ASSERT_TRUE(group.run(made));
    const auto topic = made.topic;
    const auto range = made.first_range;
    const std::array requests{
      identity<model::command_id>(group.ids),
      identity<model::command_id>(group.ids),
      identity<model::command_id>(group.ids)};
    std::vector<command> commands;
    const auto put = [&](const model::command_id& id, command_body body) {
        commands.push_back(
          {.id = id,
           .proposed_at = {},
           .wall_at = {},
           .body = std::move(body)});
    };
    for (const auto& request : requests) {
        for (std::uint64_t seen = 1; seen != 4; ++seen)
            put(
              request,
              alter_topic_policy{topic, version(seen), policy(seen + 1), {}});
        for (std::uint64_t seen = 1; seen != 4; ++seen) {
            put(request, seal_topic{topic, epoch(seen), {}});
            put(request, delete_topic{topic, epoch(seen), {}});
        }
    }
    const auto& step = requests.front();
    for (std::uint64_t which = 1; which != 5; ++which)
        put(step, update_range_policy{range, version(which), policy(which)});
    put(step, topic_sealed{topic});
    put(step, purge_topic{topic});
    put(step, seal_range{range});
    put(step, delete_range{range});
    const auto vnode = std::get<vnode_identity>(group.objects.self->identity);
    state_model model{0, ring};
    ASSERT_TRUE(model.apply(
      {.id = identity<model::command_id>(group.ids),
       .proposed_at = model::served_time{1'000},
       .wall_at = {},
       .body = vnode_bootstrap{0, vnode}}));
    ASSERT_TRUE(model.apply(
      {.id = group.objects.topics.find(topic)->creating_command,
       .proposed_at = model::served_time{2'000},
       .wall_at = {},
       .body = made}));
    std::size_t states = 0;
    std::uint64_t behind = 0;
    every_command_in_every_state(
      commands,
      {std::move(model), group.snapshot(), group.at},
      states,
      &behind);
    EXPECT_EQ(states, 10'704U);
    EXPECT_GT(behind, 100U);
}

// Two producers of two tenants, begun, fenced, kept and removed by whoever saw
// them in one of a few epochs.
TEST(StateSpaceTest, EveryCommandOfProducersInEveryState) {
    held_group group{0, ring, 37};
    std::array producers{
      group.here<model::producer_id>(), group.here<model::producer_id>()};
    std::ranges::sort(producers, canonical_order{});
    const std::array tenants{
      group.tenant, identity<model::tenant_id>(group.ids)};
    std::vector<command> commands;
    const auto put = [&](command_body body) {
        commands.push_back(
          {.id = identity<model::command_id>(group.ids),
           .proposed_at = {},
           .wall_at = {},
           .body = std::move(body)});
    };
    const auto at_epoch = [](std::uint64_t value) {
        return model::producer_epoch::make(value).value_or(
          model::producer_epoch{});
    };
    // An epoch more than those that there are comes to nothing new.
    constexpr std::uint64_t epochs = 4;
    for (const auto& one : producers)
        for (const auto& tenant : tenants) {
            put(init_producer{one, tenant, {}, true});
            for (std::uint64_t seen = 1; seen != epochs; ++seen)
                put(init_producer{one, tenant, at_epoch(seen), false});
        }
    for (std::uint64_t one = 1; one != epochs; ++one) {
        for (const auto& which : producers)
            for (const auto why : {expiry_reason::idle, expiry_reason::closed})
                put(
                  expire_producers{
                    why,
                    why == expiry_reason::closed ? runtime::monotonic_duration{}
                                                 : least_idle_time,
                    {{which, at_epoch(one)}}});
        for (std::uint64_t other = 1; other != epochs; ++other)
            put(
              expire_producers{
                expiry_reason::memory,
                least_idle_time,
                {{producers[0], at_epoch(one)},
                 {producers[1], at_epoch(other)}}});
    }
    put(producers_active{{producers[0]}});
    put(producers_active{{producers[0], producers[1]}});
    held_group far{1, ring};
    const auto elsewhere = far.here<model::producer_id>();
    put(init_producer{elsewhere, tenants[0], {}, true});
    put(
      expire_producers{expiry_reason::closed, {}, {{elsewhere, at_epoch(1)}}});
    put(producers_active{{elsewhere}});
    put(tick{});
    commands.back().proposed_at = model::served_time{
      least_idle_time.nanoseconds()};
    const auto vnode = std::get<vnode_identity>(group.objects.self->identity);
    state_model model{0, ring};
    ASSERT_TRUE(model.apply(
      {.id = identity<model::command_id>(group.ids),
       .proposed_at = model::served_time{1'000},
       .wall_at = {},
       .body = vnode_bootstrap{0, vnode}}));
    std::size_t states = 0;
    every_command_in_every_state(
      commands, {std::move(model), group.snapshot(), group.at}, states);
    EXPECT_EQ(states, 289U);
}

} // namespace
} // namespace kwaque::metadata::testing
