#include "src/base/units.h"
#include "src/codec/wire.h"
#include "src/metadata/apply.h"
#include "src/metadata/apply_steps.h"
#include "src/metadata/commands.h"
#include "src/metadata/objects.h"
#include "src/metadata/objects_held.h"
#include "src/metadata/objects_range.h"
#include "src/metadata/objects_topic.h"
#include "src/metadata/state_walk.h"
#include "src/metadata/tests/group_fixture.h"
#include "src/model/epoch.h"
#include "src/model/identity.h"
#include "src/model/identity_mint.h"
#include "src/model/keyspace.h"
#include "src/model/metadata_group.h"
#include "src/model/outcome.h"
#include "src/model/served_time.h"
#include "src/model/topic_name.h"
#include "src/model/topic_policy.h"
#include "src/model/topic_state.h"
#include "src/model/vnode.h"
#include "src/raft/snapshot_format.h"

#include <gtest/gtest.h>

#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdint>
#include <expected>
#include <map>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <utility>
#include <variant>
#include <vector>

namespace kwaque::metadata {
namespace {
using model::metadata_result;
using model::topic_state;
using testing::epoch;
using testing::held_group;
using enum model::metadata_result;

command_verdict answers(metadata_result what, std::uint64_t number = 0) {
    return command_answer::with(what, number);
}
command_verdict names(metadata_result what, const model::topic_id& topic) {
    return command_answer::with(what, topic);
}
constexpr auto defect(command_defect why) {
    return command_verdict{std::unexpected(why)};
}
const topic& at(const held_group& of, const model::topic_id& id) {
    const auto* found = of.objects.topics.find(id);
    EXPECT_NE(found, nullptr);
    return *found;
}

// A group with one topic, in a state that commands brought it to, and its range
// with it.
struct one_topic final {
    explicit one_topic(topic_state to = topic_state::active)
      : body(group.topic_of(group.name("orders"))) {
        EXPECT_EQ(group.run(body, created), names(applied, body.topic));
        const auto id = body.topic;
        if (to == topic_state::active) return;
        if (to == topic_state::deleting) {
            EXPECT_EQ(
              group.run(delete_topic{id, epoch(1), {}}), answers(applied, 2));
            range_goes();
            return;
        }
        EXPECT_EQ(group.run(seal_topic{id, epoch(1), {}}), answers(applied, 2));
        range_ends();
        if (to == topic_state::sealed)
            EXPECT_EQ(group.run(topic_sealed{id}), answers(applied, 3));
    }
    [[nodiscard]] const topic& it() const { return at(group, body.topic); }
    // It has no segment, and waits for none.
    void range_ends() {
        EXPECT_EQ(group.run(seal_range{body.first_range}), answers(applied, 2));
    }
    void range_goes() {
        EXPECT_TRUE(group.run(delete_range{body.first_range}));
        EXPECT_EQ(group.objects.ranges.find(body.first_range), nullptr);
    }

    held_group group;
    model::command_id created{testing::identity<model::command_id>(group.ids)};
    create_topic body;
};
constexpr std::array all_states{
  topic_state::active,
  topic_state::sealing,
  topic_state::sealed,
  topic_state::deleting};

TEST(TopicApplyTest, ACreateMakesTheTopicItsRangeAndItsName) {
    one_topic of;
    const auto& made = of.it();
    const auto stamp = of.group.objects.self->last_proposed_at;
    EXPECT_EQ(
      made,
      (topic{
        .id = of.body.topic,
        .tenant = of.group.tenant,
        .name = of.body.name,
        .creating_command = of.created,
        .epoch = epoch(1),
        .created_at = stamp,
        .changed_at = stamp,
        .policy_version = model::policy_version::make(1).value(),
        .policy = of.body.policy,
        .largest_batch = of.body.policy.values().maximum_batch_bytes,
        .state = topic_state::active,
        .answers = {}}));
    const auto* row = of.group.objects.topic_ranges.find(
      {of.body.topic, of.body.first_range});
    ASSERT_NE(row, nullptr);
    EXPECT_TRUE(is_valid(*row));
    EXPECT_EQ(row->created_at, stamp);
    EXPECT_FALSE(row->place.retired);
    EXPECT_TRUE(is_one_history(std::array{row}));
    const auto* first = of.group.objects.ranges.find(of.body.first_range);
    ASSERT_NE(first, nullptr);
    EXPECT_EQ(first->topic, of.body.topic);
    EXPECT_EQ(first->interval, model::keyspace_interval::root());
    EXPECT_EQ(first->state, model::range_state::active);
    EXPECT_EQ(first->policy, of.body.policy);
    EXPECT_EQ(first->created_at, stamp);
    EXPECT_EQ(first->next_generation.value(), 1U);
    EXPECT_FALSE(first->active);
    EXPECT_EQ(of.group.objects.names.find(made.key()), &made);
}

// A name that is taken is answered before anything else is looked at, and the
// request that took it is told of its own topic.
TEST(TopicApplyTest, ANameIsTakenOnce) {
    one_topic of;
    const auto pages = of.group.snapshot();
    auto again = of.group.topic_of(of.body.name);
    EXPECT_EQ(of.group.judged(again), answers(name_taken));
    EXPECT_EQ(
      of.group.judged(again, of.created), names(same_request, of.body.topic));
    EXPECT_EQ(of.group.judged(of.body), answers(name_taken));
    EXPECT_EQ(of.group.snapshot(), pages);
    // Applied all the same, as when two were accepted side by side.
    EXPECT_EQ(of.group.run(again), answers(name_taken));
    EXPECT_EQ(
      of.group.run(again, of.created), names(same_request, of.body.topic));
    EXPECT_EQ(of.group.objects.topics.size(), 1U);
    EXPECT_EQ(of.group.objects.topic_ranges.size(), 1U);
    EXPECT_EQ(of.group.objects.ranges.size(), 1U);
    // Another tenant's name is another name.
    auto other = of.group.topic_of(of.body.name);
    other.tenant = testing::identity<model::tenant_id>(of.group.ids);
    EXPECT_EQ(of.group.run(other), names(applied, other.topic));
    EXPECT_EQ(of.group.objects.names.size(), 2U);
}

TEST(TopicApplyTest, ANameThatWasFreedNamesAnotherTopic) {
    one_topic of;
    ASSERT_EQ(
      of.group.run(delete_topic{of.body.topic, epoch(1), {}}),
      answers(applied, 2));
    EXPECT_EQ(of.group.objects.names.size(), 0U);
    const auto next = of.group.topic_of(of.body.name);
    ASSERT_EQ(of.group.run(next), names(applied, next.topic));
    EXPECT_EQ(
      of.group.objects.names.find(at(of.group, next.topic).key()),
      &at(of.group, next.topic));
    // The old one goes and leaves the name where it is.
    of.range_goes();
    EXPECT_EQ(of.group.run(purge_topic{of.body.topic}), answers(applied, 0));
    EXPECT_EQ(of.group.objects.names.size(), 1U);
    EXPECT_EQ(of.group.objects.topics.size(), 1U);
}

// A command that comes twice is told of the topic that it made as long as that
// is there, its name taken by another or not. The same request in a command of
// its own, with identities of its own, finds only a name that is taken: one
// that is free makes another topic.
TEST(TopicApplyTest, ACreateThatComesAgainFindsItsTopic) {
    one_topic of{topic_state::deleting};
    EXPECT_EQ(
      of.group.run(of.body, of.created), names(same_request, of.body.topic));
    EXPECT_EQ(of.group.objects.names.size(), 0U);
    const auto next = of.group.topic_of(of.body.name);
    ASSERT_EQ(of.group.run(next, of.created), names(applied, next.topic));
    EXPECT_EQ(
      of.group.run(of.body, of.created), names(same_request, of.body.topic));
    EXPECT_EQ(of.group.objects.names.size(), 1U);
}

TEST(TopicApplyTest, AnIdentityIsGivenOnce) {
    one_topic of;
    auto same_topic = of.group.topic_of(of.group.name("b"));
    same_topic.topic = of.body.topic;
    auto same_range = of.group.topic_of(of.group.name("c"));
    same_range.first_range = of.body.first_range;
    const auto pages = of.group.snapshot();
    for (const auto& body : {same_topic, same_range}) {
        EXPECT_EQ(
          of.group.judged(body), defect(command_defect::taken_identity));
        EXPECT_EQ(of.group.run(body), defect(command_defect::taken_identity));
    }
    EXPECT_EQ(of.group.snapshot(), pages);
}

// Each key that a command writes under is one of the group's, or no proposer
// made the command.
TEST(TopicApplyTest, EveryKeyIsTheGroups) {
    constexpr std::uint32_t ring = 8;
    held_group group{3, ring};
    held_group other{4, ring};
    const auto good = group.topic_of(group.name("orders"));
    auto name = good, topic = good, range = good;
    name.name = [&] {
        for (std::uint64_t i = 0;; ++i) {
            auto drawn = testing::named("n" + std::to_string(i));
            if (
              model::vnode_of(
                ring, model::key_hash(model::name_key{group.tenant, drawn}))
              != 3)
                return drawn;
        }
    }();
    topic.topic = other.here<model::topic_id>();
    range.first_range = other.here<model::range_id>();
    for (const auto& body : {name, topic, range})
        EXPECT_EQ(group.run(body), defect(command_defect::foreign_group));
    EXPECT_EQ(group.objects.topics.size(), 0U);
    EXPECT_EQ(group.run(good), names(applied, good.topic));
    EXPECT_EQ(other.run(good), defect(command_defect::foreign_group));
    for (const auto& body : std::initializer_list<held_group::body>{
           seal_topic{good.topic, epoch(1), {}},
           topic_sealed{good.topic},
           delete_topic{good.topic, epoch(1), {}},
           purge_topic{good.topic}})
        EXPECT_EQ(other.run(body), defect(command_defect::foreign_group));
    // A catalog has no topics at all.
    group_objects catalog{{model::group_kind::shard_catalog, 0}};
    catalog.self = group_state{
      catalog_identity{
        testing::identity<model::cluster_id>(group.ids),
        testing::identity<model::broker_id>(group.ids),
        1},
      model::served_time{1}};
    EXPECT_EQ(
      apply(catalog, model::log_index{2}, group.made(good), nullptr),
      defect(command_defect::foreign_group));
}

// What identity_mint draws near a name is taken at every size of ring.
TEST(TopicApplyTest, WhatIsMintedNearANameIsTaken) {
    for (const std::uint32_t ring : {1U, 2U, 4U, 256U, 1'024U, 4'096U}) {
        testing::draws from{ring};
        const auto tenant = testing::identity<model::tenant_id>(from);
        const auto name = testing::named("orders");
        const auto near = model::key_hash(model::name_key{tenant, name});
        held_group group{model::vnode_of(ring, near), ring};
        const create_topic body{
          .topic
          = model::mint_object_id_near<model::topic_id>(from, near).get(),
          .tenant = tenant,
          .name = name,
          .first_range
          = model::mint_object_id_near<model::range_id>(from, near).get(),
          .policy = testing::standard_policy(),
          .note = {}};
        EXPECT_EQ(group.run(body), names(applied, body.topic)) << ring;
    }
}

// Every command from every state: what the table says, the same said twice, and
// a refused one leaves every byte but the group's time.
TEST(TopicApplyTest, EveryStepIsTheTables) {
    const auto body_of = [](command_kind kind, const topic& of) {
        held_group::body made = tick{};
        switch (kind) {
        case command_kind::seal_topic:
            made = seal_topic{of.id, of.epoch, {}};
            break;
        case command_kind::topic_sealed:
            made = topic_sealed{of.id};
            break;
        case command_kind::delete_topic:
            made = delete_topic{of.id, of.epoch, {}};
            break;
        case command_kind::purge_topic:
            made = purge_topic{of.id};
            break;
        default:
            ADD_FAILURE();
        }
        return made;
    };
    const auto leads_to = [](command_kind kind) {
        return kind == command_kind::seal_topic     ? topic_state::sealing
               : kind == command_kind::topic_sealed ? topic_state::sealed
                                                    : topic_state::deleting;
    };
    std::size_t gone = 0, refusals = 0;
    for (const auto& steps : topic_step_table)
        for (const auto from : all_states) {
            // As it is meant, beside the table: by row its command, by column
            // active, sealing, sealed and deleting.
            using enum step;
            constexpr std::array<std::array<step, 4>, 4> meant{
              {{goes, done, done, refused},
               {refused, goes, done, refused},
               {goes, goes, goes, done},
               {refused, refused, refused, goes}}};
            const auto row = static_cast<std::size_t>(
              &steps - topic_step_table.data());
            const auto expected = meant.at(row).at(
              static_cast<std::size_t>(from) - 1);
            EXPECT_EQ(step_of(steps.kind, from), expected);
            SCOPED_TRACE(
              std::to_string(static_cast<int>(steps.kind)) + " from "
              + std::to_string(static_cast<int>(from)));
            one_topic of{from};
            const topic before = of.it();
            const auto body = body_of(steps.kind, before);
            const auto told = of.group.judged(body);
            EXPECT_EQ(of.it(), before);
            EXPECT_EQ(of.group.run(body), told);
            const auto* after = of.group.objects.topics.find(before.id);
            switch (step_of(steps.kind, from)) {
            case step::refused:
                ++refusals;
                EXPECT_EQ(
                  told,
                  answers(
                    illegal_transition, static_cast<std::uint64_t>(from)));
                [[fallthrough]];
            case step::done:
                ASSERT_NE(after, nullptr);
                EXPECT_EQ(*after, before);
                break;
            case step::goes:
                if (steps.kind == command_kind::purge_topic) {
                    ++gone;
                    EXPECT_EQ(told, answers(applied, 0));
                    EXPECT_EQ(after, nullptr);
                    break;
                }
                ASSERT_NE(after, nullptr);
                EXPECT_EQ(told, answers(applied, before.epoch.value() + 1));
                EXPECT_EQ(after->state, leads_to(steps.kind));
                EXPECT_EQ(after->epoch.value(), before.epoch.value() + 1);
                EXPECT_EQ(
                  after->changed_at, of.group.objects.self->last_proposed_at);
                EXPECT_EQ(after->created_at, before.created_at);
            }
            // Once more, as another request.
            if (!after) {
                EXPECT_EQ(of.group.run(body), answers(not_found));
                continue;
            }
            const topic stands = *after;
            const auto again = of.group.run(body);
            EXPECT_EQ(of.it(), stands);
            if (step_of(steps.kind, from) == step::refused)
                EXPECT_EQ(again, told);
            else
                EXPECT_EQ(again, answers(applied, stands.epoch.value()));
        }
    EXPECT_EQ(gone, 1U);
    EXPECT_EQ(refusals, 6U);
}

TEST(TopicApplyTest, OnlyWhatItsClientSawIsChanged) {
    for (const auto from :
         {topic_state::active, topic_state::sealing, topic_state::sealed}) {
        one_topic of{from};
        const topic before = of.it();
        const auto now = before.epoch.value();
        for (const auto other : {now - 1, now + 1}) {
            if (other == 0) continue;
            EXPECT_EQ(
              of.group.run(delete_topic{before.id, epoch(other), {}}),
              answers(stale_epoch, now));
            // One whose work stands is told so, whatever it saw.
            EXPECT_EQ(
              of.group.run(seal_topic{before.id, epoch(other), {}}),
              from == topic_state::active ? answers(stale_epoch, now)
                                          : answers(applied, now));
        }
        EXPECT_EQ(of.it(), before);
    }
    held_group none;
    const auto id = none.here<model::topic_id>();
    for (const auto& body : std::initializer_list<held_group::body>{
           seal_topic{id, epoch(1), {}},
           topic_sealed{id},
           delete_topic{id, epoch(1), {}},
           purge_topic{id}})
        EXPECT_EQ(none.run(body), answers(not_found));
}

// A retry is answered what its first copy was, however far the topic went on.
TEST(TopicApplyTest, ARetryIsAnsweredAsItsFirstCopy) {
    one_topic of;
    const auto id = of.body.topic;
    const auto sealing = testing::identity<model::command_id>(of.group.ids);
    const auto deleting = testing::identity<model::command_id>(of.group.ids);
    const seal_topic seal{id, epoch(1), {}};
    const delete_topic away{id, epoch(3), {}};
    ASSERT_EQ(of.group.run(seal, sealing), answers(applied, 2));
    of.range_ends();
    ASSERT_EQ(of.group.run(topic_sealed{id}), answers(applied, 3));
    EXPECT_EQ(of.group.run(seal, sealing), answers(applied, 2));
    ASSERT_EQ(of.group.run(away, deleting), answers(applied, 4));
    const topic before = of.it();
    EXPECT_EQ(of.group.run(seal, sealing), answers(applied, 2));
    EXPECT_EQ(of.group.run(away, deleting), answers(applied, 4));
    // The same number for another change is another request.
    EXPECT_EQ(
      of.group.run(seal, deleting),
      answers(
        illegal_transition, static_cast<std::uint64_t>(topic_state::deleting)));
    EXPECT_EQ(of.it(), before);
    ASSERT_EQ(before.answers.size(), 2U);
    EXPECT_EQ(before.answers[0].command, sealing);
    EXPECT_EQ(before.answers[0].epoch, epoch(2));
    EXPECT_EQ(before.answers[1].change, topic_change::deleted);
}

// A request is what it asks and its number together: one number may seal a
// topic and delete it, and each retry finds its own answer.
TEST(TopicApplyTest, OneNumberMayMakeTwoChanges) {
    one_topic of;
    const auto id = of.body.topic;
    const auto both = testing::identity<model::command_id>(of.group.ids);
    ASSERT_EQ(
      of.group.run(seal_topic{id, epoch(1), {}}, both), answers(applied, 2));
    ASSERT_EQ(
      of.group.run(delete_topic{id, epoch(2), {}}, both), answers(applied, 3));
    EXPECT_EQ(
      of.group.run(seal_topic{id, epoch(1), {}}, both), answers(applied, 2));
    EXPECT_EQ(
      of.group.run(delete_topic{id, epoch(2), {}}, both), answers(applied, 3));
    EXPECT_EQ(of.it().answers.size(), 2U);
}

// The same work over one vnode, or over many, is answered the same and makes
// the same objects: nothing of them tells where they lie.
TEST(TopicApplyTest, TheRingShowsNowhere) {
    struct made final {
        std::vector<command_verdict> told;
        std::map<std::pair<raft::snapshot_class, std::string>, std::string>
          objects;
        bool operator==(const made&) const = default;
    };
    const auto over = [](std::uint32_t ring) {
        testing::draws from{99};
        const auto tenant = testing::identity<model::tenant_id>(from);
        std::map<std::uint32_t, std::unique_ptr<held_group>> groups;
        std::vector<create_topic> topics;
        made all;
        std::uint64_t stamp = 1'000'000;
        const auto run = [&](std::uint64_t key, held_group::body body) {
            auto& group = groups[model::vnode_of(ring, key)];
            if (!group)
                group = std::make_unique<held_group>(
                  model::vnode_of(ring, key), ring);
            command what{
              .id = testing::identity<model::command_id>(from),
              .proposed_at = model::served_time{++stamp},
              .wall_at = {},
              .body = std::move(body)};
            all.told.push_back(group->apply(what));
        };
        for (int i = 0; i != 400; ++i) {
            if (topics.empty() || from.below(3) == 0) {
                const auto name = testing::named(
                  "topic" + std::to_string(from.below(150)));
                const auto near = model::key_hash(
                  model::name_key{tenant, name});
                topics.push_back(
                  {.topic = model::mint_object_id_near<model::topic_id>(
                              from, near)
                              .get(),
                   .tenant = tenant,
                   .name = name,
                   .first_range = model::mint_object_id_near<model::range_id>(
                                    from, near)
                                    .get(),
                   .policy = testing::standard_policy(),
                   .note = {}});
                run(near, topics.back());
                continue;
            }
            const auto id = topics[from.below(topics.size())].topic;
            const auto seen = epoch(1 + from.below(3));
            switch (from.below(4)) {
            case 0:
                run(model::key_hash(id), seal_topic{id, seen, {}});
                break;
            case 1:
                run(model::key_hash(id), topic_sealed{id});
                break;
            case 2:
                run(model::key_hash(id), delete_topic{id, seen, {}});
                break;
            default:
                run(model::key_hash(id), purge_topic{id});
            }
        }
        const auto keep = [&all](raft::snapshot_class of, const auto& table) {
            table.each(std::nullopt, [&](const auto&, const auto& object) {
                std::string text(encoded_bytes(object).value(), '?');
                codec::wire_writer out{std::span{text}};
                write(out, object);
                all.objects.emplace(
                  std::pair{of, text.substr(0, 32)}, std::move(text));
                return true;
            });
        };
        for (const auto& [number, group] : groups) {
            keep(raft::snapshot_class::topics, group->objects.topics);
            keep(
              raft::snapshot_class::topic_ranges, group->objects.topic_ranges);
            keep(raft::snapshot_class::ranges, group->objects.ranges);
        }
        return all;
    };
    const auto one = over(1);
    EXPECT_GT(one.objects.size(), 100U);
    for (const std::uint32_t ring : {4U, 256U})
        EXPECT_TRUE(over(ring) == one) << ring;
}

// Once a seal's answer was given up, whoever asks for it again on a topic that
// is being deleted is told that it is not known.
TEST(TopicApplyTest, AnAnswerThatWasGivenUpIsNotKnown) {
    one_topic of;
    const auto id = of.body.topic;
    const auto sealing = testing::identity<model::command_id>(of.group.ids);
    const seal_topic seal{id, epoch(1), {}};
    ASSERT_EQ(of.group.run(seal, sealing), answers(applied, 2));
    // As four alterations after it leave it.
    of.group.objects.topics.change(id, of.group.at, [&](topic& it) {
        it.answers.clear();
        for (std::size_t i = 0; i != topic_answers_max; ++i)
            it.answers.push_back(
              {testing::identity<model::command_id>(of.group.ids),
               topic_change::altered,
               epoch(2),
               model::policy_version::make(1).value()});
    });
    const auto oldest = of.it().answers.front().command;
    EXPECT_EQ(of.group.run(seal, sealing), answers(applied, 2));
    ASSERT_EQ(
      of.group.run(delete_topic{id, epoch(2), {}}), answers(applied, 3));
    EXPECT_EQ(of.group.run(seal, sealing), answers(outcome_unknown, 3));
    const auto& kept = of.it().answers;
    ASSERT_EQ(kept.size(), topic_answers_max);
    EXPECT_EQ(kept.back().change, topic_change::deleted);
    EXPECT_TRUE(std::ranges::none_of(kept, [&](const topic_answer& one) {
        return one.command == oldest;
    }));
}

// Rows go so many an apply, and the topic with the last of them.
TEST(TopicApplyTest, APurgeGoesInPieces) {
    for (const std::size_t rows :
         {std::size_t{1},
          purged_rows_max - 1,
          purged_rows_max,
          purged_rows_max + 1,
          std::size_t{8'191}}) {
        one_topic of;
        // Beside them stand other topics', before and after.
        std::vector<create_topic> others;
        for (int i = 0; i != 12; ++i) {
            others.push_back(
              of.group.topic_of(of.group.name("other" + std::to_string(i))));
            ASSERT_TRUE(of.group.run(others.back()));
        }
        const auto id = of.body.topic;
        for (std::size_t i = 1; i != rows; ++i) {
            topic_range row{
              .place
              = {.range = testing::identity<model::range_id>(of.group.ids),
                 .topic = id,
                 .generation = model::range_generation::make(1).value()},
              .routing_epoch = model::range_routing_epoch::make(1).value(),
              .created_at = model::served_time{1},
              .retired_at = {}};
            of.group.objects.topic_ranges.insert(row.key(), row, of.group.at);
        }
        ASSERT_EQ(
          of.group.run(delete_topic{id, epoch(1), {}}), answers(applied, 2));
        of.range_goes();
        const auto pieces = (rows + purged_rows_max - 1) / purged_rows_max;
        for (std::size_t i = 0; i != pieces; ++i) {
            const auto before = of.group.objects.topic_ranges.size();
            const bool last = i + 1 == pieces;
            ASSERT_EQ(
              of.group.run(purge_topic{id}), answers(applied, last ? 0 : 1))
              << rows << ' ' << i;
            EXPECT_LE(
              before - of.group.objects.topic_ranges.size(), purged_rows_max);
            EXPECT_EQ(of.group.objects.topics.find(id) == nullptr, last);
        }
        EXPECT_EQ(of.group.run(purge_topic{id}), answers(not_found));
        EXPECT_EQ(of.group.objects.topic_ranges.size(), others.size());
        for (const auto& other : others)
            EXPECT_NE(
              of.group.objects.topic_ranges.find(
                {other.topic, other.first_range}),
              nullptr);
    }
}

// The price that a command was given as it was proposed covers what it adds as
// it is applied, whatever else was accepted between the two and whether a walk
// keeps the old values or not.
TEST(TopicApplyTest, APriceCoversItsCommand) {
    for (std::uint64_t seed = 0; seed != 300; ++seed) {
        testing::draws from{seed};
        held_group group;
        std::vector<create_topic> made;
        std::unique_ptr<state_walk> walk;
        for (int round = 0; round != 30; ++round) {
            struct proposed final {
                command what;
                command_growth price;
            };
            std::vector<proposed> accepted;
            const auto count = 1 + from.below(6);
            for (std::uint64_t i = 0; i != count; ++i) {
                held_group::body body = tick{};
                if (made.empty() || from.below(4) == 0) {
                    const auto fresh = group.topic_of(group.name(
                      std::string(1 + from.below(200), 'n')
                      + std::to_string(made.size())));
                    made.push_back(fresh);
                    body = fresh;
                } else {
                    const auto& one = made[from.below(made.size())];
                    const auto id = one.topic;
                    const auto* there = group.objects.topics.find(id);
                    const auto seen = there ? there->epoch : epoch(1);
                    switch (from.below(7)) {
                    case 6:
                        body = alter_topic_policy{
                          id,
                          there ? there->policy_version
                                : model::policy_version::make(1).value(),
                          testing::standard_policy(),
                          {}};
                        break;
                    case 0:
                        body = seal_topic{id, seen, {}};
                        break;
                    case 4:
                        body = seal_range{one.first_range};
                        break;
                    case 5:
                        body = delete_range{one.first_range};
                        break;
                    case 1:
                        body = topic_sealed{id};
                        break;
                    case 2:
                        body = delete_topic{id, seen, {}};
                        break;
                    default:
                        body = purge_topic{id};
                    }
                }
                auto what = group.made(body);
                // One that would do nothing is answered and never accepted.
                const auto judged = judge(group.objects, what);
                if (
                  !judged || judged->result != applied
                  || !changes(group.objects, what))
                    continue;
                const auto price = growth(group.objects, what);
                EXPECT_EQ(
                  price.grows, std::holds_alternative<create_topic>(what.body));
                accepted.push_back({std::move(what), price});
            }
            for (auto& one : accepted) {
                if (from.below(8) == 0) {
                    walk.reset();
                    if (from.below(3) != 0)
                        walk = std::make_unique<state_walk>(
                          group.objects, group.account, group.at);
                }
                one.what.proposed_at = model::served_time{
                  (group.at.value() + 1) * 1'000};
                const auto before = group.objects.held();
                const auto kept = walk ? testing::most_kept(
                                           group.objects, one.what.body)
                                       : 0;
                ASSERT_TRUE(group.apply(one.what));
                const auto after = group.objects.held();
                ASSERT_LE(after, before + one.price.most.value() + kept)
                  << seed << ' ' << round;
            }
            if (walk && from.below(2) == 0) static_cast<void>(walk->next());
        }
        walk.reset();
        EXPECT_EQ(group.account.held().value(), group.objects.held());
        // And the sums are those of what is there.
        std::uint64_t sum = group.objects.names.size()
                            * topic_names::charge().value();
        if (group.objects.names.size() != 0)
            sum += topic_names::nodes().value();
        const auto add = [&](const auto& table) {
            if (table.size() != 0) sum += table.nodes().value();
            table.each(std::nullopt, [&](const auto&, const auto& object) {
                sum += table.charge(object).value();
                return true;
            });
        };
        add(group.objects.topics);
        add(group.objects.topic_ranges);
        add(group.objects.ranges);
        EXPECT_EQ(sum, group.objects.held());
    }
}

} // namespace
} // namespace kwaque::metadata
