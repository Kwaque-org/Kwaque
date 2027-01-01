#include "src/metadata/apply.h"
#include "src/metadata/commands.h"
#include "src/metadata/objects_topic.h"
#include "src/metadata/proposer.h"
#include "src/metadata/service.h"
#include "src/metadata/tests/group_fixture.h"
#include "src/metadata/tests/state_fixture.h"
#include "src/model/identity.h"
#include "src/model/metadata_group.h"
#include "src/model/outcome.h"
#include "src/model/served_time.h"
#include "src/model/topic_state.h"
#include "src/simulation/tests/metadata_checker.h"

#include <gtest/gtest.h>

#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <optional>
#include <string>
#include <utility>
#include <variant>
#include <vector>

namespace kwaque::simulation::testing {
namespace {
using metadata::command_answer;
using metadata::command_outcome;
using metadata::create_topic;
using metadata::testing::bare_group;
using metadata::testing::draws;
using metadata::testing::epoch;
using metadata::testing::identity;
using metadata::testing::named;
using enum model::metadata_result;
using model::proposer_outcome;

// One vnode, whose commands take effect at a moment of the case's choosing.
class machine final {
public:
    machine() {
        apply(
          {},
          metadata::vnode_bootstrap{
            0, {identity<model::cluster_id>(ids), 1, tenant}});
    }
    command_answer
    apply(const model::command_id& request, metadata::command_body body) {
        return group
          .apply(
            {.id = request.is_nil() ? identity<model::command_id>(ids)
                                    : request,
             .proposed_at = model::served_time{++time},
             .wall_at = {},
             .body = std::move(body)})
          .value();
    }
    create_topic made(const std::string& name) {
        return {
          identity<model::topic_id>(ids),
          tenant,
          named(name),
          identity<model::range_id>(ids),
          metadata::testing::standard_policy(),
          {}};
    }

    draws ids{53};
    model::tenant_id tenant = identity<model::tenant_id>(ids);
    bare_group group{{model::group_kind::vnode, 0}};
    std::uint64_t time{0};
};

TEST(MetadataCheckerTest, AnAnswerIsHeldToEveryOrder) {
    machine on;
    vnode_checker by{0, 1};
    const auto one = identity<model::command_id>(on.ids),
               other = identity<model::command_id>(on.ids);
    const auto first = by.ask({one, on.made("n")}),
               second = by.ask({other, on.made("n")});
    // Either may have come first, but one of them did.
    const auto topic = identity<model::topic_id>(on.ids);
    EXPECT_TRUE(by.answered(
      second, command_outcome{command_answer::with(applied, topic)}));
    EXPECT_FALSE(by.answered(
      first,
      command_outcome{
        command_answer::with(applied, identity<model::topic_id>(on.ids))}));
    EXPECT_FALSE(by.why().empty());
}
TEST(MetadataCheckerTest, WhatWasAnsweredCameBeforeWhatWasAskedAfter) {
    machine on;
    vnode_checker by{0, 1};
    const auto one = by.ask(
      {identity<model::command_id>(on.ids), on.made("n")});
    ASSERT_TRUE(by.answered(
      one,
      command_outcome{
        command_answer::with(applied, identity<model::topic_id>(on.ids))}));
    const auto look = by.ask({{}, read_name{on.tenant, "n"}});
    EXPECT_FALSE(by.answered(look, metadata::topic_found{std::nullopt}));
}
// One that has no answer may be found or not, once; one that was said not to
// have happened may not be found.
TEST(MetadataCheckerTest, WhatWasNotAnsweredIsEitherWay) {
    for (const bool happened : {false, true})
        for (const bool open : {false, true}) {
            machine on;
            vnode_checker by{0, 1};
            const auto request = identity<model::command_id>(on.ids);
            const auto body = on.made("n");
            const auto one = by.ask({request, on.made("n")});
            ASSERT_TRUE(by.answered(
              one,
              command_outcome{std::unexpected(
                open ? proposer_outcome::closed_after_acceptance
                     : proposer_outcome::closed_before_acceptance)}));
            by.life_ended();
            EXPECT_EQ(by.possible(), open ? 2U : 1U);
            if (happened) on.apply(request, body);
            EXPECT_EQ(by.is_seen(on.group.objects), open || !happened);
            if (!open && happened) continue;
            EXPECT_EQ(by.possible(), 1U);
            // It is known from then on.
            const auto look = by.ask({{}, read_name{on.tenant, "n"}});
            EXPECT_EQ(
              by.answered(look, metadata::topic_found{std::nullopt}),
              !happened);
            // Nor does it happen in a later life.
            if (happened) continue;
            on.apply(request, body);
            EXPECT_FALSE(by.is_seen(on.group.objects));
        }
}

// One that is still under way may happen at any time of its life, whatever was
// read before.
TEST(MetadataCheckerTest, WhoeverLeftMayBeHeardOfLater) {
    machine on;
    vnode_checker by{0, 1};
    const auto request = identity<model::command_id>(on.ids);
    const auto body = on.made("n");
    const auto one = by.ask({request, on.made("n")});
    ASSERT_TRUE(by.answered(
      one,
      command_outcome{
        std::unexpected(proposer_outcome::aborted_after_acceptance)}));
    const auto before = by.ask({{}, read_name{on.tenant, "n"}});
    ASSERT_TRUE(by.answered(before, metadata::topic_found{std::nullopt}));
    on.apply(request, body);
    const auto after = by.ask({{}, read_name{on.tenant, "n"}});
    ASSERT_TRUE(by.answered(
      after, metadata::topic_found{*on.group.objects.topics.find(body.topic)}));
    // Not twice, and it does not go again.
    const auto again = by.ask({{}, read_name{on.tenant, "n"}});
    EXPECT_FALSE(by.answered(again, metadata::topic_found{std::nullopt}));
}
TEST(MetadataCheckerTest, WhatWasSeenDidHappen) {
    machine on;
    vnode_checker by{0, 1};
    const auto request = identity<model::command_id>(on.ids);
    const auto body = on.made("n");
    const auto one = by.ask({request, on.made("n")});
    on.apply(request, body);
    const auto look = by.ask({{}, read_name{on.tenant, "n"}});
    ASSERT_TRUE(by.answered(
      look, metadata::topic_found{*on.group.objects.topics.find(body.topic)}));
    EXPECT_FALSE(by.answered(
      one,
      command_outcome{
        std::unexpected(proposer_outcome::closed_before_acceptance)}));
}
TEST(MetadataCheckerTest, OneIdentityIsOfOneTopic) {
    machine on;
    vnode_checker by{0, 1};
    const command_outcome same{
      command_answer::with(applied, identity<model::topic_id>(on.ids))};
    const auto one = by.ask(
      {identity<model::command_id>(on.ids), on.made("n")});
    ASSERT_TRUE(by.answered(one, same));
    const auto other = by.ask(
      {identity<model::command_id>(on.ids), on.made("m")});
    EXPECT_FALSE(by.answered(other, same));
}
// Of a topic that is read every part is what it would be.
TEST(MetadataCheckerTest, WhatIsReadIsComparedWhole) {
    for (int part = 0; part != 7; ++part) {
        machine on;
        vnode_checker by{0, 1};
        const auto request = identity<model::command_id>(on.ids);
        const auto body = on.made("n");
        const auto one = by.ask({request, on.made("n")});
        ASSERT_TRUE(by.answered(one, command_outcome{on.apply(request, body)}));
        auto there = *on.group.objects.topics.find(body.topic);
        switch (part) {
        case 1:
            there.name = named("m");
            break;
        case 2:
            there.creating_command = identity<model::command_id>(on.ids);
            break;
        case 3:
            there.tenant = identity<model::tenant_id>(on.ids);
            break;
        case 4:
            there.epoch = epoch(2);
            break;
        case 5:
            there.state = model::topic_state::sealing;
            break;
        case 6:
            there.answers.push_back(
              {.command = request,
               .change = metadata::topic_change::sealed,
               .epoch = epoch(1),
               .version = {}});
            break;
        default:
            break;
        }
        const auto look = by.ask({{}, read_topic{body.topic}});
        EXPECT_EQ(by.answered(look, metadata::topic_found{there}), part == 0)
          << part;
    }
}

struct counted final {
    std::uint64_t histories{0}, answers{0}, changed{0}, noticed{0};
};
// Commands at random, up to four under way at once, each taking effect at some
// moment between its asking and its answer; one answer in the history is
// another than was given, or none is.
bool holds(std::uint64_t seed, std::optional<std::size_t> wrong, counted& all) {
    machine on;
    draws from{seed};
    vnode_checker by{0, 1};
    struct pending final {
        vnode_checker::handle which;
        model::command_id request;
        metadata::command_body body;
        std::optional<command_answer> told;
    };
    std::vector<pending> under_way;
    std::vector<model::topic_id> topics;
    std::vector<model::command_id> requests;
    std::size_t answers = 0;
    for (int step = 0; step != 60 || !under_way.empty();) {
        const auto what = from.below(3);
        if (what == 0 && step != 60 && under_way.size() != 4) {
            ++step;
            auto request = !requests.empty() && from.below(4) == 0
                             ? requests[from.below(requests.size())]
                             : identity<model::command_id>(on.ids);
            requests.push_back(request);
            metadata::command_body body = on.made(
              "n" + std::to_string(from.below(2)));
            decltype(asked_of_vnode::what) asked = on.made(
              std::get<create_topic>(body).name.text().data());
            if (!topics.empty() && from.below(3) != 0) {
                const auto topic
                  = topics[topics.size() - 1 - from.below(topics.size()) / 2];
                const auto seen = epoch(1 + from.below(3));
                switch (from.below(4)) {
                case 0:
                    body = metadata::seal_topic{topic, seen, {}};
                    asked = metadata::seal_topic{topic, seen, {}};
                    break;
                case 1:
                    body = metadata::topic_sealed{topic};
                    asked = metadata::topic_sealed{topic};
                    break;
                case 2:
                    body = metadata::delete_topic{topic, seen, {}};
                    asked = metadata::delete_topic{topic, seen, {}};
                    break;
                default:
                    body = metadata::purge_topic{topic};
                    asked = metadata::purge_topic{topic};
                }
            }
            const auto which = by.ask({request, std::move(asked)});
            under_way.push_back({which, request, std::move(body), {}});
        } else if (!under_way.empty()) {
            const auto at = from.below(under_way.size());
            auto& one = under_way[at];
            if (!one.told) {
                one.told = on.apply(one.request, one.body);
                continue;
            }
            auto told = *one.told;
            if (wrong && answers == *wrong) {
                ++all.changed;
                // An answer of the same kind, which is wrong by one.
                if (told.result == applied && told.topic().is_nil())
                    told = command_answer::with(applied, told.number() + 1);
                else if (told.result == name_taken)
                    told = command_answer::with(
                      applied, identity<model::topic_id>(on.ids));
                else if (told.result == applied || told.result == same_request)
                    told = command_answer::with(name_taken, 0);
                else
                    told = command_answer::with(told.result, told.number() + 1);
            }
            ++answers;
            ++all.answers;
            if (
              !std::holds_alternative<create_topic>(one.body)
              || (told.result != applied && told.result != same_request)) {
            } else {
                topics.push_back(told.topic());
            }
            if (!by.answered(one.which, command_outcome{told})) return false;
            under_way.erase(
              under_way.begin() + static_cast<std::ptrdiff_t>(at));
        }
    }
    ++all.histories;
    by.life_ended();
    return by.is_seen(on.group.objects);
}

TEST(MetadataCheckerTest, TakesWhatHappenedAndNothingElse) {
    counted all;
    for (std::uint64_t seed = 1; seed != 151; ++seed) {
        ASSERT_TRUE(holds(seed, std::nullopt, all)) << "seed " << seed;
        for (const std::size_t wrong : {3U, 17U, 41U})
            if (!holds(seed, wrong, all)) ++all.noticed;
    }
    std::printf(
      "%llu histories, %llu answers; of %llu that were changed %llu noticed\n",
      static_cast<unsigned long long>(all.histories),
      static_cast<unsigned long long>(all.answers),
      static_cast<unsigned long long>(all.changed),
      static_cast<unsigned long long>(all.noticed));
    // One in a hundred is what another order would have answered.
    EXPECT_GE(all.noticed * 100, all.changed * 98);
}
} // namespace
} // namespace kwaque::simulation::testing
