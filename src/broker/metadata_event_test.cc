#include "src/base/units.h"
#include "src/broker/metadata_event.h"
#include "src/metadata/apply.h"
#include "src/metadata/commands.h"
#include "src/metadata/group_machine.h"
#include "src/model/epoch.h"
#include "src/model/identity.h"
#include "src/model/outcome.h"
#include "src/model/position.h"
#include "src/model/topic_name.h"
#include "src/model/topic_policy.h"
#include "src/observability/event.h"
#include "src/raft/journal_types.h"
#include "src/resource/workload_class.h"
#include "src/runtime/time.h"

#include <gtest/gtest.h>

#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdint>
#include <set>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

namespace kwaque::broker {
namespace {
using metadata::command_kind;
using metadata::decision_reason;
using observability::event_field_key;

template<typename Id>
Id some() {
    std::array<std::uint8_t, 16> raw{};
    raw.fill(0x44);
    raw[8] = 0x84;
    return Id::make(raw).value();
}
model::range_id some_range() { return some<model::range_id>(); }
metadata::decision
of(command_kind kind, decision_reason reason, bool producers = false) {
    return {
      .kind = kind,
      .reason = reason,
      .range = producers ? model::range_id{} : some_range(),
      .items = 3,
      .bytes = byte_count{producers ? 0U : 700U},
      .from = model::range_logical_end{producers ? 0U : 5U},
      .to = model::range_logical_end{producers ? 0U : 9U}};
}
// The event as whoever reads it has it: its fields' names and values.
std::string read(const metadata_event& made, observability::event_kind kind) {
    const auto request = observability::event_request::make(
      {.kind = kind,
       .severity = made.severity,
       .monotonic = runtime::monotonic_time{1},
       .wall = runtime::wall_time{1},
       .workload = resource::workload_class::maintenance},
      made.fields());
    if (!request) return "refused";
    std::string all = made.severity == observability::event_severity::warning
                        ? "warning"
                        : "info";
    for (const auto& field : made.fields()) {
        all += ' ';
        all += observability::descriptor_for(field.key)->name;
        all += '=';
        if (
          field.key == event_field_key::range_id
          || field.key == event_field_key::topic_id)
            all += "it";
        else if (const auto text = field.value.as_text())
            all += *text;
        else
            all += std::to_string(field.value.as_unsigned().value());
    }
    return all;
}

std::string
read(const metadata::decision& what, raft::log_index at = raft::log_index{17}) {
    return read(
      event_of(at, what), observability::event_kind::metadata_decision);
}

TEST(DecisionEventTest, SaysWhatWasDoneAndWhy) {
    using enum command_kind;
    EXPECT_EQ(
      read(of(expire_segments, decision_reason::retention_time)),
      "info operation=expire_segments reason=retention_time items=3 "
      "occurrence=17 range_id=it expected=5 actual=9 bytes=700");
    EXPECT_EQ(
      read(of(trim_range, decision_reason::operator_request)),
      "info operation=trim_range reason=operator_request items=3 "
      "occurrence=17 range_id=it expected=5 actual=9 bytes=700");
    EXPECT_EQ(
      read(of(declare_lost, decision_reason::operator_request)),
      "warning operation=declare_lost reason=operator_request items=3 "
      "occurrence=17 range_id=it expected=5 actual=9 bytes=700");
    // What a segment holds is known with its seal alone.
    EXPECT_EQ(
      read(of(begin_roll, decision_reason::device_low)),
      "info operation=begin_roll reason=device_low items=3 occurrence=17 "
      "range_id=it expected=5 actual=9");
    EXPECT_EQ(
      read(of(expire_producers, decision_reason::memory, true), {}),
      "info operation=expire_producers reason=memory items=3");
}

TEST(DecisionEventTest, EveryReasonHasItsWord) {
    std::set<std::string> met;
    for (auto why = decision_reason::retention_time;
         why <= decision_reason::device_stalled;
         why = static_cast<decision_reason>(static_cast<int>(why) + 1))
        EXPECT_TRUE(met.insert(read(of(command_kind::begin_roll, why))).second);
    EXPECT_EQ(met.size(), 11U);
    EXPECT_FALSE(met.contains("refused"));
}

// A command of a topic, with what it was answered.
metadata::command made(metadata::command_body body) {
    return {
      .id = some<model::command_id>(),
      .proposed_at = {},
      .wall_at = {},
      .body = std::move(body)};
}
std::string
read(const metadata::command& what, metadata::command_answer answer) {
    const auto topic = some<model::topic_id>();
    const auto event = event_of(
      {.group = {raft::group_kind::vnode, 7},
       .at = raft::log_index{17},
       .what = what,
       .answer = answer,
       .topic = topic,
       .name = "orders"});
    return read(event, observability::event_kind::metadata_command);
}
TEST(CommandEventTest, SaysWhatWasDoneAndWhatWasThere) {
    using enum model::metadata_result;
    const auto topic = some<model::topic_id>();
    const auto epoch = model::topic_epoch::make(3).value();
    const auto version = model::policy_version::make(4).value();
    const auto policy
      = model::topic_policy::make(model::standard_topic_policy).value();
    const auto answer = [](model::metadata_result with, std::uint64_t number) {
        return metadata::command_answer::with(with, number);
    };
    const std::string of = " topic_id=it vnode=7 occurrence=17";
    const auto seal = made(metadata::seal_topic{topic, epoch, {}});
    EXPECT_EQ(
      read(seal, answer(applied, 4)),
      "info operation=seal_topic outcome=applied" + of);
    EXPECT_EQ(
      read(seal, answer(stale_epoch, 5)),
      "info operation=seal_topic outcome=stale_epoch" + of
        + " expected=3 actual=5");
    EXPECT_EQ(
      read(seal, answer(illegal_transition, 4)),
      "info operation=seal_topic outcome=illegal_transition" + of);
    EXPECT_EQ(
      read(
        made(metadata::alter_topic_policy{topic, version, policy, {}}),
        answer(outcome_unknown, 9)),
      "info operation=alter_topic_policy outcome=outcome_unknown" + of
        + " expected=4 actual=9");
    EXPECT_EQ(
      read(
        made(metadata::update_range_policy{some_range(), version, policy}),
        answer(applied, 4)),
      "info operation=update_range_policy outcome=applied" + of
        + " range_id=it");
}
// The line of a new topic names what its creator did, and that of an alteration
// what became other than it was, in the words of the broker's file: what
// somebody named, what was left to the defaults again, and what made way.
TEST(CommandEventTest, SaysWhatAPolicyBecame) {
    using enum model::policy_field;
    constexpr std::uint64_t minute = 60'000'000'000;
    const auto topic = some<model::topic_id>();
    const auto line = [&](
                        const metadata::command_body& body,
                        std::uint64_t number,
                        const model::topic_policy* before) {
        const auto what = made(body);
        const auto text = line_of({.group = {raft::group_kind::vnode, 7},
                                   .at = raft::log_index{17},
                                   .what = what,
                                   .answer = metadata::command_answer::with(
                                     model::metadata_result::applied, number),
                                   .topic = topic,
                                   .name = "orders",
                                   .before = before})
                            .value_or("");
        // Between whose it is and who asked for it.
        const auto from = text.find("\"orders\"") + 8;
        return text.substr(from, text.find(" request=") - from);
    };
    auto values = model::standard_topic_policy;
    const auto standard = model::topic_policy::make(values).value();
    const auto create = [&](const model::topic_policy& policy) {
        return line(
          metadata::create_topic{
            topic,
            some<model::tenant_id>(),
            model::topic_name::make("orders").value(),
            some_range(),
            policy,
            {}},
          0,
          nullptr);
    };
    EXPECT_EQ(create(standard), "");
    values.name(retention_time, 2'880 * minute);
    values.name(retry_depth, 4);
    const auto first = model::topic_policy::make(values).value();
    EXPECT_EQ(create(first), " retry_depth=4 retention_ms=172800000");

    auto next = model::standard_topic_policy;
    next.name(retention_time, 4'320 * minute);
    next.name(retention_bytes, 5'368'709'120);
    // Nobody named this one.
    next.assign(segment_lifetime, 30 * minute);
    const auto second = model::topic_policy::make(next).value();
    const auto alter =
      [&](const model::topic_policy& from, const model::topic_policy& to) {
          return line(
            metadata::alter_topic_policy{
              topic, model::policy_version::make(4).value(), to, {}},
            5,
            &from);
      };
    const auto lifetime = std::to_string(
      standard.values().number(segment_lifetime) / 1'000'000);
    EXPECT_EQ(
      alter(first, second),
      " policy_version=5 retry_depth=4->8(default) segment_lifetime_ms="
        + lifetime
        + "(default)->1800000(default) retention_ms=172800000->259200000 "
          "retention_bytes=null(default)->5368709120");
    // The same value, which somebody stands by from now on.
    auto named = next;
    named.name(retry_depth, 8);
    EXPECT_EQ(
      alter(second, model::topic_policy::make(named).value()),
      " policy_version=5 retry_depth=8(default)->8");
}

TEST(CommandEventTest, EveryCommandOfATopicHasItsWord) {
    std::set<std::string> met;
    for (const auto& one : metadata::command_table) {
        if (!metadata::changes_a_topic(one.kind)) continue;
        const auto topic = some<model::topic_id>();
        const auto range = some_range();
        const auto epoch = model::topic_epoch::make(1).value();
        const auto version = model::policy_version::make(1).value();
        const auto policy
          = model::topic_policy::make(model::standard_topic_policy).value();
        const std::vector<metadata::command_body> all{
          metadata::create_topic{
            topic,
            some<model::tenant_id>(),
            model::topic_name::make("orders").value(),
            range,
            policy,
            {}},
          metadata::seal_topic{topic, epoch, {}},
          metadata::topic_sealed{topic},
          metadata::delete_topic{topic, epoch, {}},
          metadata::purge_topic{topic},
          metadata::alter_topic_policy{topic, version, policy, {}},
          metadata::seal_range{range},
          metadata::delete_range{range},
          metadata::update_range_policy{range, version, policy}};
        const auto body = std::ranges::find(
          all, one.kind, [](const auto& of) { return metadata::kind_of(of); });
        ASSERT_NE(body, all.end());
        const auto text = read(
          made(*body),
          metadata::command_answer::with(
            model::metadata_result::applied, std::uint64_t{0}));
        EXPECT_NE(text, "refused");
        EXPECT_TRUE(met.insert(text).second);
    }
    EXPECT_EQ(met.size(), 9U);
}

} // namespace
} // namespace kwaque::broker
