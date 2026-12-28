#include "src/base/units.h"
#include "src/bytes/fragmented_buffer.h"
#include "src/raft/group_log.h"
#include "src/runtime/file_position.h"

#include <seastar/core/shared_ptr.hh>

#include <gtest/gtest.h>

#include <array>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <initializer_list>
#include <memory>
#include <optional>
#include <ostream>
#include <vector>

namespace kwaque::raft {

// Where a record lies, as a table states it: its entries, its file, its
// position in it and its size.
struct indexed final {
    std::uint64_t first, last;
    std::uint32_t file;
    std::uint64_t position;
    std::uint32_t bytes;
    bool operator==(const indexed&) const = default;
};
void PrintTo(const indexed& of, std::ostream* out) {
    *out << '{' << of.first << ", " << of.last << ", " << of.file << ", "
         << of.position << ", " << of.bytes << '}';
}

namespace {
// What a place takes: no history holds an allocation larger than one.
static_assert(sizeof(record_history::place) == 64);
static_assert(sizeof(term_history::place) <= 64);
static_assert(sizeof(configuration_history::place) <= 128);

replica_incarnation_id replica(std::uint8_t value) {
    std::array<std::uint8_t, replica_incarnation_id::width> bytes{};
    bytes.fill(value);
    return replica_incarnation_id::make(bytes).value();
}
entry_chain chain(std::uint64_t value) {
    codec::content_digest bytes{};
    for (std::size_t i = 0; i != 8; ++i)
        bytes[i] = static_cast<unsigned char>(value >> (8 * i));
    bytes[15] = 1;
    return entry_chain{bytes};
}

// A group whose changes are accepted, written and settled one at a time, as a
// journal does them.
class index final {
public:
    index() {
        journal_change state{
          group,
          hard_state{log_term{100}, std::nullopt, log_index{}, replica(1)}};
        settled(state);
    }
    explicit index(std::initializer_list<indexed> records)
      : index() {
        for (const auto& record : records)
            update(record);
    }
    // Accepts it, and no more yet.
    journal_change& accept(const indexed& record, std::uint64_t term = 1) {
        const auto& entries = entries_.emplace_back(
          record.last - record.first + 1,
          journal_entry_view{log_term{term}, entry_kind::no_op, &nothing_});
        auto& change = changes_.emplace_back(
          group, appended_entries{log_index{record.first}, entries});
        change.records.push_back(
          std::make_unique<record_history::place>(log_index{}, record_place{}));
        change.terms.push_back(
          std::make_unique<term_history::place>(log_index{}, log_term{term}));
        const auto source = group->chain_before(log_index{record.first});
        change.previous = source.known ? source.known->chain
                                       : chain(record.first - 1);
        group->accept(change);
        return change;
    }
    void update(const indexed& record) { settle(accept(record), record); }
    void settle(journal_change& change, const indexed& record) {
        change.records_begun = 1;
        change.records[0]->from = change.first;
        change.records[0]->value = {
          static_cast<std::uint16_t>(record.file),
          0,
          record.bytes,
          runtime::file_position{record.position},
          chain(record.first - 1)};
        change.chain = chain(record.last);
        static_cast<void>(group->settle(change));
    }
    [[nodiscard]] std::vector<indexed> records() const {
        std::vector<indexed> held;
        const auto last = group->last_index();
        for (auto at = group->first_index(); at <= last;) {
            const auto* place = group->records().at_or_before(at);
            const auto* after = group->records().after(at);
            const auto end = after ? log_index{after->from.value() - 1} : last;
            held.push_back(
              {place->from.value(),
               end.value(),
               place->value.file,
               place->value.position.value(),
               place->value.bytes});
            at = log_index{end.value() + 1};
        }
        return held;
    }
    void settled(journal_change& change) {
        group->begin_check();
        ASSERT_TRUE(group->check(change).has_value());
        ASSERT_TRUE(group->end_check().has_value());
        group->accept(change);
        static_cast<void>(group->settle(change));
    }

    group_log_ptr group = seastar::make_lw_shared<group_log>(
      group_id{group_kind::vnode, 0});

private:
    bytes::fragmented_buffer nothing_;
    std::deque<std::vector<journal_entry_view>> entries_;
    std::deque<journal_change> changes_;
};

// Every way a new record can fall on the ones before it: after them, at their
// last entry, inside one, at its first entry, or across several.
TEST(GroupLogTest, ARecordTakesThePlaceOfWhatItReplaces) {
    struct row final {
        std::initializer_list<indexed> held;
        indexed added;
        std::vector<indexed> result;
    };
    const std::initializer_list<indexed> two{
      {1, 9, 99, 50, 10}, {10, 20, 100, 100, 10}};
    const std::initializer_list<indexed> single{
      {1, 9, 99, 50, 10}, {10, 10, 100, 100, 10}};
    const std::initializer_list<indexed> three{
      {1, 4, 98, 40, 10}, {5, 9, 99, 50, 10}, {10, 10, 100, 100, 10}};
    const indexed one{1, 9, 99, 50, 10}, whole{10, 20, 100, 100, 10};
    const std::vector<row> rows{
      // Neighbours stay two records.
      {two, {21, 30, 100, 110, 10}, {one, whole, {21, 30, 100, 110, 10}}},
      {two, {21, 30, 101, 105, 10}, {one, whole, {21, 30, 101, 105, 10}}},
      {two,
       {20, 30, 101, 105, 10},
       {one, {10, 19, 100, 100, 10}, {20, 30, 101, 105, 10}}},
      {two,
       {15, 30, 100, 105, 10},
       {one, {10, 14, 100, 100, 10}, {15, 30, 100, 105, 10}}},
      {two,
       {15, 16, 100, 105, 10},
       {one, {10, 14, 100, 100, 10}, {15, 16, 100, 105, 10}}},
      {two, {5, 30, 101, 105, 10}, {{1, 4, 99, 50, 10}, {5, 30, 101, 105, 10}}},
      {two, {5, 20, 100, 100, 10}, {{1, 4, 99, 50, 10}, {5, 20, 100, 100, 10}}},
      {two, {5, 12, 101, 105, 10}, {{1, 4, 99, 50, 10}, {5, 12, 101, 105, 10}}},
      {two, {5, 9, 101, 105, 10}, {{1, 4, 99, 50, 10}, {5, 9, 101, 105, 10}}},
      {two, {10, 20, 101, 105, 10}, {one, {10, 20, 101, 105, 10}}},
      {two, {5, 5, 101, 105, 10}, {{1, 4, 99, 50, 10}, {5, 5, 101, 105, 10}}},
      {two, {10, 10, 101, 105, 10}, {one, {10, 10, 101, 105, 10}}},
      {two,
       {15, 15, 101, 105, 10},
       {one, {10, 14, 100, 100, 10}, {15, 15, 101, 105, 10}}},
      {two,
       {20, 20, 101, 105, 10},
       {one, {10, 19, 100, 100, 10}, {20, 20, 101, 105, 10}}},
      {two, {21, 21, 101, 105, 10}, {one, whole, {21, 21, 101, 105, 10}}},
      {single,
       {5, 8, 101, 105, 10},
       {{1, 4, 99, 50, 10}, {5, 8, 101, 105, 10}}},
      {single,
       {5, 10, 101, 105, 10},
       {{1, 4, 99, 50, 10}, {5, 10, 101, 105, 10}}},
      {single, {10, 15, 101, 105, 10}, {one, {10, 15, 101, 105, 10}}},
      {single,
       {11, 15, 101, 105, 10},
       {one, {10, 10, 100, 100, 10}, {11, 15, 101, 105, 10}}},
      {three,
       {3, 15, 101, 105, 10},
       {{1, 2, 98, 40, 10}, {3, 15, 101, 105, 10}}},
      {three, {3, 4, 101, 105, 10}, {{1, 2, 98, 40, 10}, {3, 4, 101, 105, 10}}},
      {three, {1, 15, 101, 105, 10}, {{1, 15, 101, 105, 10}}},
      {three, {1, 1, 101, 105, 10}, {{1, 1, 101, 105, 10}}}};
    for (std::size_t i = 0; i != rows.size(); ++i) {
        index held{rows[i].held};
        held.update(rows[i].added);
        EXPECT_EQ(held.records(), rows[i].result) << "row " << i;
    }
}

TEST(GroupLogDeathTest, AnAppendLeavesNoGap) {
    index held{{1, 9, 99, 50, 10}};
    EXPECT_DEATH(held.update({11, 12, 1, 1, 1}), "KQ-GROUP-LOG-APPEND");
    EXPECT_DEATH(held.update({0, 12, 1, 1, 1}), "KQ-GROUP-LOG-APPEND");
}

// Nor does it go back in terms, whether what it follows is durable or only
// accepted.
TEST(GroupLogDeathTest, AnAppendIsOfNoOlderTerm) {
    index held{{1, 9, 99, 50, 10}};
    const indexed waits{10, 12, 1, 1, 1};
    auto& change = held.accept(waits, 5);
    EXPECT_DEATH(held.accept({12, 12, 1, 1, 1}, 4), "KQ-GROUP-LOG-APPEND");
    EXPECT_DEATH(held.accept({13, 13, 1, 1, 1}, 4), "KQ-GROUP-LOG-APPEND");
    held.settle(change, waits);
}

// What a compacted log no longer holds, and what nothing brings back.
TEST(GroupLogDeathTest, AnAppendStartsAfterTheCompactedPart) {
    index held{{1, 5, 1, 0, 10}, {6, 10, 2, 0, 10}};
    const std::array members{voter_key{
      model::broker_id::make(
        std::array<std::uint8_t, model::broker_id::width>{1})
        .value(),
      replica(1)}};
    snapshot_reference reference{
      .last_index = log_index{5},
      .last_term = log_term{1},
      .file_count = 1,
      .root_bytes = byte_count{4096},
      .root_position = 8192,
      .root_digest = codec::immutable_object_digest{chain(9).bytes()},
      .state_bytes = byte_count{12288}};
    // Of another replica's log, which this one's entries go on from.
    snapshot_marker marker{
      held.group->id(),
      snapshot_marker_kind::installed,
      reference,
      chain(5),
      group_configuration::make({.voters = {members.begin(), members.end()}})
        .value()};
    journal_change installed{
      held.group, std::make_unique<snapshot_marker>(marker)};
    installed.configurations.push_back(
      std::make_unique<configuration_history::place>(
        log_index{5}, marker.configuration));
    held.settled(installed);
    EXPECT_TRUE(held.records().empty());
    EXPECT_EQ(held.group->first_index(), log_index{6});
    held.update({6, 8, 3, 0, 10});
    EXPECT_EQ(held.records(), (std::vector<indexed>{{6, 8, 3, 0, 10}}));
    EXPECT_DEATH(held.update({5, 6, 1, 1, 1}), "KQ-GROUP-LOG-APPEND");
}

// What the histories hold is dropped a few places at a time, and answers stay
// the same throughout.
TEST(GroupLogTest, WhatNoEntryNeedsIsDroppedInSteps) {
    index held;
    for (std::uint64_t at = 1; at != 101; ++at)
        held.update({at, at, 1, at * 4096, 100});
    EXPECT_EQ(held.group->records().size(), 100U);
    journal_change left{held.group, group_clean{held.group->id()}};
    held.settled(left);
    EXPECT_FALSE(held.group->state().has_value());
    EXPECT_TRUE(held.records().empty());
    byte_count freed;
    std::size_t steps = 1;
    while (!held.group->trim(30, freed))
        ++steps;
    EXPECT_EQ(steps, 4U);
    EXPECT_TRUE(held.group->records().empty());
    EXPECT_EQ(
      freed.value(),
      100 * record_place_charge.value() + term_place_charge.value());
}
} // namespace
} // namespace kwaque::raft
