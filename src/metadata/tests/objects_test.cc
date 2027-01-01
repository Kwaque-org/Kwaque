#include "src/base/error.h"
#include "src/base/units.h"
#include "src/codec/error.h"
#include "src/codec/tests/format_fixture.h"
#include "src/codec/wire.h"
#include "src/metadata/objects_range.h"
#include "src/metadata/objects_topic.h"
#include "src/metadata/tests/group_fixture.h"
#include "src/model/epoch.h"
#include "src/model/identity.h"
#include "src/model/keyspace.h"
#include "src/model/position.h"
#include "src/model/range_descriptor.h"
#include "src/model/served_time.h"
#include "src/model/tests/lineage_model.h"
#include "src/model/topic_name.h"
#include "src/model/topic_policy.h"
#include "src/model/topic_state.h"
#include "src/runtime/time.h"

#include <gtest/gtest.h>

#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <tuple>
#include <utility>
#include <vector>

namespace kwaque::metadata {
namespace {
using testing::draws;
using testing::identity;

constexpr std::uint64_t second = 1'000'000'000;
constexpr std::uint64_t day = 86'400 * second;
constexpr std::size_t page_head = 120;

std::string fixture(std::string_view name) {
    return codec::testing::format_fixture::read_file(
      "src/raft/tests/testdata/journal/" + std::string{name} + ".hex", 65536);
}
// The one object of a page whose objects state their lengths.
std::string stated(std::string_view name) {
    const auto page = fixture(name);
    std::size_t size = 0;
    for (std::size_t i = 4; i-- != 0;)
        size = size << 8U | static_cast<std::uint8_t>(page.at(page_head + i));
    return page.substr(page_head + 8, size);
}
template<typename Id>
Id id_at(const std::string& wire, std::size_t at) {
    std::array<std::uint8_t, Id::width> raw{};
    for (std::size_t i = 0; i != raw.size(); ++i)
        raw.at(i) = static_cast<std::uint8_t>(wire.at(at + i));
    return Id::make(raw).value();
}
template<typename T>
std::string flat(const T& of) {
    std::string made(encoded_bytes(of).value(), '?');
    codec::wire_writer out{std::span{made}};
    write(out, of);
    EXPECT_EQ(out.size(), made.size());
    return made;
}
model::served_time after(std::uint64_t seconds) {
    return model::served_time{seconds * second};
}
template<typename Counter>
Counter counted(std::uint64_t value) {
    return Counter::make(value).value();
}

model::topic_policy altered_policy() {
    auto values = model::standard_topic_policy;
    values.set = {model::policy_field::retention_time};
    values.assign(model::policy_field::retention_time, day);
    return model::topic_policy::make(values).value();
}
topic orders() {
    const auto wire = stated("snapshot_topics");
    return {
      .id = id_at<model::topic_id>(wire, 0),
      .tenant = id_at<model::tenant_id>(wire, 16),
      .name = testing::named("orders.v1"),
      .creating_command = id_at<model::command_id>(wire, 32),
      .epoch = testing::epoch(1),
      .created_at = after(5),
      .changed_at = after(5),
      .policy_version = counted<model::policy_version>(1),
      .policy = testing::standard_policy(),
      .largest_batch = byte_count{1'052'672},
      .state = model::topic_state::active,
      .answers = {}};
}
topic altered() {
    auto made = orders();
    made.policy = altered_policy();
    made.policy_version = counted<model::policy_version>(2);
    made.answers = {
      {id_at<model::command_id>(stated("snapshot_topics_altered"), 176),
       topic_change::altered,
       testing::epoch(1),
       counted<model::policy_version>(2)}};
    return made;
}
range first_range() {
    const auto whole = orders();
    return {
      .id = id_at<model::range_id>(stated("snapshot_range_new"), 0),
      .topic = whole.id,
      .generation = counted<model::range_generation>(1),
      .routing_epoch = counted<model::range_routing_epoch>(1),
      .epoch = counted<model::range_epoch>(1),
      .policy_version = whole.policy_version,
      .policy = whole.policy,
      .created_at = whole.created_at,
      .next_generation = counted<model::segment_generation>(1)};
}
range rolled() {
    const auto wire = stated("snapshot_ranges");
    auto made = first_range();
    made.closed_segments = 1;
    made.end = model::range_logical_end{4'096};
    made.next_generation = counted<model::segment_generation>(3);
    made.last_append = runtime::wall_time{
      1'767'225'600'000'000'000 + 2'999 * static_cast<std::int64_t>(second)};
    made.active = range_segment{
      .segment = id_at<model::segment_id>(wire, wire.size() - 64),
      .generation = counted<model::segment_generation>(2),
      .origin = model::range_logical_end{4'096},
      .opened = model::log_index{5},
      .maximum_data = byte_count{965'001'216},
      .maximum_lifetime = runtime::monotonic_duration{3'555 * second},
      .retry_depth = 8};
    return made;
}
range expired() {
    auto made = rolled();
    made.begin = model::range_logical_end{4'096};
    constexpr std::uint64_t let_go = 3'000 + 7 * 86'400 + 10;
    const retention_record kept{
      .action = retention_action::trimmed,
      .first = model::log_index{8},
      .last = model::log_index{8},
      .since = after(4'000),
      .until = after(4'000),
      .from = {},
      .to = model::range_logical_end{1'000},
      .bytes = {},
      .version = counted<model::policy_version>(1),
      .retention_time = runtime::monotonic_duration{7 * day},
      .retention_bytes = model::unlimited_bytes,
      .retry_window = runtime::monotonic_duration{day},
      .command = id_at<model::command_id>(
        stated("snapshot_ranges_expired"), 432),
      .reason = "customer request 4411",
      .by = "admin@ops"};
    auto by_time = kept;
    by_time.action = retention_action::expired;
    by_time.by_time = true;
    by_time.segments = 1;
    by_time.first = by_time.last = model::log_index{9};
    by_time.since = by_time.until = after(let_go);
    by_time.from = kept.to;
    by_time.to = made.begin;
    by_time.bytes = byte_count{979'000'000};
    by_time.command = id_at<model::command_id>(
      stated("snapshot_ranges_expired"), 592);
    by_time.reason = by_time.by = "";
    made.records = {kept, by_time};
    return made;
}

producer known_producer() {
    return {
      .id = id_at<model::producer_id>(fixture("snapshot_producers"), page_head),
      .tenant = orders().tenant,
      .epoch = counted<model::producer_epoch>(1),
      .last_epoch = {},
      .active_at = after(3'100)};
}

// The pages that an independent encoder made of the same values.
TEST(MetadataObjectsTest, EachObjectIsItsStatedBytes) {
    for (const auto& [name, what] :
         {std::pair{"snapshot_topics", orders()},
          std::pair{"snapshot_topics_altered", altered()}}) {
        SCOPED_TRACE(name);
        const auto wire = stated(name);
        EXPECT_EQ(flat(what), wire);
        EXPECT_EQ(read_topic(wire).value(), what);
    }
    for (const auto& [name, what] :
         {std::pair{"snapshot_range_new", first_range()},
          std::pair{"snapshot_ranges", rolled()},
          std::pair{"snapshot_ranges_expired", expired()}}) {
        SCOPED_TRACE(name);
        const auto wire = stated(name);
        EXPECT_EQ(flat(what), wire);
        EXPECT_EQ(read_range(wire).value(), what);
    }
    const auto one
      = fixture("snapshot_producers").substr(page_head, producer_bytes.value());
    EXPECT_EQ(flat(known_producer()), one);
    EXPECT_EQ(
      read_producer(std::span{one}.first<producer_bytes.value()>()).value(),
      known_producer());
    const auto row = fixture("snapshot_topic_ranges")
                       .substr(page_head, topic_range_bytes.value());
    const topic_range what{
      .place
      = {.range = first_range().id, .topic = orders().id, .generation = counted<model::range_generation>(1)},
      .routing_epoch = counted<model::range_routing_epoch>(1),
      .created_at = after(5),
      .retired_at = {}};
    EXPECT_EQ(flat(what), row);
    EXPECT_EQ(
      read_topic_range(std::span{row}.first<topic_range_bytes.value()>())
        .value(),
      what);
}

// No other bytes stand for an object that is read, whichever bit is turned,
// and none is read of a part of one or of one with more behind it.
template<typename Read>
void one_encoding_each(const std::string& wire, const Read& read) {
    std::size_t taken = 0;
    for (std::size_t bit = 0; bit != wire.size() * 8; ++bit) {
        auto other = wire;
        other[bit / 8] = static_cast<char>(
          static_cast<unsigned char>(other[bit / 8]) ^ (1U << (bit % 8)));
        if (const auto made = read(other)) {
            ++taken;
            ASSERT_EQ(flat(*made), other) << bit;
        } else {
            ASSERT_EQ(made.error().code(), errc::malformed_data) << bit;
        }
    }
    EXPECT_GT(taken, 0U);
}
template<typename Read>
void whole_only(const std::string& wire, const Read& read) {
    for (std::size_t size = 0; size != wire.size(); ++size)
        ASSERT_FALSE(read(wire.substr(0, size))) << size;
    ASSERT_FALSE(read(wire + std::string(1, '\0')));
    ASSERT_FALSE(read(wire + std::string(8, '\0')));
}
TEST(MetadataObjectsTest, AnObjectHasOneEncoding) {
    const auto topics = [](const std::string& wire) {
        return read_topic(wire);
    };
    const auto ranges = [](const std::string& wire) {
        return read_range(wire);
    };
    for (const auto& what : {orders(), altered()}) {
        one_encoding_each(flat(what), topics);
        whole_only(flat(what), topics);
    }
    for (const auto& what : {first_range(), rolled(), expired()}) {
        one_encoding_each(flat(what), ranges);
        whole_only(flat(what), ranges);
    }
    one_encoding_each(
      fixture("snapshot_topic_ranges")
        .substr(page_head, topic_range_bytes.value()),
      [](const std::string& wire) {
          return read_topic_range(
            std::span{wire}.first<topic_range_bytes.value()>());
      });
    auto raised = known_producer();
    raised.epoch = counted<model::producer_epoch>(3);
    raised.last_epoch = counted<model::producer_epoch>(2);
    one_encoding_each(flat(raised), [](const std::string& wire) {
        return read_producer(std::span{wire}.first<producer_bytes.value()>());
    });
}

// What a record tells of had left its range, under a policy that it had.
TEST(MetadataObjectsTest, ARecordIsOfItsRange) {
    const auto refused = [](auto change) {
        auto of = expired();
        change(of);
        const auto made = read_range(flat(of));
        return !made && made.error().code() == errc::malformed_data;
    };
    const auto lost = [](range& of) -> retention_record& {
        auto& record = of.records[0];
        record.action = retention_action::lost;
        record.segments = 1;
        record.from = of.begin;
        record.to = of.end;
        return record;
    };
    EXPECT_FALSE(refused([](range&) {}));
    EXPECT_FALSE(refused([&](range& of) { lost(of); }));
    EXPECT_TRUE(refused([](range& of) {
        of.records[1].to = model::range_logical_end{of.begin.value() + 1};
    }));
    EXPECT_TRUE(refused([](range& of) { of.records[1].segments = 0; }));
    EXPECT_TRUE(refused([&](range& of) { lost(of).segments = 0; }));
    EXPECT_TRUE(refused([&](range& of) {
        lost(of).to = model::range_logical_end{of.end.value() + 1};
    }));
    EXPECT_TRUE(refused([](range& of) {
        of.records[0].version = counted<model::policy_version>(
          of.policy_version.value() + 1);
    }));
}

// A range keeps the newest reasons, one for each that is another, and one that
// recurs is among the newest again.
TEST(MetadataObjectsTest, RecordsOfOneKindAreOne) {
    auto of = expired();
    of.records.clear();
    std::uint64_t at = 10;
    const auto keep = [&](
                        retention_action action,
                        std::string reason,
                        std::uint64_t version = 1) {
        auto one = expired().records[action == retention_action::expired];
        one.action = action;
        one.reason = action == retention_action::expired ? "" : reason;
        one.version = counted<model::policy_version>(version);
        one.first = one.last = model::log_index{++at};
        one.since = one.until = after(at);
        one.from = model::range_logical_end{at};
        one.to = model::range_logical_end{at + 1};
        one.segments = 2;
        one.bytes = byte_count{100};
        keep_record(of, retention_record{one});
        EXPECT_TRUE(is_valid(of.records));
        return one;
    };
    using enum retention_action;
    const auto first = keep(expired, "");
    keep(trimmed, "a");
    keep(trimmed, "b");
    const auto again = keep(expired, "");
    ASSERT_EQ(of.records.size(), 3U);
    auto both = again;
    both.first = first.first;
    both.since = first.since;
    both.from = first.from;
    both.segments = 4;
    both.bytes = byte_count{200};
    EXPECT_EQ(of.records.back(), both);
    // The oldest by its last command goes, which is not the expiry.
    keep(expired, "", 2);
    keep(lost, "a");
    ASSERT_EQ(of.records.size(), 4U);
    EXPECT_EQ(of.records[0].reason, "b");
    EXPECT_EQ(of.records[1], both);
    // What is said twice, or out of its order, is no list of a range's.
    auto twice = of.records;
    twice[3] = twice[1];
    twice[3].last = model::log_index{at + 1};
    EXPECT_FALSE(is_valid(twice));
    auto turned = of.records;
    std::swap(turned[0], turned[1]);
    EXPECT_FALSE(is_valid(turned));
    auto five = of.records;
    five.push_back(five.back());
    five.back().last = model::log_index{at + 1};
    five.back().reason = "c";
    EXPECT_FALSE(is_valid(five));
}

TEST(MetadataObjectsTest, TheLargestAreWithinTheirBounds) {
    auto widest = altered();
    widest.name = testing::named(std::string(model::topic_name_bytes_max, 'n'));
    draws ids{3};
    widest.answers.clear();
    for (std::uint64_t i = 1; i <= topic_answers_max; ++i)
        widest.answers.push_back(
          {identity<model::command_id>(ids),
           topic_change::sealed,
           testing::epoch(1),
           {}});
    EXPECT_EQ(encoded_bytes(widest), topic_bytes_max);
    EXPECT_EQ(read_topic(flat(widest)).value(), widest);
    widest.answers.push_back(widest.answers.back());
    widest.answers.back().command = identity<model::command_id>(ids);
    EXPECT_FALSE(read_topic(flat(widest)));

    auto fullest = expired();
    auto record = fullest.records.front();
    record.reason = std::string(reason_bytes_max, 'r');
    record.by = std::string(operator_bytes_max, 'o');
    fullest.records.assign(retention_records_max, record);
    EXPECT_EQ(encoded_bytes(fullest), range_bytes_max);
}

// What a topic says of itself has to hold of itself.
TEST(MetadataObjectsTest, ATopicThatDoesNotHoldIsRefused) {
    const auto refused = [](topic what) {
        const auto read = read_topic(flat(what));
        return !read && read.error().code() == errc::malformed_data;
    };
    const auto with = [](auto change) {
        auto made = altered();
        change(made);
        return made;
    };
    EXPECT_FALSE(refused(altered()));
    EXPECT_TRUE(refused(with([](topic& of) { of.id = {}; })));
    EXPECT_TRUE(refused(with([](topic& of) { of.tenant = {}; })));
    EXPECT_TRUE(refused(with([](topic& of) { of.creating_command = {}; })));
    EXPECT_TRUE(refused(with([](topic& of) { of.epoch = {}; })));
    EXPECT_TRUE(refused(with([](topic& of) { of.created_at = {}; })));
    EXPECT_TRUE(refused(with([](topic& of) { of.changed_at = after(4); })));
    EXPECT_TRUE(refused(with([](topic& of) { of.policy_version = {}; })));
    EXPECT_TRUE(refused(
      with([](topic& of) { of.largest_batch = byte_count{1'052'671}; })));
    EXPECT_TRUE(refused(with([](topic& of) {
        of.largest_batch = byte_count{
          model::bounds_of(model::policy_field::maximum_batch_bytes).most + 1};
    })));
    EXPECT_FALSE(refused(with([](topic& of) {
        of.largest_batch = byte_count{
          model::bounds_of(model::policy_field::maximum_batch_bytes).most};
    })));
    EXPECT_TRUE(refused(
      with([](topic& of) { of.state = static_cast<model::topic_state>(5); })));
    // An epoch that its state cannot have.
    for (const auto& [state, least, most] :
         {std::tuple{model::topic_state::active, 1U, 1U},
          std::tuple{model::topic_state::sealing, 2U, 2U},
          std::tuple{model::topic_state::sealed, 3U, 3U},
          std::tuple{model::topic_state::deleting, 2U, 4U}})
        for (unsigned value = 1; value != 7; ++value)
            EXPECT_EQ(
              refused(with([&](topic& of) {
                  of.state = state;
                  of.epoch = testing::epoch(value);
              })),
              value < least || value > most);
    // Answers that are not in their order, and two of one change of one number.
    const auto two = [&](std::uint64_t first, std::uint64_t second, bool same) {
        return refused(with([&](topic& of) {
            of.state = model::topic_state::deleting;
            of.epoch = testing::epoch(3);
            const auto id = of.answers[0].command;
            of.answers = {
              {id, topic_change::sealed, testing::epoch(first), {}},
              {id,
               same ? topic_change::sealed : topic_change::deleted,
               testing::epoch(second),
               {}}};
        }));
    };
    EXPECT_FALSE(two(2, 3, false));
    EXPECT_TRUE(two(3, 2, false));
    EXPECT_TRUE(two(2, 3, true));
    // An answer of an epoch, or a version, that the topic never had.
    EXPECT_TRUE(refused(
      with([](topic& of) { of.answers[0].epoch = testing::epoch(2); })));
    EXPECT_TRUE(refused(with([](topic& of) {
        of.answers[0].version = model::policy_version::make(3).value();
    })));
    EXPECT_TRUE(refused(with([](topic& of) { of.answers[0].version = {}; })));
    EXPECT_TRUE(refused(
      with([](topic& of) { of.answers[0].change = topic_change::sealed; })));
    EXPECT_TRUE(
      refused(with([](topic& of) { of.answers.push_back(of.answers[0]); })));
}

// A topic's ranges as splits and merges make them.
class history final {
public:
    explicit history(std::uint64_t seed)
      : ids_(seed)
      , topic_(identity<model::topic_id>(ids_)) {
        add(model::keyspace_interval::root(), 1, {}, {}, 1);
    }

    std::size_t split(std::size_t at, std::uint64_t when) {
        const auto parent = rows_.at(at);
        const auto& of_parent = parent.place.interval;
        const auto depth = of_parent.depth() + 1U;
        const auto low = model::keyspace_interval::make(
          of_parent.prefix(), depth);
        const auto high = model::keyspace_interval::make(
          of_parent.prefix() | std::uint64_t{1} << (64U - depth), depth);
        retire(at, when);
        const auto first = rows_.size();
        for (const auto& half : {low.value(), high.value()})
            add(
              half,
              parent.place.generation.value() + 1,
              parent.place.range,
              {},
              when);
        return first;
    }
    std::size_t merge(std::size_t left, std::size_t right, std::uint64_t when) {
        const auto one = rows_.at(left), other = rows_.at(right);
        const auto whole = model::keyspace_interval::make(
                             one.place.interval.prefix(),
                             one.place.interval.depth() - 1U)
                             .value();
        retire(left, when);
        retire(right, when);
        add(
          whole,
          std::max(one.place.generation.value(), other.place.generation.value())
            + 1,
          one.place.range,
          other.place.range,
          when);
        return rows_.size() - 1;
    }
    [[nodiscard]] bool holds() const { return holds(rows_); }
    [[nodiscard]] static bool holds(std::vector<topic_range> rows) {
        std::ranges::sort(rows, canonical_order{}, &topic_range::key);
        std::vector<const topic_range*> given;
        for (const auto& row : rows)
            given.push_back(&row);
        return is_one_history(given);
    }
    [[nodiscard]] const std::vector<topic_range>& rows() const { return rows_; }
    // Two leaves that a merge takes, if there are any.
    [[nodiscard]] std::optional<std::pair<std::size_t, std::size_t>>
    halves() const {
        for (std::size_t i = 0; i != rows_.size(); ++i)
            for (std::size_t j = 0; j != rows_.size(); ++j)
                if (
                  i != j && !rows_[i].place.retired && !rows_[j].place.retired
                  && rows_[i].place.interval.prefix()
                       < rows_[j].place.interval.prefix()
                  && rows_[i].place.interval.is_buddy_of(
                    rows_[j].place.interval))
                    return std::pair{i, j};
        return std::nullopt;
    }
    [[nodiscard]] std::vector<std::size_t> leaves() const {
        std::vector<std::size_t> found;
        for (std::size_t i = 0; i != rows_.size(); ++i)
            if (!rows_[i].place.retired) found.push_back(i);
        return found;
    }

private:
    void retire(std::size_t at, std::uint64_t when) {
        rows_.at(at).place.retired = true;
        rows_.at(at).retired_at = model::served_time{when};
    }
    void add(
      model::keyspace_interval interval,
      std::uint64_t generation,
      model::range_id left,
      model::range_id right,
      std::uint64_t when) {
        rows_.push_back(
          {.place
           = {.range = identity<model::range_id>(ids_), .topic = topic_, .interval = interval, .generation = counted<model::range_generation>(generation), .parents = {left, right}},
           .routing_epoch = counted<model::range_routing_epoch>(1),
           .created_at = model::served_time{when},
           .retired_at = {}});
    }

    draws ids_;
    model::topic_id topic_;
    std::vector<topic_range> rows_;
};

TEST(MetadataObjectsTest, SplitsAndMergesAreAHistory) {
    history of{1};
    EXPECT_TRUE(of.holds());
    const auto halves = of.split(0, 5);
    EXPECT_TRUE(of.holds());
    const auto whole = of.merge(halves, halves + 1, 9);
    EXPECT_TRUE(of.holds());
    static_cast<void>(of.split(whole, 9));
    EXPECT_TRUE(of.holds());
    EXPECT_FALSE(history::holds({}));
}

// Each of these is a change of one row, or one row that is not there.
TEST(MetadataObjectsTest, WhatIsNoHistoryIsRefused) {
    history of{2};
    const auto halves = of.split(0, 5);
    const auto quarters = of.split(halves, 7);
    const auto joined = of.merge(quarters, quarters + 1, 9);
    ASSERT_TRUE(of.holds());
    const auto with = [&](auto change) {
        auto rows = of.rows();
        change(rows);
        return history::holds(std::move(rows));
    };
    using all = std::vector<topic_range>;
    // Any row that is missing.
    for (std::size_t gone = 0; gone != of.rows().size(); ++gone)
        EXPECT_FALSE(with([&](all& rows) {
            rows.erase(rows.begin() + static_cast<std::ptrdiff_t>(gone));
        }))
          << gone;
    // Children made at another time than their parents were retired.
    EXPECT_FALSE(with(
      [&](all& rows) { rows[quarters].created_at = model::served_time{6}; }));
    EXPECT_FALSE(with(
      [&](all& rows) { rows[joined].created_at = model::served_time{10}; }));
    EXPECT_FALSE(with(
      [&](all& rows) { rows[quarters].retired_at = model::served_time{8}; }));
    // A leaf that another names, and a retired one that none does.
    EXPECT_FALSE(with([&](all& rows) {
        rows[halves].place.retired = false;
        rows[halves].retired_at = {};
    }));
    EXPECT_FALSE(with([&](all& rows) {
        rows[joined].place.retired = true;
        rows[joined].retired_at = model::served_time{12};
    }));
    // One that was split twice.
    EXPECT_FALSE(with([&](all& rows) {
        draws ids{99};
        for (const auto at : {quarters, quarters + 1}) {
            auto twin = rows[at];
            twin.place.range = identity<model::range_id>(ids);
            twin.place.retired = false;
            twin.retired_at = {};
            rows.push_back(twin);
        }
    }));
    // A merge that names a parent that is not there.
    EXPECT_FALSE(with([&](all& rows) {
        draws ids{98};
        rows[joined].place.parents[1] = identity<model::range_id>(ids);
    }));
    // A second one that the topic began with, retired with nothing that came of
    // it: the leaves cover the keys once all the same.
    EXPECT_FALSE(with([&](all& rows) {
        draws ids{96};
        auto twin = rows[0];
        twin.place.range = identity<model::range_id>(ids);
        rows.push_back(twin);
    }));
    // Two that a topic began with, over the same keys.
    EXPECT_FALSE(with([&](all& rows) {
        draws ids{97};
        auto twin = rows[joined];
        twin.place.range = identity<model::range_id>(ids);
        twin.place.parents = {};
        twin.place.generation = counted<model::range_generation>(1);
        rows.push_back(twin);
    }));
}

// The most rows that a topic has.
TEST(MetadataObjectsTest, TheLongestHistoryHolds) {
    history of{4};
    for (std::uint64_t when = 2; of.rows().size() != 8'191; ++when)
        static_cast<void>(of.split(when - 2, when));
    std::vector<topic_range> rows = of.rows();
    std::ranges::sort(rows, canonical_order{}, &topic_range::key);
    std::vector<const topic_range*> given;
    for (const auto& row : rows)
        given.push_back(&row);
    EXPECT_TRUE(is_one_history(given));
}

TEST(MetadataObjectsTest, RangesThatATopicBeganWithCoverTheKeys) {
    history whole{5};
    auto rows = whole.rows();
    ASSERT_TRUE(history::holds(rows));
    // One over half of them alone, then one over each half.
    rows[0].place.interval = model::keyspace_interval::make(0, 1).value();
    EXPECT_FALSE(history::holds(rows));
    auto other = rows[0];
    draws ids{95};
    other.place.range = identity<model::range_id>(ids);
    other.place.interval
      = model::keyspace_interval::make(std::uint64_t{1} << 63U, 1).value();
    rows.push_back(other);
    EXPECT_TRUE(history::holds(rows));
}
// One range that was split and merged both, whose split came to nothing in the
// end: what is left covers the keys, and as many parents are named as there are
// ranges that were retired.
TEST(MetadataObjectsTest, ARangeIsAParentOnce) {
    history of{6};
    const auto halves = of.split(0, 5);
    const auto quarters = of.split(halves, 7);
    const auto again = of.merge(quarters, quarters + 1, 9);
    auto rows = of.rows();
    rows[again].place.retired = true;
    rows[again].retired_at = model::served_time{11};
    auto& other = rows[halves + 1];
    other.place.retired = true;
    other.retired_at = model::served_time{7};
    draws ids{94};
    auto merged = rows[0];
    merged.place.range = identity<model::range_id>(ids);
    merged.place.parents = {rows[halves].place.range, other.place.range};
    merged.place.generation = counted<model::range_generation>(
      rows[halves].place.generation.value() + 1);
    merged.place.retired = false;
    merged.created_at = model::served_time{7};
    merged.retired_at = {};
    rows.push_back(merged);
    EXPECT_FALSE(history::holds(rows));
}

// Histories drawn at random hold, and stop to hold when a field of a row is
// another's.
TEST(MetadataObjectsTest, DrawnHistoriesHold) {
    for (std::uint64_t seed = 0; seed != 200; ++seed) {
        draws from{seed};
        history of{seed + 1'000};
        const auto end = 2 + from.below(40);
        for (std::uint64_t when = 2; when != end; ++when) {
            const auto pair = of.halves();
            if (pair && from.below(2) == 0) {
                static_cast<void>(of.merge(pair->first, pair->second, when));
            } else {
                const auto leaves = of.leaves();
                static_cast<void>(
                  of.split(leaves[from.below(leaves.size())], when));
            }
            ASSERT_TRUE(of.holds()) << seed << ' ' << when;
        }
        if (of.rows().size() == 1) continue;
        for (int i = 0; i != 20; ++i) {
            auto rows = of.rows();
            auto& row = rows[from.below(rows.size())];
            const auto& other = rows[from.below(rows.size())];
            if (row.place.interval == other.place.interval) continue;
            row.place.interval = other.place.interval;
            ASSERT_FALSE(history::holds(rows)) << seed;
        }
    }
}

// The model of a history that readers' tests use says the same of rows whose
// intervals and parents are drawn: it knows of no times or generations, so
// those are kept right.
TEST(MetadataObjectsTest, AHistoryIsOneToAnotherModelToo) {
    namespace lineage = model::testing;
    const auto modelled = [](const std::vector<topic_range>& rows) {
        std::vector<lineage::lineage_range> ranges;
        std::vector<lineage::lineage_edge> edges;
        for (const auto& row : rows) {
            ranges.push_back(
              {row.place.range,
               row.place.topic,
               row.place.interval,
               row.place.retired ? std::optional{model::range_logical_end{0}}
                                 : std::nullopt});
            for (const auto& parent : row.place.parents)
                if (!parent.is_nil())
                    edges.push_back({parent, row.place.range});
        }
        return lineage::lineage_model::make(
                 rows.front().place.topic, ranges, edges)
          .has_value();
    };
    std::size_t held = 0, broken = 0;
    for (std::uint64_t seed = 0; seed != 400; ++seed) {
        draws from{seed};
        history of{seed + 5'000};
        while (of.rows().size() < 14) {
            const auto when = 2 + of.rows().size();
            const auto pair = of.halves();
            if (pair && from.below(2) == 0) {
                static_cast<void>(of.merge(pair->first, pair->second, when));
            } else {
                const auto leaves = of.leaves();
                static_cast<void>(
                  of.split(leaves[from.below(leaves.size())], when));
            }
            if (from.below(8) == 0) break;
        }
        ASSERT_TRUE(modelled(of.rows())) << seed;
        for (int i = 0; i != 20; ++i) {
            auto rows = of.rows();
            auto& row = rows[from.below(rows.size())];
            const auto& other = rows[from.below(rows.size())];
            switch (from.below(3)) {
            case 0:
                row.place.interval = other.place.interval;
                break;
            case 1:
                row.place.parents = other.place.parents;
                break;
            default:
                std::swap(row.place.parents[0], row.place.parents[1]);
            }
            const auto holds = history::holds(rows);
            // What this check takes the model takes; the model is asked no
            // order of a merge's parents and no time.
            if (holds) ASSERT_TRUE(modelled(rows)) << seed << ' ' << i;
            if (!modelled(rows)) ASSERT_FALSE(holds) << seed << ' ' << i;
            ++(holds ? held : broken);
        }
    }
    EXPECT_GT(held, 100U);
    EXPECT_GT(broken, 1'000U);
}

} // namespace
} // namespace kwaque::metadata
