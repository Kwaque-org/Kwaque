#include "src/base/error.h"
#include "src/base/units.h"
#include "src/bytes/fragmented_buffer.h"
#include "src/codec/digest.h"
#include "src/codec/error.h"
#include "src/codec/tests/format_fixture.h"
#include "src/metadata/apply.h"
#include "src/metadata/commands.h"
#include "src/metadata/objects.h"
#include "src/metadata/objects_held.h"
#include "src/metadata/objects_topic.h"
#include "src/metadata/tests/group_fixture.h"
#include "src/model/epoch.h"
#include "src/model/identity.h"
#include "src/model/metadata_group.h"
#include "src/model/outcome.h"
#include "src/model/position.h"
#include "src/model/served_time.h"
#include "src/model/topic_name.h"
#include "src/model/topic_policy.h"
#include "src/runtime/time.h"

#include <gtest/gtest.h>

#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdint>
#include <expected>
#include <limits>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <type_traits>
#include <utility>
#include <variant>
#include <vector>

namespace kwaque::metadata {
namespace {
using bytes::fragmented_buffer;

std::string fixture(std::string_view name) {
    return codec::testing::format_fixture::read_file(
      "src/raft/tests/testdata/journal/" + std::string{name} + ".hex", 65536);
}
// The 16 bytes of `wire` from `at` on.
template<typename Id>
Id id_at(const std::string& wire, std::size_t at) {
    std::array<std::uint8_t, Id::width> raw{};
    std::transform(
      wire.data() + at, wire.data() + at + raw.size(), raw.begin(), [](char c) {
          return static_cast<std::uint8_t>(c);
      });
    return Id::make(raw).value();
}
fragmented_buffer buffer(const std::string& wire) {
    return fragmented_buffer::copy_of(std::span<const char>{wire}).value();
}
std::string flat(const fragmented_buffer& data) {
    std::string text;
    for (const auto part : data)
        text.append(part.bytes());
    return text;
}
template<typename T>
errc code_of(const codec::result<T>& result) {
    return result ? errc::success : result.error().code();
}

constexpr model::served_time first_time{1};
constexpr runtime::wall_time that_day{1767225600000000001};
command vnode_command() {
    const auto wire = fixture("cmd_vnode_bootstrap");
    return {
      .id = id_at<model::command_id>(wire, 8),
      .proposed_at = first_time,
      .wall_at = that_day,
      .body = vnode_bootstrap{
        0,
        {id_at<model::cluster_id>(wire, 40),
         1,
         id_at<model::tenant_id>(wire, 64)}}};
}
command catalog_command() {
    const auto wire = fixture("cmd_catalog_bootstrap");
    return {
      .id = id_at<model::command_id>(wire, 8),
      .proposed_at = first_time,
      .wall_at = that_day,
      .body = catalog_bootstrap{
        0,
        {id_at<model::cluster_id>(wire, 40),
         id_at<model::broker_id>(wire, 56),
         1}}};
}
command tick_command() {
    return {
      .id = id_at<model::command_id>(fixture("cmd_tick"), 8),
      .proposed_at = model::served_time{3'600'000'000'000},
      .wall_at = runtime::wall_time{1767229200000000000},
      .body = tick{}};
}

model::served_time after(std::uint64_t seconds) {
    return model::served_time{seconds * 1'000'000'000};
}
command create_command() {
    const auto wire = fixture("cmd_create_topic");
    return {
      .id = id_at<model::command_id>(wire, 8),
      .proposed_at = after(5),
      .wall_at = runtime::wall_time{1767225605000000000},
      .body = create_topic{
        .topic = id_at<model::topic_id>(wire, 40),
        .tenant = id_at<model::tenant_id>(wire, 56),
        .name = model::topic_name::make("orders.v1").value(),
        .first_range = id_at<model::range_id>(wire, 72),
        .policy
        = model::topic_policy::make(model::standard_topic_policy).value(),
        .note = {"customer request 4411", "admin@ops"}}};
}
constexpr std::uint64_t altered_at = 3'000 + 7 * 86'400 + 10 + 60;
model::topic_policy altered_policy() {
    auto values = model::standard_topic_policy;
    values.name(model::policy_field::retention_time, 86'400'000'000'000);
    return model::topic_policy::make(values).value();
}
template<typename Body>
command topic_command(std::string_view name, std::uint64_t later, Body body) {
    return {
      .id = id_at<model::command_id>(fixture(name), 8),
      .proposed_at = after(altered_at + later),
      .wall_at = runtime::
        wall_time{1767225600000000000 + static_cast<std::int64_t>(altered_at + later) * 1'000'000'000},
      .body = std::move(body)};
}
std::vector<std::pair<std::string, command>> topic_commands() {
    const auto topic = std::get<create_topic>(create_command().body).topic;
    const auto epoch = [](std::uint64_t value) {
        return model::topic_epoch::make(value).value();
    };
    return {
      {"cmd_create_topic", create_command()},
      {"cmd_alter_topic_policy",
       topic_command(
         "cmd_alter_topic_policy",
         0,
         alter_topic_policy{
           topic,
           model::policy_version::make(1).value(),
           altered_policy(),
           {"customer request 4411", "admin@ops"}})},
      {"cmd_seal_topic",
       topic_command("cmd_seal_topic", 10, seal_topic{topic, epoch(1), {}})},
      {"cmd_topic_sealed",
       topic_command("cmd_topic_sealed", 12, topic_sealed{topic})},
      {"cmd_delete_topic",
       topic_command(
         "cmd_delete_topic",
         20,
         delete_topic{
           topic, epoch(3), {"customer request 4411", "admin@ops"}})},
      {"cmd_purge_topic",
       topic_command("cmd_purge_topic", 22, purge_topic{topic})}};
}
template<typename Body>
command range_command(std::string_view name, std::uint64_t at, Body body) {
    return {
      .id = id_at<model::command_id>(fixture(name), 8),
      .proposed_at = after(at),
      .wall_at = runtime::
        wall_time{1767225600000000000 + static_cast<std::int64_t>(at) * 1'000'000'000},
      .body = std::move(body)};
}
std::vector<std::pair<std::string, command>> range_commands() {
    constexpr std::uint64_t second = 1'000'000'000;
    const auto range
      = std::get<create_topic>(create_command().body).first_range;
    const auto first = id_at<model::segment_id>(
      fixture("cmd_open_segment"), 56);
    const auto next = id_at<model::segment_id>(fixture("cmd_begin_roll"), 88);
    const auto generation = [](std::uint64_t value) {
        return model::segment_generation::make(value).value();
    };
    const auto offset = [](std::uint64_t value) {
        return model::range_logical_end{value};
    };
    const auto wall = [](std::uint64_t seconds) {
        return runtime::wall_time{
          1767225600000000000 + static_cast<std::int64_t>(seconds * second)};
    };
    codec::content_digest content{};
    std::ranges::copy(
      fixture("cmd_seal_segment").substr(112, content.size()), content.begin());
    return {
      {"cmd_open_segment",
       range_command(
         "cmd_open_segment",
         6,
         open_segment{
           .range = range,
           .segment = first,
           .generation = generation(1),
           .origin = offset(0),
           .limits
           = {.maximum_data = byte_count{980'000'768}, .maximum_lifetime = runtime::monotonic_duration{3'500 * second}, .retry_depth = 8},
           .reason = open_reason::first})},
      {"cmd_begin_roll",
       range_command(
         "cmd_begin_roll",
         3'000,
         begin_roll{
           .range = range,
           .active = first,
           .active_generation = generation(1),
           .cut = offset(4'096),
           .successor = next,
           .successor_generation = generation(2),
           .limits
           = {.maximum_data = byte_count{965'001'216}, .maximum_lifetime = runtime::monotonic_duration{3'555 * second}, .retry_depth = 8},
           .reasons = end_reasons{end_reason::size}})},
      {"cmd_seal_segment",
       range_command(
         "cmd_seal_segment",
         3'001,
         seal_segment{
           .range = range,
           .segment = first,
           .generation = generation(1),
           .begin = offset(0),
           .end = offset(4'096),
           .facts
           = {.records = 4'096, .data = byte_count{979'000'000}, .content = codec::segment_content_digest{content}, .first_append = wall(7), .max_append = wall(2'999), .max_record = wall(2'998)},
           .reasons = {}})},
      {"cmd_fail_roll",
       range_command(
         "cmd_fail_roll",
         3'002,
         fail_roll{
           .range = range,
           .segment = first,
           .successor = next,
           .end = offset(4'000),
           .failure = segment_failure::device})},
      {"cmd_seal_range",
       range_command(
         "cmd_seal_range",
         607'881,
         seal_range{range, range_seal_reason::topic})},
      {"cmd_delete_range",
       range_command("cmd_delete_range", 607'891, delete_range{range})},
      {"cmd_update_range_policy",
       range_command(
         "cmd_update_range_policy",
         altered_at + 1,
         update_range_policy{
           range, model::policy_version::make(2).value(), altered_policy()})}};
}

// Of what a range keeps and of producers.
std::vector<std::pair<std::string, command>> kept_commands() {
    const auto range
      = std::get<create_topic>(create_command().body).first_range;
    const auto tenant = std::get<create_topic>(create_command().body).tenant;
    const auto producer = id_at<model::producer_id>(
      fixture("cmd_init_producer"), 40);
    const auto offset = [](std::uint64_t value) {
        return model::range_logical_end{value};
    };
    const command_note note{"customer request 4411", "admin@ops"};
    return {
      {"cmd_expire_segments",
       range_command(
         "cmd_expire_segments",
         607'810,
         expire_segments{range, offset(4'096)})},
      {"cmd_segments_deleted",
       range_command(
         "cmd_segments_deleted",
         607'872,
         segments_deleted{range, offset(4'096)})},
      {"cmd_trim_range",
       range_command(
         "cmd_trim_range", 4'000, trim_range{range, offset(1'000), note})},
      {"cmd_declare_lost",
       range_command(
         "cmd_declare_lost",
         3'500,
         declare_lost{
           range,
           note,
           {{offset(0),
             id_at<model::segment_id>(fixture("cmd_open_segment"), 56)}}})},
      {"cmd_init_producer",
       range_command(
         "cmd_init_producer",
         3'100,
         init_producer{producer, tenant, {}, true})},
      {"cmd_producers_active",
       range_command(
         "cmd_producers_active", 86'400, producers_active{{producer}})},
      {"cmd_expire_producers",
       range_command(
         "cmd_expire_producers",
         172'800,
         expire_producers{
           expiry_reason::idle,
           runtime::monotonic_duration{86'400'000'000'000},
           {{producer, model::producer_epoch::make(1).value()}}})}};
}

TEST(MetadataCommandsTest, EachCommandIsItsStatedBytes) {
    std::vector<std::pair<std::string, command>> all{
      {"cmd_vnode_bootstrap", vnode_command()},
      {"cmd_catalog_bootstrap", catalog_command()},
      {"cmd_tick", tick_command()}};
    for (auto& one : topic_commands())
        all.push_back(std::move(one));
    for (auto& one : range_commands())
        all.push_back(std::move(one));
    for (auto& one : kept_commands())
        all.push_back(std::move(one));
    for (const auto& [name, what] : all) {
        SCOPED_TRACE(name);
        const auto wire = fixture(name);
        const auto encoded = encode_command(what);
        ASSERT_TRUE(encoded);
        EXPECT_EQ(flat(*encoded), wire);
        const auto read = decode_command(buffer(wire));
        ASSERT_TRUE(read);
        EXPECT_EQ(*read, what);
    }
}

// A byte of a command that is not what it must be, and what it is refused for.
struct changed final {
    std::size_t at;
    char value;
    errc reason;
};
TEST(MetadataCommandsTest, AFieldThatIsNotWhatItMustBeIsRefused) {
    using enum errc;
    const auto refuses =
      [](const std::string& wire, const std::vector<changed>& changes) {
          for (const auto& one : changes) {
              SCOPED_TRACE(one.at);
              auto other = wire;
              ASSERT_NE(other[one.at], one.value);
              other[one.at] = one.value;
              EXPECT_EQ(code_of(decode_command(buffer(other))), one.reason);
          }
      };
    const std::vector<changed> of_both{
      {0, 0, malformed_data},
      {0, 4, unsupported_format},
      {0, 21, unsupported_format},
      // Of a kind that is known, and not of its length.
      {0, 3, malformed_data},
      {1, 1, unsupported_format},
      {2, 0, unsupported_format},
      {2, 2, unsupported_format},
      {4, 5, malformed_data},
      {6, 1, malformed_data}};
    refuses(fixture("cmd_vnode_bootstrap"), of_both);
    refuses(fixture("cmd_catalog_bootstrap"), of_both);
    // A ring of 3, of 8,192 and of 0; a vnode past it.
    refuses(
      fixture("cmd_vnode_bootstrap"),
      {{56, 3, malformed_data},
       {56, 0, malformed_data},
       {60, 1, malformed_data}});
    auto wide = fixture("cmd_vnode_bootstrap");
    wide[56] = 0;
    wide[57] = 0x20;
    EXPECT_EQ(code_of(decode_command(buffer(wide))), malformed_data);
    wide[57] = 0x10;
    EXPECT_EQ(code_of(decode_command(buffer(wide))), success);
    // A shard past the count, or of none.
    refuses(
      fixture("cmd_catalog_bootstrap"),
      {{72, 1, malformed_data}, {76, 0, malformed_data}});
    // Vnode 0 without its tenant, and another vnode with one.
    auto bare = fixture("cmd_vnode_bootstrap");
    std::fill(bare.begin() + 64, bare.end(), '\0');
    EXPECT_EQ(code_of(decode_command(buffer(bare))), malformed_data);
    bare[56] = 2;
    bare[60] = 1;
    EXPECT_EQ(code_of(decode_command(buffer(bare))), success);
    // No identity may be nil, nor the time none.
    for (const auto& [name, at] :
         {std::pair{"cmd_vnode_bootstrap", 8U},
          std::pair{"cmd_vnode_bootstrap", 40U},
          std::pair{"cmd_catalog_bootstrap", 40U},
          std::pair{"cmd_catalog_bootstrap", 56U},
          std::pair{"cmd_tick", 8U}}) {
        SCOPED_TRACE(at);
        auto nil = fixture(name);
        std::fill_n(nil.data() + at, 16, '\0');
        EXPECT_EQ(code_of(decode_command(buffer(nil))), malformed_data);
    }
    auto never = fixture("cmd_vnode_bootstrap");
    std::fill_n(never.begin() + 24, 8, '\0');
    EXPECT_EQ(code_of(decode_command(buffer(never))), malformed_data);
    // The date may be any, and is told as it stands.
    for (const auto at :
         {std::numeric_limits<std::int64_t>::min(),
          std::int64_t{0},
          std::numeric_limits<std::int64_t>::max()}) {
        auto dated = tick_command();
        dated.wall_at = runtime::wall_time{at};
        EXPECT_EQ(decode_command(encode_command(dated).value()).value(), dated);
    }
}

// The same of the commands of a range.
TEST(MetadataCommandsTest, AFieldOfARangesCommandIsHeldToItsBounds) {
    using enum errc;
    const auto refuses =
      [](std::string_view name, const std::vector<changed>& changes) {
          const auto wire = fixture(name);
          for (const auto& one : changes) {
              SCOPED_TRACE(std::string{name} + " " + std::to_string(one.at));
              auto other = wire;
              ASSERT_NE(other[one.at], one.value);
              other[one.at] = one.value;
              EXPECT_EQ(code_of(decode_command(buffer(other))), one.reason);
          }
      };
    // Bytes `from` to `to` as zeros.
    const auto without =
      [](std::string_view name, std::size_t from, std::size_t width) {
          SCOPED_TRACE(std::string{name} + " " + std::to_string(from));
          auto other = fixture(name);
          std::fill_n(other.data() + from, width, '\0');
          EXPECT_EQ(code_of(decode_command(buffer(other))), malformed_data);
      };
    for (const auto* name :
         {"cmd_seal_range",
          "cmd_delete_range",
          "cmd_update_range_policy",
          "cmd_open_segment",
          "cmd_begin_roll",
          "cmd_fail_roll",
          "cmd_seal_segment"}) {
        refuses(name, {{4, 2, malformed_data}});
        without(name, 40, 16);
    }
    refuses(
      "cmd_seal_range",
      {{56, 0, malformed_data},
       {56, 4, malformed_data},
       {58, 1, malformed_data}});
    // A version, a policy's bits and bounds, and what is left zero in it.
    without("cmd_update_range_policy", 56, 8);
    refuses(
      "cmd_update_range_policy",
      {{65, 1, malformed_data},
       {68, 0, malformed_data},
       {68, 33, malformed_data},
       {69, 1, malformed_data},
       {74, 0, malformed_data}});
    without("cmd_open_segment", 56, 16);
    without("cmd_open_segment", 72, 8);
    without("cmd_open_segment", 96, 8);
    without("cmd_open_segment", 104, 8);
    refuses(
      "cmd_open_segment",
      {{88, 0, malformed_data},
       {88, 33, malformed_data},
       {89, 0, malformed_data},
       {89, 4, malformed_data},
       {90, 1, malformed_data},
       {100, 1, malformed_data},
       {111, 1, malformed_data}});
    without("cmd_begin_roll", 56, 16);
    without("cmd_begin_roll", 72, 8);
    without("cmd_begin_roll", 88, 16);
    without("cmd_begin_roll", 104, 8);
    without("cmd_begin_roll", 128, 4);
    refuses(
      "cmd_begin_roll",
      {// Its successor's generation is the next one.
       {104, 3, malformed_data},
       // It was found by a start, or failed.
       {128, 0x20, malformed_data},
       {128, 0x41, malformed_data},
       // It stops, gives its place, or nothing that is known.
       {129, 0x40, malformed_data},
       {129, static_cast<char>(0x80), malformed_data},
       {130, 1, malformed_data},
       {131, 1, malformed_data},
       {132, 33, malformed_data},
       {133, 1, malformed_data}});
    auto itself = fixture("cmd_begin_roll");
    std::copy_n(itself.begin() + 56, 16, itself.begin() + 88);
    EXPECT_EQ(code_of(decode_command(buffer(itself))), malformed_data);
    without("cmd_fail_roll", 56, 16);
    refuses(
      "cmd_fail_roll",
      {{96, 0, malformed_data},
       {96, 6, malformed_data},
       {98, 1, malformed_data}});
    // It may have had no successor.
    auto alone = fixture("cmd_fail_roll");
    std::fill_n(alone.begin() + 72, 16, '\0');
    EXPECT_EQ(code_of(decode_command(buffer(alone))), success);
    without("cmd_seal_segment", 56, 16);
    without("cmd_seal_segment", 72, 8);
    // Of a segment that holds something: its end, its records, its bytes and
    // its first time.
    without("cmd_seal_segment", 88, 8);
    without("cmd_seal_segment", 96, 8);
    without("cmd_seal_segment", 104, 8);
    without("cmd_seal_segment", 144, 8);
    refuses(
      "cmd_seal_segment",
      {// More records than offsets.
       {96, 1, malformed_data},
       {128, 1, malformed_data},
       // The last append before the first.
       {159, 0, malformed_data},
       {170, 1, malformed_data}});
    auto empty = fixture("cmd_seal_segment");
    std::fill_n(empty.begin() + 88, 24, '\0');
    std::fill_n(empty.begin() + 144, 16, '\0');
    EXPECT_EQ(code_of(decode_command(buffer(empty))), success);
}

// The same of those of what a range keeps, and of producers.
TEST(MetadataCommandsTest, AListIsInItsOrderAndAsLongAsItSays) {
    using enum errc;
    const auto refuses = [](const std::string& wire, std::size_t at, char to) {
        SCOPED_TRACE(at);
        auto other = wire;
        ASSERT_NE(other[at], to);
        other[at] = to;
        EXPECT_EQ(code_of(decode_command(buffer(other))), malformed_data);
    };
    const auto without =
      [](std::string wire, std::size_t from, std::size_t width) {
          std::fill_n(wire.data() + from, width, '\0');
          EXPECT_EQ(code_of(decode_command(buffer(wire))), malformed_data)
            << from;
      };
    for (const auto* name :
         {"cmd_expire_segments", "cmd_segments_deleted", "cmd_trim_range"}) {
        refuses(fixture(name), 4, 4);
        without(fixture(name), 40, 16);
    }
    const auto lost = fixture("cmd_declare_lost");
    refuses(lost, 4, 5);
    without(lost, 40, 16);
    // None, more than there are, and what is kept at zero.
    refuses(lost, 56, 0);
    refuses(lost, 56, 2);
    refuses(lost, 58, 1);
    without(lost, lost.size() - 16, 16);
    const auto init = fixture("cmd_init_producer");
    refuses(init, 4, 3);
    without(init, 40, 16);
    without(init, 56, 16);
    // One that was just made has no epoch to give up.
    refuses(init, 72, 1);
    refuses(init, 80, 2);
    refuses(init, 81, 1);
    const auto expired = fixture("cmd_expire_producers");
    refuses(expired, 4, 4);
    refuses(expired, 40, 0);
    refuses(expired, 40, 2);
    refuses(expired, 42, 0);
    refuses(expired, 42, 4);
    // One that its client closed states no time, and the others a minute.
    refuses(expired, 42, 2);
    without(expired, 48, 8);
    refuses(expired, 44, 1);
    without(expired, 56, 16);
    without(expired, 72, 8);
    const auto active = fixture("cmd_producers_active");
    refuses(active, 40, 0);
    refuses(active, 40, 2);
    refuses(active, 42, 1);
    without(active, 48, 16);

    testing::draws ids{3};
    std::vector<model::producer_id> some;
    for (std::size_t i = 0; i != command_producers_max + 1; ++i)
        some.push_back(testing::identity<model::producer_id>(ids));
    std::ranges::sort(some, canonical_order{});
    // With more behind the last than it says that there are.
    for (const auto& [wire, each] :
         {std::pair{lost, 24U}, {expired, 24U}, {active, 16U}}) {
        EXPECT_EQ(
          code_of(
            decode_command(buffer(wire + wire.substr(wire.size() - each)))),
          malformed_data);
        EXPECT_EQ(
          code_of(decode_command(buffer(wire + std::string(8, '\0')))),
          malformed_data);
    }
    const auto written = [&](auto body) {
        return encode_command(
          range_command("cmd_tick", 7, command_body{std::move(body)}));
    };
    const auto of_all = [&](std::size_t count) {
        expire_producers all{expiry_reason::memory, least_idle_time, {}};
        for (std::size_t i = 0; i != count; ++i)
            all.producers.push_back(
              {some[i], model::producer_epoch::make(i + 1).value()});
        return all;
    };
    const producers_active most{{some.begin(), some.end() - 1}};
    const auto longest = written(of_all(command_producers_max)).value();
    EXPECT_EQ(longest.size().value(), 12'344U);
    EXPECT_EQ(
      decode_command(longest).value().body,
      command_body{of_all(command_producers_max)});
    EXPECT_EQ(written(most).value().size().value(), 8'240U);
    EXPECT_EQ(
      decode_command(written(most).value()).value().body, command_body{most});
    EXPECT_FALSE(written(of_all(command_producers_max + 1)));
    EXPECT_FALSE(written(producers_active{some}));
    EXPECT_FALSE(written(producers_active{}));
    EXPECT_FALSE(written(producers_active{{some[1], some[0]}}));
    EXPECT_FALSE(written(producers_active{{some[0], some[0]}}));
    auto turned = of_all(2);
    std::swap(turned.producers[0], turned.producers[1]);
    EXPECT_FALSE(written(turned));
    auto soon = of_all(2);
    soon.idle = runtime::monotonic_duration{least_idle_time.nanoseconds() - 1};
    EXPECT_FALSE(written(soon));
    auto ended = of_all(1);
    ended.reason = expiry_reason::closed;
    EXPECT_FALSE(written(ended));
    ended.idle = {};
    EXPECT_TRUE(written(ended));
    ended.producers = of_all(2).producers;
    EXPECT_FALSE(written(ended));

    declare_lost all{
      std::get<create_topic>(create_command().body).first_range,
      {std::string(256, 'r'), std::string(64, 'o')},
      {}};
    EXPECT_FALSE(written(all));
    for (std::uint64_t i = 0; i != lost_segments_max; ++i)
        all.segments.push_back(
          {model::range_logical_end{i},
           testing::identity<model::segment_id>(ids)});
    EXPECT_EQ(written(all).value().size().value(), 6'544U);
    EXPECT_EQ(
      decode_command(written(all).value()).value().body, command_body{all});
    auto again = all;
    again.segments[1].begin = again.segments[0].begin;
    EXPECT_FALSE(written(again));
    all.segments.push_back(
      {model::range_logical_end{lost_segments_max},
       testing::identity<model::segment_id>(ids)});
    EXPECT_FALSE(written(all));
}

// Its kind is told before its length is held to it: a newer build's command is
// no damage.
TEST(MetadataCommandsTest, ACommandOfAnotherLengthIsRefused) {
    const auto wire = fixture("cmd_catalog_bootstrap");
    for (const std::size_t length : {0U, 1U, 39U, 40U, 79U})
        EXPECT_EQ(
          code_of(decode_command(buffer(wire.substr(0, length)))),
          errc::malformed_data)
          << length;
    EXPECT_EQ(
      code_of(decode_command(buffer(wire + '\0'))), errc::malformed_data);
    auto newer = wire + std::string(65'000, 'x');
    newer[0] = 4;
    EXPECT_EQ(code_of(decode_command(buffer(newer))), errc::unsupported_format);
}

TEST(MetadataCommandsTest, ACommandThatCouldNotBeReadIsNotWritten) {
    const auto refused = [](command what) {
        EXPECT_EQ(code_of(encode_command(what)), errc::invalid_argument);
    };
    auto of = vnode_command();
    of.id = {};
    refused(of);
    of = vnode_command();
    of.proposed_at = {};
    refused(of);
    of = vnode_command();
    std::get<vnode_bootstrap>(of.body).vnode = 1;
    refused(of);
    of = catalog_command();
    std::get<catalog_bootstrap>(of.body).identity.shard_count = 0;
    refused(of);
}

// The texts of a command end where its bytes do, whatever lengths they state.
TEST(MetadataCommandsTest, TextsAreWithinTheirBounds) {
    auto of = create_command();
    auto& body = std::get<create_topic>(of.body);
    body.name = model::topic_name::make(std::string(249, 'n')).value();
    body.note = {std::string(256, '\xff'), std::string(64, '\0')};
    const auto longest = encode_command(of).value();
    EXPECT_EQ(longest.size().value(), 752U);
    EXPECT_EQ(decode_command(longest).value(), of);
    for (const auto& note :
         {command_note{std::string(257, 'r'), {}},
          command_note{{}, std::string(65, 'o')}}) {
        body.note = note;
        EXPECT_EQ(code_of(encode_command(of)), errc::invalid_argument);
    }
    const auto wire = fixture("cmd_seal_topic");
    ASSERT_EQ(wire.size(), 80U);
    // Of the two that it has none of, the bytes that state it.
    for (const std::size_t at : {64U, 72U})
        for (const char length : {'\x01', '\x06', '\x07', '\x08', '\x7f'})
            for (const char high : {'\0', '\x01', '\x7f'}) {
                auto other = wire;
                other[at] = length;
                other[at + 1] = high;
                const auto read = decode_command(buffer(other));
                // One of as many zeros is a text, and stands for itself.
                const bool fits = high == 0 && length <= 6;
                ASSERT_EQ(read.has_value(), fits) << at << ' ' << int{length};
                if (fits) EXPECT_EQ(flat(encode_command(*read).value()), other);
            }
    // A name that is none.
    for (const char bad : {'/', ' ', '\0', '\x80'}) {
        auto other = fixture("cmd_create_topic");
        ASSERT_EQ(other[162], 'o');
        other[162] = bad;
        EXPECT_EQ(code_of(decode_command(buffer(other))), errc::malformed_data);
    }
}

TEST(MetadataCommandsTest, AStampIsTheTimeAlone) {
    auto encoded = encode_command(catalog_command()).value();
    ASSERT_TRUE(stamp_command(encoded, model::served_time{7}));
    auto expected = catalog_command();
    expected.proposed_at = model::served_time{7};
    EXPECT_EQ(decode_command(encoded).value(), expected);
    auto none = buffer(std::string(31, 'x'));
    EXPECT_FALSE(stamp_command(none, model::served_time{7}));
}

constexpr std::size_t objects_at = 120;
TEST(MetadataObjectsTest, AGroupsStateIsItsStatedBytes) {
    const auto wire = fixture("snapshot_group_state")
                        .substr(objects_at, group_state_bytes.value());
    const group_state state{
      std::get<vnode_bootstrap>(vnode_command().body).identity,
      model::served_time{3'001'000'000'000}};
    const model::group_id group{model::group_kind::vnode, 0};
    const auto encoded = encode_group_state(group, state);
    ASSERT_TRUE(encoded);
    EXPECT_EQ(flat(*encoded), wire);
    EXPECT_EQ(decode_group_state(group, buffer(wire)).value(), state);

    const auto refuses = [&](std::size_t at, char value) {
        SCOPED_TRACE(at);
        auto other = wire;
        ASSERT_NE(other[at], value);
        other[at] = value;
        EXPECT_EQ(
          code_of(decode_group_state(group, buffer(other))),
          errc::malformed_data);
    };
    // A broker, a shard count and no ring; and a time before the first command.
    refuses(16, 1);
    refuses(52, 1);
    refuses(48, 0);
    auto never = wire;
    std::fill_n(never.begin() + 56, 8, '\0');
    EXPECT_EQ(
      code_of(decode_group_state(group, buffer(never))), errc::malformed_data);
    EXPECT_EQ(
      code_of(decode_group_state(group, buffer(wire + '\0'))),
      errc::malformed_data);
    EXPECT_EQ(
      code_of(encode_group_state(group, {state.identity, {}})),
      errc::invalid_argument);
    // Another group's.
    for (const model::group_id other :
         {model::group_id{model::group_kind::vnode, 1},
          model::group_id{model::group_kind::shard_catalog, 0}}) {
        EXPECT_EQ(
          code_of(decode_group_state(other, buffer(wire))),
          errc::malformed_data);
        EXPECT_EQ(
          code_of(encode_group_state(other, state)), errc::invalid_argument);
    }
}
TEST(MetadataObjectsTest, ACatalogsStateIsItsStatedBytes) {
    const group_state state{
      std::get<catalog_bootstrap>(catalog_command().body).identity, first_time};
    const model::group_id group{model::group_kind::shard_catalog, 0};
    const auto encoded = encode_group_state(group, state);
    ASSERT_TRUE(encoded);
    EXPECT_EQ(decode_group_state(group, *encoded).value(), state);
    const auto& identity = std::get<catalog_identity>(state.identity);
    std::string stated;
    for (const auto byte : identity.cluster.bytes())
        stated.push_back(static_cast<char>(byte));
    for (const auto byte : identity.broker.bytes())
        stated.push_back(static_cast<char>(byte));
    // No tenant and no ring.
    stated.resize(52);
    const auto number = [&stated](std::uint64_t value, unsigned bytes) {
        for (unsigned i = 0; i != bytes; ++i)
            stated.push_back(static_cast<char>(value >> (8 * i)));
    };
    number(identity.shard_count, 4);
    number(state.last_proposed_at.nanoseconds(), 8);
    EXPECT_EQ(flat(*encoded), stated);
    auto tenant = flat(*encoded);
    tenant[32] = 1;
    EXPECT_EQ(
      code_of(decode_group_state(group, buffer(tenant))), errc::malformed_data);
}

// Of every bit the decoder either finds the value wrong or gives it back.
TEST(MetadataObjectsTest, EveryFlippedBitIsRefusedOrCarried) {
    const auto flips = [](const std::string& wire, auto written_again) {
        for (std::size_t bit = 0; bit != 8 * wire.size(); ++bit) {
            auto other = wire;
            other[bit / 8] ^= static_cast<char>(1U << (bit % 8));
            const auto again = written_again(buffer(other));
            if (again) EXPECT_EQ(*again, other) << "bit " << bit;
        }
    };
    using written = std::optional<std::string>;
    std::vector<command> all{
      vnode_command(), catalog_command(), tick_command()};
    for (const auto& [name, what] : topic_commands())
        all.push_back(what);
    for (const auto& what : all) {
        flips(flat(encode_command(what).value()), [](const auto& encoded) {
            const auto read = decode_command(encoded);
            return read ? written{flat(encode_command(*read).value())}
                        : written{};
        });
        std::visit(
          [&]<typename Body>(const Body& body) {
              if constexpr (requires { group_of(body); }) {
                  const auto group = group_of(body);
                  flips(
                    flat(encode_group_state(group, {body.identity, first_time})
                           .value()),
                    [&](const auto& encoded) {
                        const auto read = decode_group_state(group, encoded);
                        return read
                                 ? written{flat(
                                     encode_group_state(group, *read).value())}
                                 : written{};
                    });
              }
          },
          what.body);
    }
}

command later(command what, std::uint64_t by) {
    what.proposed_at = model::served_time{what.proposed_at.nanoseconds() + by};
    return what;
}
constexpr auto refused_for(command_defect why) {
    return command_verdict{std::unexpected(why)};
}
command_verdict apply(group_objects& to, const command& what) {
    return metadata::apply(to, model::log_index{1}, what, nullptr);
}

TEST(MetadataApplyTest, AGroupsFirstCommandMakesItOnce) {
    for (const auto& [group, what] :
         {std::pair{
            model::group_id{model::group_kind::vnode, 0}, vnode_command()},
          std::pair{
            model::group_id{model::group_kind::shard_catalog, 0},
            catalog_command()}}) {
        group_objects objects{group};
        EXPECT_EQ(judge(objects, what), command_verdict{command_answer{}});
        EXPECT_FALSE(objects.self);
        EXPECT_EQ(apply(objects, what), command_verdict{command_answer{}});
        ASSERT_TRUE(objects.self);
        EXPECT_EQ(objects.self->last_proposed_at, first_time);
        std::visit(
          [&]<typename Body>(const Body& body) {
              if constexpr (requires { group_of(body); })
                  EXPECT_EQ(
                    objects.self->identity, group_identity{body.identity});
          },
          what.body);
        const auto made = objects.self;
        for (const auto& again : {what, later(what, 1)}) {
            EXPECT_EQ(
              judge(objects, again), refused_for(command_defect::out_of_place));
            EXPECT_EQ(
              apply(objects, again), refused_for(command_defect::out_of_place));
            EXPECT_EQ(objects.self, made);
        }
    }
}
TEST(MetadataApplyTest, AnotherGroupsCommandIsADefect) {
    for (const model::group_id group :
         {model::group_id{model::group_kind::vnode, 1},
          model::group_id{model::group_kind::shard_catalog, 1}})
        for (const auto& what : {vnode_command(), catalog_command()}) {
            group_objects objects{group};
            EXPECT_EQ(
              apply(objects, what), refused_for(command_defect::foreign_group));
            EXPECT_FALSE(objects.self);
        }
    // One that is right but for its number.
    auto what = vnode_command();
    what.body = vnode_bootstrap{
      2,
      {std::get<vnode_bootstrap>(what.body).identity.cluster, 4, std::nullopt}};
    group_objects third{model::group_id{model::group_kind::vnode, 3}};
    EXPECT_EQ(apply(third, what), refused_for(command_defect::foreign_group));
    group_objects second{model::group_id{model::group_kind::vnode, 2}};
    EXPECT_TRUE(apply(second, what));
}
// A command moves its group's time to its own stamp, and none is stamped as an
// earlier one was.
TEST(MetadataApplyTest, AStampRisesWithEveryCommand) {
    group_objects objects{model::group_id{model::group_kind::vnode, 0}};
    EXPECT_EQ(
      apply(objects, tick_command()),
      refused_for(command_defect::out_of_place));
    auto timeless = vnode_command();
    timeless.proposed_at = {};
    EXPECT_EQ(
      apply(objects, timeless), refused_for(command_defect::stale_stamp));
    EXPECT_FALSE(objects.self);
    ASSERT_TRUE(apply(objects, vnode_command()));
    const auto identity = objects.self->identity;
    auto what = tick_command();
    for (const std::uint64_t at : {2U, 3U, 1000U}) {
        what.proposed_at = model::served_time{at};
        what.wall_at = runtime::wall_time{-static_cast<std::int64_t>(at)};
        EXPECT_EQ(apply(objects, what), command_verdict{command_answer{}});
        EXPECT_EQ(objects.self->last_proposed_at, what.proposed_at);
        EXPECT_EQ(objects.self->identity, identity);
        const auto held = objects.self;
        for (const std::uint64_t stale : {at, at - 1, std::uint64_t{0}}) {
            auto old = what;
            old.proposed_at = model::served_time{stale};
            EXPECT_EQ(
              judge(objects, old), refused_for(command_defect::stale_stamp));
            EXPECT_EQ(
              apply(objects, old), refused_for(command_defect::stale_stamp));
            EXPECT_EQ(objects.self, held);
        }
    }
}
TEST(MetadataApplyTest, EveryDefectHasItsWords) {
    using enum command_defect;
    std::vector<std::string_view> words;
    for (const auto why :
         {unknown,
          malformed,
          foreign_group,
          stale_stamp,
          out_of_place,
          taken_identity})
        words.push_back(to_string(why));
    std::ranges::sort(words);
    EXPECT_EQ(std::ranges::adjacent_find(words), words.end());
}
} // namespace
} // namespace kwaque::metadata
