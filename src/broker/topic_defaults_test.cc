#include "src/base/units.h"
#include "src/broker/startup_policy.h"
#include "src/broker/storage_plan.h"
#include "src/broker/topic_defaults.h"
#include "src/bytes/allocation_profile.h"
#include "src/codec/limits.h"
#include "src/config/bootstrap_config.h"
#include "src/model/epoch.h"
#include "src/model/identity.h"
#include "src/model/topic_policy.h"
#include "src/runtime/time.h"
#include "src/storage/format_context.h"
#include "src/storage/local_engine_fitting.h"
#include "src/storage/local_metadata.h"
#include "src/storage/segment_writer_state.h"

#include <gtest/gtest.h>

#include <algorithm>
#include <array>
#include <cstdint>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <functional>
#include <map>
#include <regex>
#include <string>
#include <utility>
#include <vector>

namespace {

using namespace kwaque;
using broker::detail::topic_defaults;
using model::policy_field;
using model::policy_field_set;
using enum model::policy_field;

storage::local_engine_config engine_of(const config::bootstrap_config& loaded) {
    return broker::engine_configuration(loaded, 1).value();
}

model::topic_policy made(const config::bootstrap_config& loaded) {
    return topic_defaults(loaded, engine_of(loaded));
}

std::string refusal(const config::bootstrap_config& loaded) {
    try {
        static_cast<void>(made(loaded));
    } catch (const broker::detail::configuration_error& refused) {
        return refused.what();
    }
    return {};
}

storage::segment_context segment_of() {
    std::array<std::uint8_t, 16> octets{};
    octets.fill(0x5a);
    return storage::segment_context::make(
             model::cluster_id::make(octets).value(),
             model::topic_id::make(octets).value(),
             model::range_id::make(octets).value(),
             model::segment_id::make(octets).value(),
             model::segment_generation::make(3).value())
      .value();
}

TEST(TopicDefaultsTest, AFileThatNamesNothingTakesTheStandardPolicy) {
    EXPECT_EQ(made({}).values(), model::standard_topic_policy);
}

TEST(TopicDefaultsTest, EachKeyLandsInItsField) {
    config::bootstrap_config loaded;
    loaded.topic_defaults = {
      .maximum_record_bytes = 1'000,
      .maximum_batch_bytes = 5'000,
      .segment_bytes = 6'000'000,
      .segment_lifetime_ms = 70'000,
      .retention_ms = 90'000,
      .retention_bytes = 8'000'000,
      .retry_window_ms = 80'000,
      .retry_depth = 3};
    const auto policy = made(loaded);
    EXPECT_EQ(policy.values().set.bits(), 0xffU);
    const std::vector<std::pair<std::string, std::string>> expected{
      {"topic_defaults_retry_depth", "3"},
      {"topic_defaults_maximum_record_bytes", "1000"},
      {"topic_defaults_maximum_batch_bytes", "5000"},
      {"topic_defaults_segment_bytes", "6000000"},
      {"topic_defaults_segment_lifetime_ms", "70000"},
      {"topic_defaults_retention_ms", "90000"},
      {"topic_defaults_retention_bytes", "8000000"},
      {"topic_defaults_retry_window_ms", "80000"}};
    EXPECT_EQ(broker::default_policy_values(policy), expected);
    EXPECT_EQ(
      policy.values().segment_lifetime,
      runtime::monotonic_duration{70'000'000'000});
    loaded.topic_defaults.retention_ms = config::unlimited;
    loaded.topic_defaults.retention_bytes = config::unlimited;
    const auto kept = made(loaded);
    EXPECT_EQ(kept.values().retention_time, model::unlimited_time);
    EXPECT_EQ(kept.values().retention_bytes, model::unlimited_bytes);
    EXPECT_EQ(
      broker::default_policy_values(kept)[5],
      (std::pair<std::string, std::string>{
        "topic_defaults_retention_ms", "null"}));
}

TEST(TopicDefaultsTest, WhatTheFileLeavesOutFollowsWhatItNames) {
    config::bootstrap_config loaded;
    loaded.topic_defaults.retention_ms = 60'000;
    const auto brief = made(loaded).values();
    EXPECT_EQ(brief.set, policy_field_set{retention_time});
    EXPECT_EQ(brief.segment_lifetime, brief.retention_time);
    EXPECT_EQ(brief.retry_window, brief.retention_time);

    config::bootstrap_config limited;
    limited.storage.maximum_batch_bytes = 4'096;
    const auto small = made(limited).values();
    EXPECT_EQ(small.maximum_batch_bytes, byte_count{4'096});
    EXPECT_EQ(small.maximum_record_bytes, byte_count{3'896});
    EXPECT_TRUE(small.set.empty());
}

TEST(TopicDefaultsTest, ARefusalNamesTheKeyItsValueAndItsBounds) {
    using change = std::function<void(config::bootstrap_config&)>;
    struct row final {
        change of;
        std::string text;
    };
    for (const auto& [change, text] : std::vector<row>{
           {[](auto& of) { of.topic_defaults.retry_depth = 33; },
            "retry_depth is 33 and has to be from 1 to 32"},
           // Neither wraps to a depth within the bounds.
           {[](auto& of) { of.topic_defaults.retry_depth = 256 + 8; },
            "retry_depth is 264 and has to be from 1 to 32"},
           {[](auto& of) { of.topic_defaults.segment_bytes = 1'048'575; },
            "segment_bytes is 1048575 and has to be from 1048576 to "
            "2000000000"},
           {[](auto& of) { of.topic_defaults.segment_lifetime_ms = 59'999; },
            "segment_lifetime_ms is 59999 and has to be from 60000 to "
            "31536000000"},
           {[](auto& of) {
                of.topic_defaults.retention_ms = 60'000;
                of.topic_defaults.retry_window_ms = 60'001;
            },
            "retry_window_ms is 60001 and has to be from 60000 to 60000 "
            "beside retention_ms 60000"},
           // What bounds it is not in the file.
           {[](auto& of) {
                of.topic_defaults.segment_lifetime_ms = 864'000'000;
            },
            "segment_lifetime_ms is 864000000 and has to be from 60000 to "
            "604800000 beside retention_ms 604800000"},
           // Past what nanoseconds count, and not taken for no limit.
           {[](auto& of) {
                of.topic_defaults.retention_ms = 18'446'744'073'710;
            },
            "retention_ms is 18446744073710 and has to be from 60000 to "
            "3153600000000, or null"},
           {[](auto& of) {
                of.topic_defaults.retention_ms = 9'223'372'036'854'775'807;
            },
            "retention_ms is 9223372036854775807 and has to be from 60000 to "
            "3153600000000, or null"},
           {[](auto& of) {
                of.topic_defaults.maximum_batch_bytes = 4'096;
                of.topic_defaults.maximum_record_bytes = 3'897;
            },
            "maximum_record_bytes is 3897 and has to be from 1 to 3896 beside "
            "maximum_batch_bytes 4096 and storage.maximum_batch_bytes "
            "1052672"},
           // The broker's own limit took the batch down.
           {[](auto& of) {
                of.storage.maximum_batch_bytes = 4'096;
                of.topic_defaults.maximum_record_bytes = 1'048'576;
            },
            "maximum_record_bytes is 1048576 and has to be from 1 to 3896 "
            "beside maximum_batch_bytes 4096 and storage.maximum_batch_bytes "
            "4096"},
           {[](auto& of) { of.topic_defaults.maximum_batch_bytes = 1'052'673; },
            "maximum_batch_bytes is 1052673 and has to be from 201 to 1052672 "
            "beside segment_bytes 1000000000 and storage.maximum_batch_bytes "
            "1052672"},
           {[](auto& of) {
                of.topic_defaults.segment_bytes = 2'000'000;
                of.topic_defaults.retention_bytes = 1'999'999;
            },
            "segment_bytes is 2000000 and has to be from 1048576 to 1999999 "
            "beside retention_bytes 1999999"},
           {[](auto& of) {
                of.topic_defaults.retention_bytes = 62'259'000'000'001;
            },
            "retention_bytes is 62259000000001 and has to be from 1048576 to "
            "62259000000000, or null, beside segment_bytes 1000000000"},
         }) {
        config::bootstrap_config loaded;
        change(loaded);
        EXPECT_EQ(refusal(loaded), "kwaque.topic_defaults." + text);
    }
}

// What a writer takes into an empty segment drawn as small as it may be, on a
// device of this alignment.
byte_count taken_at(
  const storage::local_engine_config& engine,
  std::uint64_t segment,
  std::uint8_t depth,
  std::uint64_t unit) {
    const auto limits = storage::segment_admission_limits{}.within(
      engine.metadata.metadata_bytes);
    return storage::empty_segment_admits(
             {.segment = segment_of(),
              .physical_origin = {},
              .alignment
              = storage::storage_alignment::make(byte_count{unit}).value(),
              .profile = storage::storage_profile::v1,
              .record_profile = 1,
              .layout = storage::local_layout_kind::initial,
              .retry_depth = depth,
              .maximum_data_bytes
              = byte_count{(segment - segment / 20) / unit * unit},
              .maximum_lifetime = {}},
             limits,
             codec::limits::defaults(),
             bytes::charge,
             engine.wal.alignment,
             engine.metadata.operation_bytes)
      .value();
}

// The widest alignment leaves an empty segment the least, whatever its size and
// its topic's retry depth, and what it leaves there is the answer.
TEST(TopicDefaultsTest, AnEmptySegmentTakesTheAnswerOnEveryDevice) {
    const auto engine = engine_of({});
    const broker::empty_segment_room room{engine};
    const auto check = [&](std::uint64_t segment, std::uint8_t depth) {
        const auto answer = room(byte_count{segment});
        ASSERT_EQ(answer, taken_at(engine, segment, depth, 32_KiB)) << segment;
        for (const std::uint64_t unit :
             {std::uint64_t{512}, 4_KiB, 8_KiB, 16_KiB})
            ASSERT_LE(answer, taken_at(engine, segment, depth, unit))
              << segment << " at " << unit;
    };
    for (std::uint64_t step = 0; step != 2'000; ++step)
        check(1_MiB + step * 1'021, static_cast<std::uint8_t>(1 + step % 32));
    for (std::uint64_t segment = 4_MiB; segment < 2'000'000'000;
         segment += segment / 3)
        check(segment, 8);
    check(2'000'000'000, 32);
}

// The largest batch of a topic is what its empty segment takes, less what a
// batch grows by as its place is assigned, and one byte more is refused.
TEST(TopicDefaultsTest, ATopicsLargestBatchFitsAnEmptySegment) {
    config::bootstrap_config loaded;
    loaded.storage.maximum_batch_bytes = config::batch_bytes_max;
    const broker::empty_segment_room room{engine_of(loaded)};
    auto& file = loaded.topic_defaults;
    for (const auto& [segment, depth] : std::array{
           std::pair{1_MiB, 8},
           std::pair{1_MiB, 1},
           std::pair{1_MiB, 32},
           std::pair{std::uint64_t{1'100'000}, 8},
           std::pair{32_MiB, 8},
           std::pair{std::uint64_t{2'000'000'000}, 32}}) {
        SCOPED_TRACE(segment);
        file.segment_bytes = segment;
        file.retry_depth = depth;
        const auto taken = room(byte_count{segment}).value() - 16;
        const auto largest = std::min(taken, config::batch_bytes_max);
        file.maximum_batch_bytes.reset();
        EXPECT_EQ(
          made(loaded).values().maximum_batch_bytes.value(),
          std::min<std::uint64_t>(largest, 1'052'672));
        file.maximum_batch_bytes = largest;
        EXPECT_EQ(made(loaded).values().maximum_batch_bytes.value(), largest);
        file.maximum_batch_bytes = largest + 1;
        EXPECT_NE(
          refusal(loaded).find(
            "maximum_batch_bytes is " + std::to_string(largest + 1)
            + " and has to be from 201 to " + std::to_string(largest)),
          std::string::npos);
    }
}

// The guide's default and bounds of each key are the policy's.
TEST(TopicDefaultsTest, TheGuideStatesThePolicysTable) {
    const char* srcdir = std::getenv("TEST_SRCDIR");
    const char* workspace = std::getenv("TEST_WORKSPACE");
    ASSERT_NE(srcdir, nullptr);
    ASSERT_NE(workspace, nullptr);
    std::ifstream guide{
      std::filesystem::path{srcdir} / workspace / "docs" / "configuration.md"};
    ASSERT_TRUE(guide);
    std::map<std::string, std::string> defaults;
    for (const auto& [name, value] : broker::default_policy_values(made({})))
        defaults.emplace(
          name.substr(std::string{"topic_defaults_"}.size()), value);
    const std::map<std::string, policy_field> fields{
      {"retry_depth", retry_depth},
      {"maximum_record_bytes", maximum_record_bytes},
      {"maximum_batch_bytes", maximum_batch_bytes},
      {"segment_bytes", segment_bytes},
      {"segment_lifetime_ms", segment_lifetime},
      {"retention_ms", retention_time},
      {"retention_bytes", retention_bytes},
      {"retry_window_ms", retry_window}};
    const std::regex row{
      R"(^\| `topic_defaults\.([a-z_]+)` \| `(\w+)` \| ([\d,]+) to ([\d,]+).*\|$)"};
    std::size_t rows = 0;
    for (std::string line; std::getline(guide, line);) {
        std::smatch cells;
        if (!std::regex_match(line, cells, row)) continue;
        SCOPED_TRACE(line);
        ++rows;
        const auto number = [](std::string text) {
            std::erase(text, ',');
            return std::stoull(text);
        };
        const auto name = cells[1].str();
        const std::uint64_t unit = name.ends_with("_ms") ? 1'000'000 : 1;
        const auto [least, most] = model::bounds_of(fields.at(name));
        EXPECT_EQ(cells[2].str(), defaults.at(name));
        EXPECT_EQ(number(cells[3].str()) * unit, least);
        EXPECT_EQ(number(cells[4].str()) * unit, most);
        EXPECT_EQ(
          line.find("`null` for no limit") != std::string::npos,
          name == "retention_ms" || name == "retention_bytes");
    }
    EXPECT_EQ(rows, model::policy_field_count);
}

} // namespace
