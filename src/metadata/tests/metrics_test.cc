#include "src/metadata/metrics.h"

#include <seastar/core/metrics_api.hh>
#include <seastar/core/sstring.hh>

#include <gtest/gtest.h>

#include <cstdint>
#include <map>
#include <string>

namespace kwaque::metadata {
namespace {

// Each family is registered once, without a label that says whose it is, and
// tells the value that its name says.
TEST(MetadataMetricsTest, EachFamilyTellsItsOwnValue) {
    shard_metrics of{
      []() noexcept {
          return metric_values{
            .writes = 1,
            .records = 2,
            .bytes = 3,
            .write_microseconds = 4,
            .files = 5,
            .damaged_spans = 6,
            .snapshots = 7,
            .snapshot_bytes = 8,
            .served_seconds = 9,
            .commands = 10,
            .commands_refused = 11,
            .commands_exhausted = 12,
            .commands_timed_out = 13,
            .command_microseconds = 14,
            .topics = 15,
            .ranges = 16,
            .segments = 17,
            .producers = 18,
            .state_bytes = 19,
            .state_limit_bytes = 20,
            .state_reserved_bytes = 21,
            .state_unreserved_bytes = 22};
      },
      []() noexcept { return std::uint64_t{23}; }};
    of.start();
    const std::map<std::string, double> expected{
      {"metadata_journal_writes_total", 1},
      {"metadata_journal_records_total", 2},
      {"metadata_journal_bytes_total", 3},
      {"metadata_journal_write_microseconds_total", 4},
      {"metadata_journal_files", 5},
      {"metadata_journal_damaged_spans", 6},
      {"metadata_snapshots_total", 7},
      {"metadata_snapshot_bytes_total", 8},
      {"metadata_served_seconds", 9},
      {"metadata_commands_total", 10},
      {"metadata_commands_refused_total", 11},
      {"metadata_commands_exhausted_total", 12},
      {"metadata_commands_timed_out_total", 13},
      {"metadata_command_microseconds_total", 14},
      {"metadata_topics", 15},
      {"metadata_ranges", 16},
      {"metadata_segments", 17},
      {"metadata_producers", 18},
      {"metadata_state_bytes", 19},
      {"metadata_state_limit_bytes", 20},
      {"metadata_state_reserved_bytes", 21},
      {"metadata_state_unreserved_bytes", 22},
      {"metadata_journal_waiting_proposals", 23}};
    std::map<std::string, double> found;
    for (const auto& [name, family] : seastar::metrics::impl::get_value_map()) {
        const std::string text{name};
        if (!text.starts_with("metadata_")) continue;
        EXPECT_EQ(family.size(), 1U) << text;
        for (const auto& [holder, value] : family) {
            for (const auto& [label, of_it] : holder.labels())
                EXPECT_EQ(label, "shard") << text;
            const auto told = (*value)();
            const bool counts = text.ends_with("_total");
            found[text] = counts ? static_cast<double>(told.ui()) : told.d();
        }
    }
    EXPECT_EQ(found, expected);
}

} // namespace
} // namespace kwaque::metadata
