#include "src/base/units.h"
#include "src/bytes/fragmented_buffer.h"
#include "src/metadata/commands.h"
#include "src/metadata/group_machine.h"
#include "src/metadata/objects.h"
#include "src/model/identity.h"
#include "src/model/position.h"
#include "src/model/served_time.h"
#include "src/raft/journal_types.h"
#include "src/raft/single_voter.h"
#include "src/runtime/time.h"
#include "src/storage/format_context.h"
#include "src/storage/retention.h"

#include <gtest/gtest.h>

#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <limits>
#include <optional>
#include <string>
#include <utility>
#include <vector>

// What a wrong clock does to retention by age. A range closes a segment each
// hour, keeps seven days of them, and is swept every ten minutes, for forty
// days in which its broker's date, or the broker, is not what it should be.
namespace kwaque {
namespace {

// In minutes.
constexpr std::int64_t hour = 60;
constexpr std::int64_t day = 24 * hour;
constexpr std::int64_t year = 365 * day;
constexpr std::int64_t days = 40;
constexpr std::int64_t retention = 7 * day;
constexpr std::int64_t trouble = 20 * day;
constexpr std::uint64_t minute = 60'000'000'000;

constexpr raft::group_id group{raft::group_kind::vnode, 1};
runtime::monotonic_time monotonic;

template<typename Id>
Id numbered(std::uint8_t value) {
    std::array<std::uint8_t, Id::width> bytes{};
    bytes.fill(value);
    return Id::make(bytes).value();
}

// The time served, as the machine that a broker runs counts it. A command that
// closes a segment has a stamp and the date; a start has what the log held.
class served final {
public:
    void start(std::uint64_t newest) {
        machine_.emplace(
          []() noexcept { return monotonic; }, byte_count{1_MiB});
        read(
          {.id = numbered<model::command_id>(1),
           .proposed_at = model::served_time{1},
           .wall_at = {},
           .body = metadata::vnode_bootstrap{
             1, {numbered<model::cluster_id>(2), 4, std::nullopt}}});
        if (newest > 1)
            read(
              {.id = numbered<model::command_id>(1),
               .proposed_at = model::served_time{newest},
               .wall_at = {},
               .body = metadata::tick{}});
        machine_->serving();
    }
    // Its stamp.
    std::uint64_t close(std::int64_t date) {
        auto data = encoded(
          {.id = numbered<model::command_id>(1),
           .proposed_at = model::served_time{1},
           .wall_at = runtime::wall_time{date},
           .body = metadata::tick{}});
        const raft::log_command what{
          group, {raft::log_term{1}, raft::log_index{++index_}}, data};
        machine_->stamp(what);
        EXPECT_TRUE(machine_->apply(what));
        return machine_->find(group)->last_proposed_at.nanoseconds();
    }
    [[nodiscard]] std::uint64_t now(std::int64_t /*date*/) const {
        return machine_->served().nanoseconds();
    }

private:
    static bytes::fragmented_buffer encoded(const metadata::command& what) {
        return metadata::encode_command(what).value();
    }
    void read(const metadata::command& what) {
        auto data = encoded(what);
        EXPECT_TRUE(machine_->apply(
          {group, {raft::log_term{1}, raft::log_index{++index_}}, data}));
    }
    std::optional<metadata::group_machine> machine_;
    std::uint64_t index_{0};
};
// The rule that it is not: the date, held to what was already said.
class clamped_date final {
public:
    void start(std::uint64_t newest) { last_ = newest; }
    std::uint64_t close(std::int64_t date) { return last_ = now(date); }
    [[nodiscard]] std::uint64_t now(std::int64_t date) {
        const auto wall = static_cast<std::uint64_t>(
          std::max<std::int64_t>(date, 1));
        return last_ = std::max(last_ + 1, wall);
    }

private:
    std::uint64_t last_{0};
};

struct span final {
    std::int64_t from, to;
};
struct scenario final {
    std::string name;
    // What the date is off by.
    std::function<std::int64_t(std::int64_t)> error;
    std::vector<span> down{}, paused{};
};
struct outcome final {
    // The least real age that a segment went at, and the most held at once.
    std::int64_t youngest{std::numeric_limits<std::int64_t>::max()};
    std::size_t most{0};
};

template<typename Rule>
outcome run(const scenario& of) {
    const auto within = [](const std::vector<span>& spans, std::int64_t at) {
        return std::ranges::any_of(spans, [at](const span& one) {
            return one.from <= at && at < one.to;
        });
    };
    const auto segment = storage::segment_context::make(
                           numbered<model::cluster_id>(1),
                           numbered<model::topic_id>(4),
                           numbered<model::range_id>(5),
                           numbered<model::segment_id>(6),
                           model::segment_generation::make(1).value())
                           .value();
    Rule rule;
    outcome told;
    std::vector<storage::retention_segment> held;
    std::vector<std::int64_t> closed_at;
    std::uint64_t newest = 1;
    bool up = false;
    monotonic = runtime::monotonic_time{17 * minute};
    for (std::int64_t at = 0; at != days * day; ++at) {
        if (within(of.down, at)) {
            up = false;
            continue;
        }
        if (within(of.paused, at)) continue;
        monotonic = runtime::monotonic_time{monotonic.nanoseconds() + minute};
        // The first of a store's years are long after the epoch.
        const auto date = (60 * year + at + of.error(at))
                          * static_cast<std::int64_t>(minute);
        if (!std::exchange(up, true)) rule.start(newest);
        if (at % 10 != 0) continue;
        if (at % hour == 0) {
            newest = rule.close(date);
            held.push_back(
              {segment,
               model::range_logical_end{held.size() + 1},
               model::served_time{newest}});
            closed_at.push_back(at);
        }
        const auto now = rule.now(date);
        const std::vector<storage::retention_local> local(
          held.size(), {byte_count{1}, storage::retention_need::none});
        const auto selected = storage::select_retention(
          {held,
           now > retention * minute
             ? std::optional{model::served_time{now - retention * minute}}
             : std::nullopt,
           std::nullopt,
           model::range_logical_end{std::numeric_limits<std::uint64_t>::max()}},
          local);
        const auto gone = static_cast<std::ptrdiff_t>(selected.count);
        for (std::ptrdiff_t i = 0; i != gone; ++i)
            told.youngest = std::min(
              told.youngest, at - closed_at[static_cast<std::size_t>(i)]);
        held.erase(held.begin(), held.begin() + gone);
        closed_at.erase(closed_at.begin(), closed_at.begin() + gone);
        told.most = std::max(told.most, held.size());
    }
    return told;
}

std::function<std::int64_t(std::int64_t)> off(
  std::int64_t by,
  std::int64_t from = trouble,
  std::int64_t until = std::numeric_limits<std::int64_t>::max()) {
    return [=](std::int64_t at) { return from <= at && at < until ? by : 0; };
}
std::vector<scenario> scenarios() {
    constexpr auto t = trouble;
    std::vector<span> nightly;
    for (std::int64_t at = 1; at != days; ++at)
        nightly.push_back({at * day + 5, at * day + 15});
    return {
      {"no error", off(0)},
      {"an hour back, for good", off(-hour)},
      {"a year back, for good", off(-year)},
      {"twelve years back for 51 minutes", off(-12 * year, t, t + 51)},
      {"an hour ahead for 30 minutes", off(hour, t, t + 30)},
      {"a year ahead for 30 minutes", off(year, t, t + 30)},
      {"a year ahead, for good", off(year)},
      {"seventy years ahead for 3 hours", off(73 * year, t, t + 3 * hour)},
      {"a year ahead for 3 hours, and a restart in them",
       off(year, t, t + 3 * hour),
       {{t + hour, t + hour + 10}}},
      {"a start a year ahead, right after 30 minutes",
       off(year, t, t + 40),
       {{t, t + 10}}},
      {"a start at the epoch, right after 5 minutes",
       off(-56 * year, t, t + 15),
       {{t, t + 10}}},
      {"a start at the epoch, right after 3 hours",
       off(-56 * year, t, t + 10 + 3 * hour),
       {{t, t + 10}}},
      {"down for 8 days", off(0), {{t, t + 8 * day}}},
      {"paused for 8 hours", off(0), {}, {{t, t + 8 * hour}}},
      {"down for 10 minutes a day", off(0), nightly}};
}

TEST(ServedTimeTest, NoDateTakesAwayWhatWasNotKeptForItsTime) {
    constexpr std::size_t full = retention / hour + 1;
    std::size_t early = 0, piled = 0;
    for (const auto& of : scenarios()) {
        SCOPED_TRACE(of.name);
        const auto told = run<served>(of);
        EXPECT_GE(told.youngest, retention);
        EXPECT_LT(told.youngest, retention + 3 * hour);
        EXPECT_LE(told.most, full + 2);
        // What the date would have done.
        const auto by_date = run<clamped_date>(of);
        early += by_date.youngest < retention ? 1U : 0U;
        piled += by_date.most > 2 * full ? 1U : 0U;
    }
    EXPECT_EQ(early, 7U);
    EXPECT_EQ(piled, 5U);
}

} // namespace
} // namespace kwaque
