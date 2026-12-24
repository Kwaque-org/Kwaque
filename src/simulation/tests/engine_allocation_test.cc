#include "src/runtime/testing/allocation_failures.h"
#include "src/simulation/tests/engine_history_fixture.h"
#include "src/storage/tests/engine_history.h"
#include "src/storage/tests/engine_history_contract.h"
#include "src/storage/tests/engine_ledger.h"

#include <gtest/gtest.h>

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <exception>
#include <stdexcept>
#include <string_view>
#include <utility>
#include <vector>

// Allocation failure swept through the owners a shard's engine runs, one step
// of a history at a time, one failure a round. A life in which an allocation
// failed may end there as a crash; either way the ledger holds, the store
// leaves no budget charged and no file open, and the round leaves no more
// objects live than it found. One failure a round: past a process's first
// failure, the exceptions Seastar and the C++ runtime raise would need more
// emergency memory than a sweep can keep.
namespace {
using namespace kwaque;
namespace fixture = simulation::testing::engine_history_fixture;
namespace histories = storage::testing::engine_history_contract;
using histories::history_step;
using runtime::testing::allocation_window;
using storage::testing::engine_history;
using storage::testing::history_op;
using storage::testing::history_survival;
using verdict = storage::testing::engine_ledger::verdict;

// On every change a dozen points of each window are failed, spread over it;
// with the switch every point is.
std::uint64_t sampled_points() {
    return std::getenv("KWAQUE_FULL_SWEEPS") != nullptr ? 0 : 12;
}

// The place of the first operation of this kind at or after `from`.
std::size_t
first(const engine_history& history, history_op wanted, std::size_t from = 0) {
    for (auto at = from; at != history.operations.size(); ++at)
        if (history.operations[at].op == wanted) return at;
    ADD_FAILURE() << "the history has no such operation";
    return 0;
}

// One run of `history` with `window` open over `step` alone.
void round(
  const engine_history& history, history_step step, allocation_window& window) {
    fixture::around looked;
    looked.asking = [&window, step](const history_step& asked) {
        if (asked == step) window.open();
    };
    looked.ended = [&window, step](const history_step& asked, bool threw) {
        if (asked == step) window.close();
        // A life in which an allocation failed may end at any later step.
        return threw && asked.life == step.life && window.failures() != 0;
    };
    try {
        const auto report = fixture::run(history, {}, std::move(looked)).get();
        window.close();
        EXPECT_EQ(report.verdict, verdict::holds)
          << storage::testing::verdict_name(report.verdict) << " about "
          << report.about << ", failing allocation " << window.at();
    } catch (const std::exception& failed) {
        window.close();
        ADD_FAILURE() << "failing allocation " << window.at() << ": "
                      << failed.what();
    }
}

void sweep(
  std::string_view name, const engine_history& history, history_step step) {
    if (!runtime::testing::allocation_failures_available)
        GTEST_SKIP() << "this build cannot fail an allocation";
    const auto swept = runtime::testing::sweep_allocation_failures(
      sampled_points(), [&](allocation_window& window) {
          round(history, step, window);
          EXPECT_LE(window.failures(), 1U);
      });
    runtime::testing::print_sweep(name, swept);
    EXPECT_GT(swept.points, 0U);
    EXPECT_GT(swept.failed, 0U);
    EXPECT_EQ(swept.leaks, 0U);
}

// The fixed history with everything a history can ask of a store and a
// restart in it.
struct whole_life final {
    engine_history history{storage::testing::whole_life_history()};
    std::size_t restart{first(history, history_op::restart)};
    [[nodiscard]] history_step
    operation(history_op wanted, std::size_t from, std::uint32_t life) const {
        return {
          history_step::kind::operation, life, first(history, wanted, from)};
    }
};

// Two segments with requests in both, and then a crash that keeps
// everything: the start that follows scans a WAL whose every request is a
// candidate.
engine_history crashed_after_appends() {
    auto history = storage::testing::appended_history();
    history.header.survival = history_survival::all;
    history.operations.push_back({history_op::crash});
    return history;
}
} // namespace

TEST(EngineAllocationTest, ABuildThatFailsAllocationsCountsLiveObjects) {
    EXPECT_TRUE(
      !runtime::testing::allocation_failures_available
      || runtime::testing::live_objects_counted);
}

// A life with nothing failing leaves no more objects live than it found,
// once a first life has made what the process makes once.
TEST(EngineAllocationTest, ALifeLeavesNothingLive) {
    if (!runtime::testing::live_objects_counted)
        GTEST_SKIP() << "this build's allocator does not count live objects";
    const auto history = storage::testing::whole_life_history();
    const auto life = [&history] {
        const auto report = fixture::run(history, {}).get();
        EXPECT_EQ(report.verdict, verdict::holds) << report.about;
    };
    life();
    life();
    const auto before = runtime::testing::live_objects();
    life();
    EXPECT_EQ(runtime::testing::live_objects(), before);
}

TEST(EngineAllocationTest, AStartOnAStoreNeverUsed) {
    const whole_life life;
    sweep("a first start", life.history, {history_step::kind::start, 0, 0});
}

TEST(EngineAllocationTest, ACreation) {
    const whole_life life;
    sweep("a creation", life.history, life.operation(history_op::create, 1, 0));
}

TEST(EngineAllocationTest, AReaderOfASegmentThatIsWritten) {
    const whole_life life;
    sweep(
      "a reader of a written segment",
      life.history,
      life.operation(history_op::read, 0, 0));
}

TEST(EngineAllocationTest, ASeal) {
    const whole_life life;
    sweep("a seal", life.history, life.operation(history_op::seal, 0, 0));
}

TEST(EngineAllocationTest, AReaderOfASealedSegment) {
    const whole_life life;
    sweep(
      "a reader of a sealed segment",
      life.history,
      life.operation(
        history_op::read, first(life.history, history_op::seal), 0));
}

TEST(EngineAllocationTest, ACheckpoint) {
    const whole_life life;
    sweep(
      "a checkpoint",
      life.history,
      life.operation(history_op::checkpoint, 0, 0));
}

TEST(EngineAllocationTest, AStop) {
    const whole_life life;
    sweep(
      "a stop", life.history, {history_step::kind::stop, 0, life.restart + 1});
}

TEST(EngineAllocationTest, AStartAfterAStop) {
    const whole_life life;
    sweep(
      "a start after a stop",
      life.history,
      {history_step::kind::start, 1, life.restart + 1});
}

TEST(EngineAllocationTest, ARemovalOfARecoveredSegment) {
    const whole_life life;
    sweep(
      "a removal of a recovered segment",
      life.history,
      life.operation(history_op::remove, life.restart, 1));
}

TEST(EngineAllocationTest, ARemovalOfASealedSegment) {
    const auto history = storage::testing::removed_history();
    sweep(
      "a removal of a sealed segment",
      history,
      {history_step::kind::operation, 0, first(history, history_op::remove)});
}

TEST(EngineAllocationTest, AStartAfterACrash) {
    const auto history = crashed_after_appends();
    sweep(
      "a start after a crash",
      history,
      {history_step::kind::start, 1, first(history, history_op::crash) + 1});
}

// A sampled sweep fails one point in each stride of its window, at a
// position its offset spreads across the stride: two offsets fail different
// points of one window, offset 0 the stride's first, successive offsets
// positions far apart, one offset the same points again, and a sweep of every
// point is the same at any offset.
TEST(EngineAllocationTest, SampledPointsMoveWithTheOffset) {
    using runtime::testing::sampled_allocation_points;
    constexpr std::uint64_t points = 453'592;
    constexpr std::uint64_t sample = 128;
    const auto first = sampled_allocation_points(points, sample, 0);
    ASSERT_EQ(first.size(), sample);
    for (std::uint64_t i = 0; i != sample; ++i)
        EXPECT_EQ(first[i], i * points / sample);
    for (const auto offset : {std::uint64_t{1}, points / sample - 1}) {
        const auto moved = sampled_allocation_points(points, sample, offset);
        ASSERT_EQ(moved.size(), sample);
        for (std::uint64_t i = 0; i != sample; ++i) {
            EXPECT_NE(moved[i], first[i]);
            // Each stays within its own stride.
            EXPECT_GE(moved[i], i * points / sample);
            EXPECT_LT(moved[i], (i + 1) * points / sample);
        }
    }
    const auto a = sampled_allocation_points(points, sample, 17);
    const auto b = sampled_allocation_points(points, sample, 18);
    for (std::uint64_t i = 0; i != sample; ++i)
        for (std::uint64_t j = 0; j != sample; ++j)
            EXPECT_NE(a[i], b[j]);
    // Successive offsets, one a night, spread across the stride rather than
    // step through it: the first 16 fail positions at least a 64th of the
    // stride apart.
    constexpr auto stride = points / sample;
    std::vector<std::uint64_t> positions;
    for (std::uint64_t offset = 0; offset != 16; ++offset)
        positions.push_back(
          sampled_allocation_points(points, sample, offset).front());
    for (std::size_t i = 0; i != positions.size(); ++i)
        for (std::size_t j = i + 1; j != positions.size(); ++j)
            EXPECT_GE(
              std::max(positions[i], positions[j])
                - std::min(positions[i], positions[j]),
              stride / 64)
              << "offsets " << i << " and " << j << " fail positions "
              << positions[i] << " and " << positions[j];
    // A run replays by setting its offset: the same offset, the same points.
    EXPECT_EQ(
      sampled_allocation_points(
        points, sample, runtime::testing::parse_sweep_offset("4242")),
      sampled_allocation_points(points, sample, 4242));
    // Every point, whatever the offset.
    EXPECT_EQ(
      sampled_allocation_points(1000, 0, 7),
      sampled_allocation_points(1000, 0, 0));
    EXPECT_EQ(sampled_allocation_points(1000, 0, 7).size(), 1000U);
    EXPECT_EQ(sampled_allocation_points(10, 64, 3).size(), 10U);
    // A run with the offset set takes it; an unset one is 0; one that is not
    // a count is refused. The case never writes the environment, whose value
    // the sweeps after it in this binary take.
    EXPECT_EQ(runtime::testing::parse_sweep_offset("4242"), 4242U);
    EXPECT_EQ(runtime::testing::parse_sweep_offset(nullptr), 0U);
    for (const char* refused : {"42x", "", "-1", "18446744073709551616"})
        EXPECT_THROW(
          static_cast<void>(runtime::testing::parse_sweep_offset(refused)),
          std::invalid_argument)
          << refused;
}
