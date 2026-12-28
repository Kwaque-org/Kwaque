#include "src/raft/journal_room.h"
#include "src/raft/log_history.h"

#include <gtest/gtest.h>

#include <cstdint>
#include <iterator>
#include <map>
#include <memory>
#include <optional>
#include <string>
#include <vector>

namespace kwaque::raft {
namespace {
using history = log_history<std::string>;

void add(history& to, std::uint64_t index, std::string value) {
    to.add(
      std::make_unique<history::place>(log_index{index}, std::move(value)));
}
std::optional<std::string> at(const history& in, std::uint64_t index) {
    const auto* held = in.at_or_before(log_index{index});
    return held ? std::optional{held->value} : std::nullopt;
}
// How many a call dropped.
struct dropped final {
    std::vector<std::string>& values;
    void operator()(const history::place& gone) const {
        values.push_back(gone.value);
    }
};
std::vector<std::string> truncate_new(history& of, std::uint64_t index) {
    std::vector<std::string> gone;
    of.truncate_new(log_index{index}, dropped{gone});
    return gone;
}
std::vector<std::string> truncate_old(history& of, std::uint64_t index) {
    std::vector<std::string> gone;
    EXPECT_TRUE(of.truncate_old(log_index{index}, 100, dropped{gone}));
    return gone;
}
using values = std::vector<std::string>;

TEST(LogHistoryTest, AnEmptyHistoryHoldsNothing) {
    const history empty;
    EXPECT_TRUE(empty.empty());
    EXPECT_EQ(at(empty, 100), std::nullopt);
    EXPECT_EQ(empty.last(), nullptr);
    EXPECT_EQ(empty.after(log_index{0}), nullptr);
}

TEST(LogHistoryTest, AValueHoldsUntilTheNextOne) {
    history of;
    add(of, 1, "1");
    EXPECT_EQ(at(of, 0), std::nullopt);
    EXPECT_EQ(at(of, 1), "1");
    EXPECT_EQ(at(of, 2), "1");
    add(of, 100, "100");
    EXPECT_EQ(at(of, 100), "100");
    EXPECT_EQ(at(of, 201), "100");
    add(of, 200, "200");
    EXPECT_EQ(at(of, 0), std::nullopt);
    EXPECT_EQ(at(of, 1), "1");
    EXPECT_EQ(at(of, 100), "100");
    EXPECT_EQ(at(of, 101), "100");
    EXPECT_EQ(at(of, 199), "100");
    EXPECT_EQ(at(of, 200), "200");
    EXPECT_EQ(at(of, 201), "200");
    EXPECT_EQ(of.last()->from, log_index{200});
    EXPECT_EQ(of.after(log_index{0})->value, "1");
    EXPECT_EQ(of.after(log_index{1})->value, "100");
    EXPECT_EQ(of.after(log_index{200}), nullptr);
    EXPECT_EQ(of.size(), 3U);
}

TEST(LogHistoryDeathTest, AValueComesAfterTheLastOne) {
    history of;
    add(of, 100, "100");
    EXPECT_DEATH(add(of, 99, ""), "KQ-LOG-HISTORY-ORDER");
    EXPECT_DEATH(add(of, 100, ""), "KQ-LOG-HISTORY-ORDER");
}

TEST(LogHistoryTest, NewValuesAreDroppedFromAnIndexOn) {
    history of;
    add(of, 100, "100");
    add(of, 200, "200");
    EXPECT_EQ(truncate_new(of, 201), values{});
    EXPECT_EQ(of.last()->value, "200");
    EXPECT_EQ(truncate_new(of, 200), values{"200"});
    EXPECT_EQ(of.last()->value, "100");
    EXPECT_EQ(truncate_new(of, 101), values{});
    EXPECT_EQ(of.last()->value, "100");
    EXPECT_EQ(truncate_new(of, 100), values{"100"});
    EXPECT_EQ(of.last(), nullptr);
}

TEST(LogHistoryTest, TheOldValueInForceAtTheStartStays) {
    history of;
    add(of, 100, "100");
    add(of, 200, "200");
    EXPECT_EQ(truncate_old(of, 99), values{});
    EXPECT_EQ(at(of, 99), std::nullopt);
    EXPECT_EQ(at(of, 100), "100");
    EXPECT_EQ(truncate_old(of, 100), values{});
    EXPECT_EQ(truncate_old(of, 101), values{});
    EXPECT_EQ(at(of, 100), "100");
    EXPECT_EQ(truncate_old(of, 200), values{"100"});
    EXPECT_EQ(at(of, 199), std::nullopt);
    EXPECT_EQ(at(of, 200), "200");
    EXPECT_EQ(truncate_old(of, 300), values{});
    EXPECT_EQ(at(of, 300), "200");
}

TEST(LogHistoryTest, OldValuesAreDroppedAFewAtATime) {
    history of;
    for (std::uint64_t index = 1; index != 11; ++index)
        add(of, index, std::to_string(index));
    values gone;
    EXPECT_FALSE(of.truncate_old(log_index{8}, 3, dropped{gone}));
    EXPECT_EQ(gone, (values{"1", "2", "3"}));
    EXPECT_FALSE(of.truncate_old(log_index{8}, 3, dropped{gone}));
    EXPECT_TRUE(of.truncate_old(log_index{8}, 3, dropped{gone}));
    EXPECT_EQ(gone.size(), 7U);
    EXPECT_EQ(at(of, 8), "8");
    EXPECT_FALSE(of.drop_before(log_index{10}, 1, dropped{gone}));
    EXPECT_TRUE(of.drop_before(log_index{10}, 1, dropped{gone}));
    EXPECT_TRUE(of.drop_before(log_index{11}, 1, dropped{gone}));
    EXPECT_TRUE(of.empty());
    EXPECT_TRUE(of.drop_before(log_index{11}, 0, dropped{gone}));
}

// Appends, overwrites and truncations at random, against an ordered map.
TEST(LogHistoryTest, HoldsWhatAMapHolds) {
    std::uint64_t state = 7;
    const auto draw = [&state](std::uint64_t below) {
        state = state * 6364136223846793005U + 1442695040888963407U;
        return (state >> 33U) % below;
    };
    history of;
    std::map<std::uint64_t, std::string> model;
    for (int step = 0; step != 3000; ++step) {
        const auto low = model.empty() ? 1 : model.begin()->first;
        const auto high = model.empty() ? 1 : model.rbegin()->first;
        const auto index = low + draw(high - low + 4);
        switch (draw(4)) {
        case 0:
            truncate_new(of, index);
            model.erase(model.lower_bound(index), model.end());
            break;
        case 1:
            if (draw(4) != 0) break;
            truncate_old(of, index);
            while (model.size() > 1 && std::next(model.begin())->first <= index)
                model.erase(model.begin());
            break;
        default: {
            const auto from = high + 1 + draw(3);
            const auto value = std::to_string(draw(1000));
            add(of, from, value);
            model.emplace(from, value);
        }
        }
        ASSERT_EQ(of.size(), model.size());
        for (auto probe = low; probe != high + 6; ++probe) {
            const auto after = model.upper_bound(probe);
            const auto expected = after == model.begin()
                                    ? std::nullopt
                                    : std::optional{std::prev(after)->second};
            ASSERT_EQ(at(of, probe), expected) << probe;
            const auto* held = of.after(log_index{probe});
            ASSERT_EQ(held != nullptr, after != model.end());
            if (held) {
                ASSERT_EQ(held->from.value(), after->first);
            }
        }
    }
}

// The files that batches take when each is placed alone, one after another:
// what the writer's own packing never passes.
std::uint32_t files_taken(
  std::uint64_t position,
  const std::vector<std::uint64_t>& sizes,
  std::uint64_t end,
  std::uint64_t begun) {
    std::uint32_t files = 0;
    for (const auto size : sizes) {
        if (position + size + 1 > end) {
            ++files;
            position = begun;
        }
        position += size;
    }
    return files;
}
TEST(JournalRoomTest, CountsTheFilesThatAWriterMayTake) {
    constexpr std::uint64_t unit = 4096;
    std::uint64_t state = 11;
    const auto draw = [&state](std::uint64_t below) {
        state = state * 6364136223846793005U + 1442695040888963407U;
        return (state >> 33U) % below;
    };
    for (int round = 0; round != 2000; ++round) {
        const auto cohort = 1 + draw(8);
        const auto end = 2 * cohort + 4 + draw(20);
        const auto begun = 1 + draw(2);
        const auto start = begun + draw(end - begun);
        journal_room room{
          unit, start * unit, end * unit, {begun * unit, end * unit}};
        std::vector<std::uint64_t> sizes, bytes;
        for (auto count = draw(20); count != 0; --count) {
            sizes.push_back(1 + draw(cohort));
            bytes.push_back(sizes.back() * unit - draw(unit));
        }
        for (const auto size : bytes)
            room.place(size);
        ASSERT_EQ(room.files(), files_taken(start, sizes, end, begun));

        // A writer that puts whole batches together, as many as fit a write and
        // the file, and leaves the file when the next one does not.
        std::uint64_t position = start;
        std::uint32_t files = 0;
        for (std::size_t at = 0; at != bytes.size();) {
            if (position + (bytes[at] + unit - 1) / unit + 1 > end) {
                ++files;
                position = begun;
            }
            std::uint64_t held = 0;
            const auto most = std::min(cohort, end - 1 - position) * unit;
            while (at != bytes.size()
                   && (held + bytes[at] + unit - 1) / unit * unit <= most)
                held += bytes[at++];
            ASSERT_NE(held, 0U);
            position += (held + unit - 1) / unit;
        }
        ASSERT_LE(files, room.files());
        if (files == room.files()) {
            ASSERT_LE(position * unit, room.position());
        }
    }
}
TEST(JournalRoomTest, KeepsABlockForTheSeal) {
    const journal_room room{4096, 32'768, 40'960, {4096, 40'960}};
    EXPECT_EQ(room.left(), 4096U);
    EXPECT_TRUE(room.fits(4096));
    EXPECT_FALSE(room.fits(4097));
    EXPECT_EQ((journal_room{4096, 36'864, 40'960, {4096, 40'960}}).left(), 0U);
    EXPECT_EQ((journal_room{4096, 40'960, 40'960, {4096, 40'960}}).left(), 0U);
}
} // namespace
} // namespace kwaque::raft
