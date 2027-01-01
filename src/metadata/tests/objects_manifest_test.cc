#include "src/base/units.h"
#include "src/bytes/allocation_profile.h"
#include "src/codec/digest.h"
#include "src/codec/wire.h"
#include "src/metadata/objects_manifest.h"
#include "src/metadata/tests/group_fixture.h"
#include "src/model/epoch.h"
#include "src/model/identity.h"
#include "src/model/position.h"
#include "src/model/served_time.h"
#include "src/model/topic_policy.h"
#include "src/runtime/time.h"

#include <seastar/core/memory.hh>

#include <gtest/gtest.h>

#include <algorithm>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <optional>
#include <span>
#include <string>
#include <utility>
#include <vector>

namespace kwaque::metadata {
namespace {
using testing::draws;
using testing::identity;

model::segment_generation generation(std::uint64_t value) {
    return model::segment_generation::make(value).value();
}
model::range_logical_end offset(std::uint64_t value) {
    return model::range_logical_end{value};
}
segment_facts facts(std::uint64_t records, std::uint64_t bytes) {
    return {
      .records = records,
      .data = byte_count{bytes},
      .content = codec::segment_content_digest{{1, 2, 3}},
      .first_append = runtime::wall_time{5},
      .max_append = runtime::wall_time{7},
      .max_record = runtime::wall_time{-1}};
}

// The list as a plain vector says it.
struct plain final {
    std::vector<closed_segment> rows;
    std::uint64_t next{1}, clock{0};
    draws ids{41};

    closed_segment drawn(std::uint64_t span, std::uint64_t skipped = 0) {
        next += skipped;
        const auto begin = rows.empty() ? last_end : rows.back().end;
        return {
          .segment = identity<model::segment_id>(ids),
          .generation = generation(next++),
          .begin = begin,
          .end = offset(begin.value() + span),
          .ended_at = model::served_time{++clock},
          .facts = {},
          .reasons = end_reasons{end_reason::size}};
    }
    [[nodiscard]] std::uint64_t readable_from(std::size_t at) const {
        std::uint64_t sum = 0;
        for (; at < rows.size(); ++at)
            if (rows[at].state == closed_state::sealed)
                sum += rows[at].facts.data.value();
        return sum;
    }
    model::range_logical_end last_end;
};

// Every row, sum, place and window of the two, or at a few places of a long
// one.
void expect_same(const manifest& of, const plain& other, draws& from) {
    ASSERT_EQ(of.size(), other.rows.size());
    const auto look = [&](std::uint32_t at) {
        const auto& row = other.rows[at];
        ASSERT_EQ(of[at], row);
        ASSERT_EQ(of.readable_from(at), other.readable_from(at)) << at;
        ASSERT_EQ(of.ended_by(row.end), at + 1);
        ASSERT_EQ(of.ended_by(row.begin), at);
        ASSERT_EQ(of.place_of(row.generation), at);
        ASSERT_EQ(of.find(row.generation), &of[at]);
        if (
          at == 0
          || other.rows[at - 1].generation.value() + 1
               != row.generation.value())
            if (row.generation.value() != 1)
                ASSERT_FALSE(
                  of.place_of(generation(row.generation.value() - 1)));
    };
    if (of.size() <= 48)
        for (std::uint32_t at = 0; at != of.size(); ++at)
            look(at);
    else
        for (int i = 0; i != 8; ++i)
            look(static_cast<std::uint32_t>(from.below(of.size())));
    ASSERT_EQ(of.readable_from(of.size()), 0U);
    ASSERT_FALSE(of.find(generation(other.next)));
    if (of.empty()) return;
    const auto at = from.below(of.size());
    const auto most = static_cast<std::uint32_t>(1 + from.below(64));
    const auto rows = of.window(offset(other.rows[at].end.value() - 1), most);
    ASSERT_EQ(rows.size(), std::min<std::size_t>(most, of.size() - at));
    for (std::size_t i = 0; i != rows.size(); ++i)
        ASSERT_EQ(rows[i], other.rows[at + i]);
    ASSERT_TRUE(of.window(other.rows.back().end, 64).empty());
    // What must be left to read, by a sum over all that could go.
    const auto readable = 1 + from.below(other.readable_from(0) + 2);
    std::uint64_t after = 0;
    std::uint32_t going = 0;
    for (auto i = of.size(); i-- != 0 && going == 0;) {
        const auto& row = other.rows[i];
        if (row.state == closed_state::sealed) after += row.facts.data.value();
        if (after >= readable) going = i;
    }
    ASSERT_EQ(of.before_last(readable), going);
}

// Segments that end, are sealed in any order or never, fail, are lost and are
// let go of, in lists of every length, with copies that stand still meanwhile.
TEST(ManifestTest, IsAListOfRows) {
    const bool full = std::getenv("KWAQUE_FULL_SWEEPS") != nullptr;
    std::uint64_t dropped = 0, most = 0;
    for (std::uint64_t seed = 1; seed != (full ? 400U : 40U); ++seed) {
        draws from{seed};
        manifest of;
        plain other;
        std::optional<std::pair<manifest, plain>> copy;
        const auto wanted = std::uint64_t{1} << from.below(11);
        for (int step = 0; step != 2'500; ++step) {
            SCOPED_TRACE(
              "seed " + std::to_string(seed) + ", step "
              + std::to_string(step));
            const auto what = from.below(20);
            const auto size = other.rows.size();
            if (what < 8 || size == 0) {
                const auto row = other.drawn(
                  1 + from.below(9), from.below(5) == 0 ? 1 : 0);
                of.close(row);
                other.rows.push_back(row);
            } else if (what < 13) {
                // Mostly one of the last.
                const auto at = static_cast<std::uint32_t>(
                  from.below(4) == 0
                    ? from.below(size)
                    : size - 1 - from.below(std::min<std::uint64_t>(size, 3)));
                auto& row = other.rows[at];
                if (row.state != closed_state::closing) continue;
                row.facts = facts(1, 1 + from.below(100));
                row.state = closed_state::sealed;
                of.complete(at, row.facts);
            } else if (what == 13) {
                auto& row = other.rows.back();
                if (row.state != closed_state::closing) continue;
                const auto end = offset(
                  row.begin.value()
                  + from.below(row.end.value() - row.begin.value() + 1));
                const model::served_time at{++other.clock};
                of.shorten(end, end_reason::failed, at);
                if (end == row.begin) {
                    ++dropped;
                    other.last_end = end;
                    other.rows.pop_back();
                } else {
                    row.end = end;
                    row.ended_at = at;
                    row.reasons.add(end_reason::failed);
                }
            } else if (what == 14) {
                const auto at = static_cast<std::uint32_t>(from.below(size));
                of.lose(at);
                other.rows[at].state = closed_state::lost;
            } else if (what < 17) {
                if (size < wanted) continue;
                const auto count = 1 + from.below(size - wanted + 1);
                of.release(static_cast<std::uint32_t>(count));
                if (count == size) other.last_end = other.rows.back().end;
                other.rows.erase(
                  other.rows.begin(),
                  other.rows.begin() + static_cast<std::ptrdiff_t>(count));
            } else if (what == 17) {
                copy.emplace(of.shared(), other);
            } else if (copy) {
                expect_same(copy->first, copy->second, from);
                copy.reset();
            }
            most = std::max<std::uint64_t>(most, other.rows.size());
            expect_same(of, other, from);
            if (::testing::Test::HasFatalFailure()) return;
        }
        if (copy) expect_same(copy->first, copy->second, from);
        of.release(of.size());
        EXPECT_EQ(of, manifest{});
    }
    EXPECT_GT(dropped, 40U);
    EXPECT_GT(most, 512U);
}

// The longest that there is, filled and let go of in one piece after another.
TEST(ManifestTest, TheLongestListIsSearchedAndLetGo) {
    manifest of;
    plain other;
    draws from{3};
    for (std::uint32_t i = 0; i != range_segments_max - 1; ++i) {
        auto row = other.drawn(1 + i % 3);
        of.close(row);
        if (i % 7 != 0) {
            row.facts = facts(1, 1 + i % 11);
            row.state = closed_state::sealed;
            of.complete(i, row.facts);
        }
        other.rows.push_back(row);
    }
    expect_same(of, other, from);
    const auto copy = of.shared();
    std::uint32_t gone = 0;
    while (of.size() != 0) {
        const auto count = static_cast<std::uint32_t>(
          1 + from.below(std::min<std::uint64_t>(of.size(), 5'000)));
        of.release(count);
        gone += count;
        if (of.size() == 0) break;
        ASSERT_EQ(of[0], other.rows[gone]);
        ASSERT_EQ(of.readable_from(0), other.readable_from(gone));
        ASSERT_EQ(of.back(), other.rows.back());
    }
    EXPECT_EQ(copy.size(), range_segments_max - 1);
    EXPECT_EQ(copy[0], other.rows[0]);
    EXPECT_EQ(copy.back(), other.rows.back());
}

// What one of `count` takes of the allocator's pages, all of them held at once
// so that those that are filled in part weigh little.
template<typename Make>
std::uint64_t taken_by_each(std::size_t count, const Make& make) {
    std::vector<manifest> held;
    held.reserve(count);
    const auto before = seastar::memory::stats().allocated_memory();
    for (std::size_t i = 0; i != count; ++i)
        held.push_back(make());
    return (seastar::memory::stats().allocated_memory() - before)
           / std::max<std::size_t>(count, 1);
}

// A range that never stops closes as many as it lets go of. Its list takes what
// a new one of as many rows would be charged, however long it goes on.
TEST(ManifestTest, SteadyChurnTakesNoMore) {
    for (const std::uint32_t kept :
         {1U, 2U, 5U, 31U, 32U, 33U, 63U, 64U, 65U, 179U, 1'920U}) {
        SCOPED_TRACE(kept);
        manifest of;
        plain other;
        for (std::uint32_t i = 0; i != kept; ++i)
            of.close(other.drawn(1));
        const auto rounds = kept == 1'920 ? 1'000'000 : 5'000;
        for (int i = 0; i != rounds; ++i) {
            other.last_end = of.back().end;
            of.close(other.drawn(1));
            of.release(1);
            if (i % 997 == 0)
                ASSERT_LE(of.unshared_bytes(), manifest::charge(kept)) << i;
        }
        ASSERT_EQ(of.size(), kept);
        ASSERT_LE(of.unshared_bytes(), manifest::charge(kept));
    }
}

// The first piece doubles until it is whole, and then there are more of them.
TEST(ManifestTest, TheFirstPieceDoubles) {
    manifest of;
    plain other;
    EXPECT_EQ(of.unshared_bytes(), byte_count{});
    std::uint64_t before = 0;
    std::vector<std::uint32_t> grew;
    for (std::uint32_t rows = 1; rows != 200; ++rows) {
        if (rows != 1) other.last_end = of.back().end;
        of.close(other.drawn(1));
        const auto now = of.unshared_bytes().value()
                         - manifest::spine_charge(rows).value();
        if (now != before) grew.push_back(rows);
        before = now;
    }
    std::vector<std::uint32_t> doubled{1, 5, 9, 17, 33, 65, 129, 193};
    // With what the other allocator puts beside it, a piece of four rows takes
    // as much as one of eight.
    if (!bytes::native_charge_profile) std::erase(doubled, 5U);
    EXPECT_EQ(grew, doubled);
}

// Never more than it is charged, by what it says and by what the allocator
// gave out, whatever was done to it.
TEST(ManifestTest, TakesNoMoreThanItIsCharged) {
    draws from{11};
    manifest of;
    plain other;
    for (int step = 0; step != 60'000; ++step) {
        const auto size = of.size();
        const auto aim = std::uint32_t{1} << (step / 5'000);
        if (size == 0 || (size < aim && from.below(3) != 0)) {
            if (size != 0) other.last_end = of.back().end;
            of.close(other.drawn(2));
        } else if (
          from.below(2) == 0 && of.back().state == closed_state::closing)
            of.shorten(
              from.below(3) != 0 ? of.back().begin
                                 : offset(of.back().begin.value() + 1),
              end_reason::failed,
              model::served_time{++other.clock});
        else
            of.release(
              static_cast<std::uint32_t>(
                1 + from.below(std::min(size, 1 + size / 8))));
        ASSERT_LE(of.unshared_bytes(), manifest::charge(of.size()))
          << step << " of " << of.size();
    }
    for (std::uint32_t rows = 0; rows != 1'000; ++rows)
        ASSERT_LE(manifest::charge(rows), manifest::charge(rows + 1)) << rows;
    if (!bytes::native_charge_profile) return;
    for (const std::uint32_t rows :
         {1U, 3U, 4U, 5U, 16U, 17U, 33U, 100U, 1'000U, 9'000U}) {
        const auto charged = manifest::charge(rows).value();
        const auto taken = taken_by_each((16U << 20U) / charged, [rows] {
            manifest made;
            plain drawn;
            for (std::uint32_t i = 0; i != rows; ++i) {
                if (i != 0) drawn.last_end = made.back().end;
                made.close(drawn.drawn(1));
            }
            return made;
        });
        // A new one is as full as one gets.
        EXPECT_LE(taken, charged + charged / 50) << rows;
        EXPECT_GE(taken, charged / 5) << rows;
    }
}

// The same where the last row of a piece goes, wherever the first one lies, and
// of what lists the pieces of a long list that was let go of.
TEST(ManifestTest, WhatIsEmptyIsGivenBack) {
    draws from{5};
    for (std::uint32_t first = 0; first != manifest::piece_rows; ++first)
        for (const std::uint32_t kept : {33U, 64U, 65U, 128U, 129U}) {
            manifest of;
            plain other;
            for (std::uint32_t i = 0; i != first + kept + 1; ++i) {
                if (i != 0) other.last_end = of.back().end;
                of.close(other.drawn(1));
            }
            of.release(first);
            of.shorten(
              of.back().begin, end_reason::failed, model::served_time{1'000});
            ASSERT_EQ(of.size(), kept);
            ASSERT_LE(of.unshared_bytes(), manifest::charge(kept))
              << first << ' ' << kept;
        }
    manifest whole;
    plain other;
    for (std::uint32_t i = 0; i != 60'000; ++i) {
        if (i != 0) other.last_end = whole.back().end;
        whole.close(other.drawn(1));
    }
    if (!bytes::native_charge_profile) return;
    // Those of the whole one, of which the last piece has 32: moved together,
    // in that piece as they lie, and in more than one.
    for (const std::uint32_t kept : {3U, 17U, 26U, 32U, 100U}) {
        const auto taken = taken_by_each(1'000, [&] {
            auto few = whole.shared();
            few.release(whole.size() - kept);
            return few;
        });
        const auto moved = kept == 3 ? manifest::charge(kept).value() : 0;
        EXPECT_LE(taken, moved + 2 * manifest::spine_charge(100).value())
          << kept;
    }
}

// A copy has no rows of its own until one of the two is written to, and then
// one piece of them. What lets go of rows, or raises the start, writes none.
TEST(ManifestTest, ACopyTakesOnePieceForEachThatIsWritten) {
    manifest of;
    plain other;
    for (std::uint32_t i = 0; i != 10 * manifest::piece_rows; ++i) {
        if (i != 0) other.last_end = of.back().end;
        of.close(other.drawn(1));
    }
    const auto spine = manifest::spine_charge(of.size()).value();
    const auto piece = manifest::piece_charge().value();
    const auto pieces = [&](const manifest& one) {
        return (one.unshared_bytes().value() - spine) / piece;
    };
    EXPECT_EQ(pieces(of), 10U);
    // Any other copy has all of its own.
    EXPECT_EQ(pieces(manifest{of}), 10U);
    EXPECT_EQ(manifest{of}, of);
    EXPECT_EQ(pieces(of), 10U);
    const auto copy = of.shared();
    EXPECT_EQ(pieces(copy), 0U);
    EXPECT_EQ(pieces(of), 0U);
    of.complete(70, facts(1, 9));
    EXPECT_EQ(pieces(copy), 1U);
    of.complete(71, facts(1, 9));
    of.lose(72);
    EXPECT_EQ(pieces(copy), 1U);
    of.release(3 * manifest::piece_rows + 5);
    EXPECT_EQ(pieces(copy), 3U);
    // The one that is full is not written to, nor is one that only its row is
    // put into.
    other.last_end = of.back().end;
    of.close(other.drawn(1));
    EXPECT_EQ(pieces(copy), 3U);
    EXPECT_EQ(copy[70].state, closed_state::closing);
    EXPECT_EQ(copy.size(), 10 * manifest::piece_rows);
    EXPECT_EQ(copy.readable_from(0), 0U);
}

// By the rules one after another, over lists with rows that never seal and
// rows that are lost.
TEST(ManifestTest, WhatMayGoIsWhatThePolicyAllows) {
    std::uint64_t by_time = 0, by_bytes = 0, both = 0, none = 0;
    for (std::uint64_t seed = 1; seed != 10'000; ++seed) {
        draws from{seed};
        manifest of;
        std::vector<closed_segment> rows;
        plain other;
        constexpr std::uint64_t minute = 60'000'000'000;
        const auto size = from.below(90);
        for (std::uint64_t i = 0; i != size; ++i) {
            other.clock += from.below(5) * minute;
            if (i != 0) other.last_end = rows.back().end;
            auto row = other.drawn(1);
            if (const auto drawn = from.below(8); drawn != 0) {
                row.facts = facts(1, 1 + from.below(3) * 1'048'576);
                row.state = drawn == 1 ? closed_state::lost
                                       : closed_state::sealed;
            }
            of.close(row);
            rows.push_back(row);
        }
        auto values = model::standard_topic_policy;
        const auto window = (1 + from.below(30)) * minute;
        values.assign(model::policy_field::retry_window, window);
        values.assign(model::policy_field::segment_lifetime, minute);
        values.assign(model::policy_field::segment_bytes, 1'048'576);
        const bool timed = from.below(3) != 0, sized = from.below(3) != 0;
        const auto kept_for = window + from.below(60) * minute;
        const auto kept = (1 + from.below(from.below(2) == 0 ? 6 : 60))
                          * 1'048'576;
        values.assign(
          model::policy_field::retention_time,
          timed ? kept_for : model::unlimited_time.nanoseconds());
        values.assign(
          model::policy_field::retention_bytes,
          sized ? kept : model::unlimited_bytes.value());
        const auto policy = model::topic_policy::make(values);
        ASSERT_TRUE(policy);
        const auto now = other.clock + from.below(60) * minute;
        const auto fixed = static_cast<std::uint32_t>(
          size - (size != 0 && from.below(3) == 0 ? 1 : 0));

        // As many, one after another, as each may go.
        std::uint32_t going = 0;
        std::uint32_t timely = 0, large = 0;
        for (std::uint32_t i = 0; i != fixed; ++i) {
            const auto age = now - rows[i].ended_at.nanoseconds();
            std::uint64_t after = 0;
            for (std::size_t j = i + 1; j < rows.size(); ++j)
                if (rows[j].state == closed_state::sealed)
                    after += rows[j].facts.data.value();
            const bool old = timed && age > kept_for;
            const bool much = sized && after >= kept;
            if (age < window || (!old && !much)) break;
            going = i + 1;
            if (old) timely = i + 1;
            if (much) large = i + 1;
        }
        const auto told = allowed_by(
          *policy, of, fixed, model::served_time{now});
        ASSERT_EQ(told.segments(), going) << "seed " << seed;
        ASSERT_EQ(told.by_time, timely) << "seed " << seed;
        ASSERT_EQ(told.by_bytes, large) << "seed " << seed;
        ++(
          going == 0                  ? none
          : timely != 0 && large != 0 ? both
          : timely != 0               ? by_time
                                      : by_bytes);
    }
    for (const auto met : {by_time, by_bytes, both, none})
        EXPECT_GT(met, 100U);
}

TEST(ManifestTest, ARowThatDoesNotHoldIsRefused) {
    plain other;
    auto sound = other.drawn(100);
    sound.facts = facts(100, 1'000);
    sound.state = closed_state::sealed;
    const auto wire = [](const closed_segment& of) {
        std::string raw(closed_segment_bytes.value(), '?');
        codec::wire_writer out{std::span<char>{raw}};
        write(out, of);
        EXPECT_EQ(out.size(), raw.size());
        return raw;
    };
    const auto read = [](const std::string& raw) {
        return read_closed_segment(
          std::span<const char, closed_segment_bytes.value()>{raw});
    };
    EXPECT_EQ(read(wire(sound)).value(), sound);
    const auto refuses = [&](auto change) {
        auto of = sound;
        change(of);
        EXPECT_FALSE(is_valid(of));
        EXPECT_FALSE(read(wire(of)));
    };
    refuses([](auto& of) { of.segment = {}; });
    refuses([](auto& of) { of.generation = {}; });
    refuses([](auto& of) { of.end = of.begin; });
    refuses([](auto& of) { of.ended_at = {}; });
    refuses([](auto& of) { of.reasons = {}; });
    refuses([](auto& of) { of.facts.records = 101; });
    refuses([](auto& of) { of.facts.records = 0; });
    refuses([](auto& of) { of.facts.data = {}; });
    refuses([](auto& of) {
        of.facts.data = byte_count{segment_data_max.value() + 1};
    });
    refuses([](auto& of) { of.facts.first_append = runtime::wall_time{8}; });
    refuses([](auto& of) { of.facts = {}; });
    refuses([](auto& of) { of.state = closed_state::closing; });
    refuses([](auto& of) { of.state = static_cast<closed_state>(0); });
    refuses([](auto& of) { of.state = static_cast<closed_state>(4); });
    for (const bool sealed : {false, true}) {
        auto lost = sound;
        lost.state = closed_state::lost;
        if (!sealed) lost.facts = {};
        EXPECT_EQ(read(wire(lost)).value(), lost);
    }
    for (const std::size_t zero : {64U, 79U, 123U, 127U}) {
        auto raw = wire(sound);
        raw[zero] = 1;
        EXPECT_FALSE(read(raw)) << zero;
    }
}

} // namespace
} // namespace kwaque::metadata
