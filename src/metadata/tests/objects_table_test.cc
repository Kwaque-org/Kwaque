#include "src/base/units.h"
#include "src/bytes/allocation_profile.h"
#include "src/metadata/objects_table.h"
#include "src/model/metadata_group.h"

#include <seastar/core/memory.hh>

#include <absl/container/btree_map.h>
#include <gtest/gtest.h>

#include <algorithm>
#include <array>
#include <cinttypes>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <functional>
#include <map>
#include <memory>
#include <optional>
#include <string>
#include <utility>
#include <vector>

namespace kwaque::metadata {
namespace {
using model::log_index;

// An object of a stated size with something of its own beside it.
struct thing final {
    std::string text;
    bool operator==(const thing&) const = default;
};
byte_count encoded_bytes(const thing& of) noexcept {
    return byte_count{8 + of.text.size()};
}
byte_count allocated_bytes(const thing& of) noexcept {
    return bytes::charge(byte_count{of.text.size() + 1});
}
using key = std::pair<std::uint64_t, std::uint64_t>;
using table = object_table<key, thing, std::less<key>>;
using contents = std::vector<std::pair<std::uint64_t, std::string>>;

constexpr key at(std::uint64_t number) { return {number, 0}; }

contents now(const table& of) {
    contents found;
    of.each(std::nullopt, [&](const key& name, const thing& value) {
        found.emplace_back(name.first, value.text);
        return true;
    });
    return found;
}
contents walked(const table& of, std::optional<key> after = std::nullopt) {
    contents found;
    of.each_walked(after, [&](const key& name, const thing& value) {
        found.emplace_back(name.first, value.text);
        return true;
    });
    return found;
}
void write(table& in, std::uint64_t name, std::string text, std::uint64_t by) {
    const auto change = [&](thing& of) { of.text = text; };
    if (!in.change(at(name), log_index{by}, change))
        EXPECT_TRUE(in.insert(at(name), thing{std::move(text)}, log_index{by}));
}
// What a table with no walk says that it takes, counted again.
table_bytes counted(const table& of) {
    table_bytes sum{.held = of.size() == 0 ? 0 : table::nodes().value()};
    of.each(std::nullopt, [&](const key&, const thing& value) {
        sum.encoded += encoded_bytes(value).value();
        sum.held += table::charge(value).value();
        return true;
    });
    return sum;
}

class draws final {
public:
    explicit draws(std::uint64_t seed) noexcept
      : at_(seed) {}
    std::uint64_t below(std::uint64_t end) noexcept {
        at_ += 0x9E3779B97F4A7C15;
        auto x = at_;
        x = (x ^ (x >> 30U)) * 0xBF58476D1CE4E5B9;
        x = (x ^ (x >> 27U)) * 0x94D049BB133111EB;
        return (x ^ (x >> 31U)) % end;
    }

private:
    std::uint64_t at_;
};

TEST(ObjectTableTest, AddsChangesAndRemoves) {
    table one;
    EXPECT_TRUE(one.insert(at(1), {"1B"}, log_index{1}));
    one.begin_walk(log_index{1});
    EXPECT_TRUE(
      one.change(at(1), log_index{2}, [](thing& of) { of.text = "1A"; }));
    EXPECT_EQ(one.find(at(1))->text, "1A");
    EXPECT_EQ(walked(one), (contents{{1, "1B"}}));
    EXPECT_TRUE(one.insert(at(2), {"2A"}, log_index{3}));
    EXPECT_TRUE(one.insert(at(3), {"3A"}, log_index{4}));
    EXPECT_EQ(one.size(), 3U);
    EXPECT_EQ(one.walk_size(), 1U);
    EXPECT_EQ(walked(one), (contents{{1, "1B"}}));
    one.end_walk();

    one.begin_walk(log_index{4});
    for (const auto name : {1, 2, 3})
        EXPECT_TRUE(one.erase(at(static_cast<std::uint64_t>(name))));
    EXPECT_EQ(one.size(), 0U);
    EXPECT_EQ(one.walk_size(), 3U);
    EXPECT_EQ(walked(one), (contents{{1, "1A"}, {2, "2A"}, {3, "3A"}}));
    one.end_walk();
    EXPECT_EQ(one.size(), 0U);
    EXPECT_EQ(one.bytes(), table_bytes{});
}

TEST(ObjectTableTest, WalksAreOverWhatWasThere) {
    table one;
    EXPECT_TRUE(one.insert(at(1), {"1B"}, log_index{1}));
    EXPECT_FALSE(one.insert(at(1), {"1A"}, log_index{2}));
    EXPECT_TRUE(one.insert(at(2), {"2A"}, log_index{2}));
    EXPECT_TRUE(one.insert(at(3), {"3A"}, log_index{3}));
    one.begin_walk(log_index{3});
    const contents then{{1, "1B"}, {2, "2A"}, {3, "3A"}};
    EXPECT_EQ(walked(one), then);
    EXPECT_TRUE(one.erase(at(1)));
    EXPECT_EQ(walked(one), then);
    EXPECT_FALSE(one.erase(at(1)));
    EXPECT_FALSE(one.change(at(1), log_index{4}, [](thing&) {}));
    EXPECT_EQ(now(one), (contents{{2, "2A"}, {3, "3A"}}));
    EXPECT_TRUE(one.erase(at(2)));
    EXPECT_TRUE(one.erase(at(3)));
    EXPECT_EQ(walked(one), then);
    EXPECT_EQ(walked(one, at(1)), (contents{{2, "2A"}, {3, "3A"}}));
}

TEST(ObjectTableTest, AWalkPassesOverWhatIsAddedMeanwhile) {
    table one;
    EXPECT_TRUE(one.insert(at(5), {"5"}, log_index{1}));
    one.begin_walk(log_index{1});
    for (std::uint64_t name = 0; name != 200; ++name)
        if (name != 5)
            EXPECT_TRUE(one.insert(at(name), {"new"}, log_index{2 + name}));
    EXPECT_EQ(walked(one), (contents{{5, "5"}}));
    EXPECT_EQ(one.size(), 200U);
}

TEST(ObjectTableTest, WalksWhileOthersEraseAndReplace) {
    table one;
    for (const auto& [name, text] :
         {std::pair{1U, "1A"}, std::pair{2U, "2A"}, std::pair{3U, "3A"}})
        EXPECT_TRUE(one.insert(at(name), {text}, log_index{name}));
    EXPECT_TRUE(one.erase(at(1)));
    EXPECT_TRUE(one.insert(at(1), {"1B"}, log_index{5}));
    one.begin_walk(log_index{5});
    contents seen;
    std::optional<key> last;
    const auto step = [&] {
        one.each_walked(last, [&](const key& name, const thing& value) {
            seen.emplace_back(name.first, value.text);
            last = name;
            return false;
        });
        one.pass(*last);
    };
    step();
    EXPECT_TRUE(one.erase(at(2)));
    write(one, 3, "3B", 7);
    step();
    EXPECT_TRUE(one.erase(at(1)));
    EXPECT_TRUE(one.insert(at(2), {"2B"}, log_index{9}));
    step();
    EXPECT_EQ(seen, (contents{{1, "1B"}, {2, "2A"}, {3, "3A"}}));
    EXPECT_TRUE(walked(one, last).empty());
}

// The first of an object's changes ahead of the walk keeps what it was; nothing
// is kept behind the walk, nor of what is newer than it.
TEST(ObjectTableTest, IsKeptOnce) {
    table one;
    for (std::uint64_t name = 1; name != 5; ++name)
        EXPECT_TRUE(one.insert(at(name), {"old"}, log_index{name}));
    const auto still = one.bytes().held;
    const auto each = table::charge({"old"}).value();
    one.begin_walk(log_index{4});
    one.pass(at(2));
    write(one, 1, "new", 5);
    EXPECT_TRUE(one.erase(at(2)));
    EXPECT_EQ(one.bytes().held, still - each);
    // From here on some are kept, in a tree of their own.
    const auto beside = still + table::nodes().value();
    write(one, 3, "new", 7);
    EXPECT_EQ(one.bytes().held, beside);
    write(one, 3, "two", 8);
    EXPECT_EQ(one.bytes().held, beside);
    EXPECT_TRUE(one.insert(at(6), {"six"}, log_index{9}));
    write(one, 6, "SIX", 10);
    EXPECT_TRUE(one.erase(at(6)));
    EXPECT_EQ(one.bytes().held, beside);
    // What was erased and is there again is another object.
    EXPECT_TRUE(one.erase(at(4)));
    EXPECT_EQ(one.bytes().held, beside);
    EXPECT_TRUE(one.insert(at(4), {"now"}, log_index{11}));
    EXPECT_EQ(one.bytes().held, beside + each);
    EXPECT_EQ(walked(one, at(2)), (contents{{3, "old"}, {4, "old"}}));
    // By the key of the object itself, which goes with it.
    const key* third = nullptr;
    one.each_walked(at(2), [&](const key& name, const thing&) {
        third = &name;
        return false;
    });
    one.pass(*third);
    write(one, 3, "end", 12);
    EXPECT_EQ(one.bytes().held, beside);
    one.end_walk();
    EXPECT_EQ(one.bytes(), counted(one));
}

TEST(ObjectTableTest, AnObjectIsChargedForAllThatItTakes) {
    const thing small{"s"}, large{std::string(5'000, 'l')};
    const auto beside = [](const thing& of) {
        return table::charge(of).value() - allocated_bytes(of).value();
    };
    EXPECT_EQ(beside(small), beside(large));
    EXPECT_EQ(
      beside(small),
      bytes::charge(byte_count{sizeof(thing) + sizeof(log_index)}).value()
        + detail::table_place_charge<key>().value());
}

// The object that a walk is shown of one that was erased is the one that was
// there; of one that was changed it is a copy, and the object goes on.
TEST(ObjectTableTest, AWalkIsGivenWhatWasErasedItself) {
    table one;
    for (const auto name : {1U, 2U})
        ASSERT_TRUE(one.insert(at(name), {"was"}, log_index{name}));
    const auto* const erased = one.find(at(1));
    const auto* const changed = one.find(at(2));
    one.begin_walk(log_index{2});
    ASSERT_TRUE(one.erase(at(1)));
    write(one, 2, "is", 4);
    std::vector<const thing*> shown;
    one.each_walked(std::nullopt, [&](const key&, const thing& value) {
        shown.push_back(&value);
        return true;
    });
    ASSERT_EQ(shown.size(), 2U);
    EXPECT_EQ(shown[0], erased);
    EXPECT_NE(shown[1], changed);
    EXPECT_EQ(one.find(at(2)), changed);
}

TEST(ObjectTableDeathTest, AWalkIsAloneAndAfterEveryCommandBefore) {
    GTEST_FLAG_SET(death_test_style, "threadsafe");
    table one;
    ASSERT_TRUE(one.insert(at(1), {"one"}, log_index{5}));
    EXPECT_DEATH(one.begin_walk(log_index{4}), "KQ-METADATA-WALK ");
    one.begin_walk(log_index{5});
    EXPECT_DEATH(one.begin_walk(log_index{6}), "KQ-METADATA-WALK ");
    const auto changes = [&] {
        one.change(at(1), log_index{5}, [](thing&) {});
    };
    EXPECT_DEATH(changes(), "KQ-METADATA-WALK-ORDER");
    const auto inserts = [&] { one.insert(at(2), {"two"}, log_index{5}); };
    EXPECT_DEATH(inserts(), "KQ-METADATA-WALK-ORDER");
}

// Walks or none.
TEST(ObjectTableTest, AnObjectKeepsItsAddress) {
    table one;
    std::map<std::uint64_t, const thing*> places;
    draws random{11};
    for (std::uint64_t i = 1; i <= 10'000; ++i) {
        if (i % 1'000 == 500) one.begin_walk(log_index{i - 1});
        if (i % 1'000 == 0) one.end_walk();
        const auto name = random.below(3'000);
        if (const auto held = places.find(name); held == places.end()) {
            ASSERT_TRUE(
              one.insert(at(name), {std::to_string(i)}, log_index{i}));
            places.emplace(name, one.find(at(name)));
        } else if (random.below(3) == 0) {
            write(one, name, "changed", i);
            ASSERT_EQ(one.find(at(name)), held->second);
        } else {
            ASSERT_TRUE(one.erase(at(name)));
            places.erase(held);
        }
    }
    ASSERT_GT(places.size(), 100U);
    for (const auto& [name, place] : places)
        ASSERT_EQ(one.find(at(name)), place);
}

// Random commands and a walk that is opened, moved on and given up among them:
// the table is a map, the walk a copy of that map as it was, the sums a count
// of what is there, and no write adds more than its object is charged.
TEST(ObjectTableTest, IsAMapAndItsWalkACopy) {
    std::uint64_t walks = 0, kept = 0;
    for (std::uint64_t seed = 1; seed <= 20; ++seed) {
        draws random{seed};
        table one;
        std::map<std::uint64_t, std::string> model, then;
        std::optional<key> last;
        const auto keys = seed % 2 == 0 ? 12U : 400U;
        for (std::uint64_t index = 1; index != 2'000; ++index) {
            const auto name = random.below(keys);
            const auto before = one.bytes().held;
            const auto what = random.below(20);
            if (what < 9) {
                std::string text(random.below(90), 'x');
                text += std::to_string(index);
                write(one, name, text, index);
                ASSERT_LE(
                  one.bytes().held,
                  before + table::charge({text}).value()
                    + table::nodes().value());
                model.insert_or_assign(name, std::move(text));
            } else if (what < 14) {
                ASSERT_EQ(one.erase(at(name)), model.erase(name) == 1);
                ASSERT_LE(one.bytes().held, before + table::nodes().value());
            } else if (what < 15 && !one.walked()) {
                one.begin_walk(log_index{index});
                then = model;
                last.reset();
                ++walks;
            } else if (one.walked()) {
                contents page;
                const auto most = 1 + random.below(8);
                one.each_walked(last, [&](const key& at, const thing& value) {
                    page.emplace_back(at.first, value.text);
                    return page.size() != most;
                });
                auto expected = last ? then.upper_bound(last->first)
                                     : then.begin();
                for (const auto& [at, text] : page) {
                    ASSERT_NE(expected, then.end());
                    ASSERT_EQ(at, expected->first);
                    ASSERT_EQ(text, expected->second);
                    ++expected;
                }
                if (page.size() != most) ASSERT_EQ(expected, then.end());
                if (!page.empty()) {
                    last = at(page.back().first);
                    one.pass(*last);
                }
                if (page.empty() || random.below(60) == 0) one.end_walk();
            }
            ASSERT_EQ(one.size(), model.size());
            const auto live = counted(one);
            ASSERT_EQ(one.bytes().encoded, live.encoded);
            ASSERT_GE(one.bytes().held, live.held);
            kept += one.bytes().held != live.held ? 1U : 0U;
            if (!one.walked()) ASSERT_EQ(one.bytes().held, live.held);
        }
        contents all{model.begin(), model.end()};
        ASSERT_EQ(now(one), all);
    }
    EXPECT_GT(walks, 100U);
    EXPECT_GT(kept, 1'000U);
}

#if !defined(SEASTAR_DEFAULT_ALLOCATOR)
TEST(ObjectTableTest, AChangeAllocatesOnlyForAWalk) {
    table one;
    for (std::uint64_t name = 0; name != 100; ++name)
        ASSERT_TRUE(one.insert(at(name), {"same"}, log_index{1 + name}));
    const auto change = [&](std::uint64_t by) {
        const auto before = seastar::memory::stats().mallocs();
        one.change(at(50), log_index{by}, [](thing& of) { of.text[0] = 'S'; });
        return seastar::memory::stats().mallocs() - before;
    };
    EXPECT_EQ(change(200), 0U);
    one.begin_walk(log_index{200});
    EXPECT_GT(change(201), 0U);
    EXPECT_EQ(change(202), 0U);
    one.end_walk();
    one.begin_walk(log_index{202});
    one.pass(at(50));
    EXPECT_EQ(change(203), 0U);
}
#endif

// What the nodes of a tree are charged, by the sizes that it asks for.
std::uint64_t nodes_charged = 0;
template<typename T>
struct charging_allocator final {
    using value_type = T;
    charging_allocator() = default;
    template<typename U>
    explicit charging_allocator(const charging_allocator<U>&) noexcept {}
    T* allocate(std::size_t count) {
        nodes_charged += bytes::charge(byte_count{count * sizeof(T)}).value();
        return std::allocator<T>{}.allocate(count);
    }
    void deallocate(T* at, std::size_t count) noexcept {
        nodes_charged -= bytes::charge(byte_count{count * sizeof(T)}).value();
        std::allocator<T>{}.deallocate(at, count);
    }
    bool operator==(const charging_allocator&) const = default;
};

// Random keys, more and fewer of them in turn. The tree's nodes are charged no
// more than its places are, but for a leaf and an inner node where it is small.
template<std::size_t Words>
void hold_places_to_their_charge() {
    using name = std::array<std::uint64_t, Words>;
    using pointer = std::unique_ptr<int>;
    using tree = absl::btree_map<
      name,
      pointer,
      std::less<name>,
      charging_allocator<std::pair<const name, pointer>>>;
    constexpr auto place = detail::table_place_charge<name>().value();
    constexpr auto places = std::max<std::size_t>(
      240 / sizeof(std::pair<const name, pointer>), 4);
    constexpr auto leaf = 16 + places * sizeof(std::pair<const name, pointer>);
    const auto two_nodes = bytes::charge(byte_count{leaf}).value()
                           + bytes::charge(
                               byte_count{leaf + (places + 1) * sizeof(void*)})
                               .value();
    std::uint64_t most = 0;
    for (std::uint64_t seed = 0; seed != 12; ++seed) {
        ASSERT_EQ(nodes_charged, 0U);
        tree of;
        std::vector<name> held;
        draws random{seed * 100 + Words};
        const std::size_t enough = std::array{6U, 60U, 600U, 6'000U}[seed % 4];
        std::uint64_t grows = 5;
        for (std::uint64_t i = 0; i != 30'000; ++i) {
            if (i % 3'000 == 0)
                grows = std::array{3U, 4U, 5U, 6U, 9U}[random.below(5)];
            if (
              !held.empty()
              && (held.size() > 2 * enough || random.below(10) >= grows)) {
                std::swap(held[random.below(held.size())], held.back());
                of.erase(held.back());
                held.pop_back();
            } else {
                name next{};
                next[0] = random.below(UINT64_MAX);
                if (of.try_emplace(next).second) held.push_back(next);
            }
            ASSERT_LE(nodes_charged, of.size() * place + two_nodes)
              << of.size() << " of " << Words << " words";
            if (of.size() < 256) continue;
            ASSERT_LE(nodes_charged, of.size() * place)
              << of.size() << " of " << Words << " words";
            most = std::max(most, 100 * nodes_charged / (of.size() * place));
        }
    }
    std::printf(
      "%zu words a key: a place is charged %" PRIu64 " bytes and takes %" PRIu64
      " %% of it at the most\n",
      Words,
      place,
      most);
    EXPECT_GT(most, 50U);
}
TEST(ObjectTableTest, PlacesTakeNoMoreThanTheyAreCharged) {
    hold_places_to_their_charge<1>();
    hold_places_to_their_charge<2>();
    hold_places_to_their_charge<4>();
    hold_places_to_their_charge<9>();
}
} // namespace
} // namespace kwaque::metadata
