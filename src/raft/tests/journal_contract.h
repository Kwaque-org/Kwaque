#pragma once

#include "src/base/error.h"
#include "src/base/units.h"
#include "src/codec/cooperative.h"
#include "src/codec/limits.h"
#include "src/raft/tests/journal_harness.h"
#include "src/raft/tests/log_model.h"

#include <seastar/core/abort_source.hh>
#include <seastar/core/coroutine.hh>
#include <seastar/core/thread.hh>

#include <boost/test/unit_test.hpp>

#include <cstddef>
#include <cstdint>
#include <initializer_list>
#include <memory>
#include <optional>
#include <utility>
#include <vector>

// What a group's log answers after any sequence of changes, over the journal
// and a model of it together: whoever keeps a Raft log in the journal relies on
// this and nothing else.
namespace kwaque::raft::testing::journal_contract {

// One group of a journal and its model, changed as one.
template<typename Shard>
class twin final {
public:
    twin(Shard& shard, std::uint32_t number)
      : shard_(shard)
      , group(must(shard.log->group(vnode(number))))
      , model(vnode(number)) {}

    // The group's first write: its hard state in `term` and the entries.
    void create(
      std::uint64_t term,
      const std::vector<stated_entry>& entries,
      std::uint8_t replica = 7) {
        const hard_state state{
          log_term{term}, voter(replica), log_index{}, voter(replica).replica};
        staged_batch batch;
        batch.batch.put_hard_state(group, state);
        batch.append(group, log_index{1}, entries);
        must(shard_.write(batch));
        model.put(state);
        model.append(1, entries);
        check();
    }
    // A log of entries 1, 2, … in these terms, the first its configuration.
    void create_in(std::initializer_list<std::uint64_t> terms) {
        std::vector<stated_entry> entries;
        for (const auto term : terms)
            entries.push_back(
              entries.empty() ? configured(term, voters({7}))
                              : command(term, entries.size() + 1));
        create(10, entries);
    }
    void append(std::uint64_t first, const std::vector<stated_entry>& entries) {
        staged_batch batch;
        batch.append(group, log_index{first}, entries);
        must(shard_.write(batch));
        model.append(first, entries);
        check();
    }
    // Commands at `first` and on, in these terms.
    void
    append_in(std::uint64_t first, std::initializer_list<std::uint64_t> terms) {
        std::vector<stated_entry> entries;
        for (const auto term : terms)
            entries.push_back(command(term, ++seed_));
        append(first, entries);
    }
    void put(const hard_state& state) {
        staged_batch batch;
        batch.batch.put_hard_state(group, state);
        must(shard_.write(batch));
        model.put(state);
        check();
    }
    void mark(const snapshot_marker& marker) {
        staged_batch batch;
        batch.mark(group, marker);
        must(shard_.write(batch));
        model.mark(marker);
        check();
    }
    void snapshot(std::uint64_t index) { mark(model.taken(index)); }
    // The same, of files that a start can read.
    void snapshot_laid(std::uint64_t index) {
        mark(shard_.laid(model.taken(index), std::string(64, 's')));
    }
    // The whole log once more, which changes nothing that can be asked of it.
    void carry() {
        staged_batch batch;
        batch.carry(group, log_index{model.first()}, model.entries());
        must(shard_.write(batch));
        check();
    }
    void compact(std::uint64_t index) {
        staged_batch batch;
        batch.batch.compact(group, log_index{index});
        must(shard_.write(batch));
        model.compact(index);
        check();
    }
    // A change that the group does not take, and that changes nothing.
    template<typename Stage>
    void refused(Stage stage) {
        staged_batch batch;
        stage(batch);
        const auto taken = shard_.done(shard_.log->write(batch.batch));
        BOOST_REQUIRE(!taken.has_value());
        BOOST_CHECK(taken.error().code() == errc::invalid_argument);
        check();
    }
    void not_compacted(std::uint64_t index) {
        refused([&](staged_batch& batch) {
            batch.batch.compact(group, log_index{index});
        });
    }
    void not_marked(const snapshot_marker& marker) {
        refused([&](staged_batch& batch) { batch.mark(group, marker); });
    }
    void check() {
        const auto found = difference(shard_, group, model, reading_);
        BOOST_REQUIRE_MESSAGE(
          found.empty(), "the journal and its model differ in the " << found);
        if (!shard_.options.restarts) return;
        shard_.restart();
        rejoin();
        const auto after = difference(shard_, group, model, reading_);
        BOOST_REQUIRE_MESSAGE(after.empty(), "a restart changed the " << after);
    }
    // The group as the journal that runs now holds it.
    void rejoin() { group = must(shard_.log->group(group->id())); }
    // Whether check() reads the entries back too.
    void reading(bool entries) noexcept { reading_ = entries; }
    // Entries [first, end) with at most `most` bytes of data.
    journal_read
    read(std::uint64_t first, std::uint64_t end, std::uint64_t most = 1_MiB) {
        seastar::abort_source never;
        codec::cooperative_work work{codec::limits::defaults(), never};
        return must(shard_.done(shard_.log->entries(
          group,
          log_index{first},
          log_index{end},
          byte_count{most},
          *shard_.reads,
          work)));
    }
    void reads(
      std::uint64_t first,
      std::uint64_t end,
      std::uint64_t most,
      std::vector<std::uint64_t> terms) {
        const auto found = read(first, end, most);
        BOOST_CHECK(found.end == journal_read_end::read);
        std::vector<std::uint64_t> held;
        for (const auto& entry : found.entries)
            held.push_back(entry.term.value());
        BOOST_CHECK_EQUAL_COLLECTIONS(
          held.begin(), held.end(), terms.begin(), terms.end());
    }

private:
    Shard& shard_;
    std::uint64_t seed_{1000};
    bool reading_{true};

public:
    group_log_ptr group;
    log_model model;
};

// Terms, bounds and compaction of a log whose first entries left.
template<typename Shard>
void terms_and_bounds(Shard& shard) {
    twin log{shard, 0};
    log.create_in({1, 2, 3, 4, 5});
    BOOST_CHECK_EQUAL(log.group->first_index().value(), 1U);
    BOOST_CHECK(*log.group->term(log_index{0}) == log_term{0});
    log.append_in(6, {5});
    BOOST_CHECK_EQUAL(log.group->last_index().value(), 6U);
    // One record holds them, so none of its entries leaves before the rest.
    log.not_compacted(3);
    log.snapshot(3);
    log.compact(3);
    BOOST_CHECK_EQUAL(log.group->first_index().value(), 4U);
    BOOST_CHECK(
      log.group->term(log_index{2}).error() == log_absence::compacted);
    BOOST_CHECK(*log.group->term(log_index{3}) == log_term{3});
    BOOST_CHECK(*log.group->term(log_index{4}) == log_term{4});
    BOOST_CHECK(*log.group->term(log_index{5}) == log_term{5});
    BOOST_CHECK(
      log.group->term(log_index{7}).error() == log_absence::unavailable);
    // At or below the first index less one there is nothing left to leave, and
    // past the snapshot nothing may.
    log.not_compacted(2);
    log.not_compacted(3);
    log.not_compacted(4);
    log.not_compacted(5);
    log.snapshot(6);
    // Inside a record, whose chain there nothing tells.
    log.not_compacted(4);
    log.compact(5);
    log.compact(6);
    BOOST_CHECK_EQUAL(log.group->first_index().value(), 7U);
    BOOST_CHECK_EQUAL(log.group->last_index().value(), 6U);
    BOOST_CHECK(*log.group->term(log_index{6}) == log_term{5});
    log.append_in(7, {5, 6});
    log.append_in(9, {6});
}

// The entries of a range, cut at the bytes asked for and never before one.
template<typename Shard>
void entries_in_ranges(Shard& shard) {
    twin log{shard, 1};
    log.create_in({1, 1, 3});
    log.append(4, {command(4, 1, 40), command(5, 2, 48), command(6, 3, 56)});
    log.snapshot(3);
    log.compact(3);
    BOOST_CHECK(log.read(2, 6).end == journal_read_end::compacted);
    BOOST_CHECK(log.read(3, 4).end == journal_read_end::compacted);
    BOOST_CHECK(log.read(4, 8).end == journal_read_end::unavailable);
    BOOST_CHECK(log.read(8, 9).end == journal_read_end::unavailable);
    log.reads(4, 4, 1_MiB, {});
    log.reads(7, 7, 1_MiB, {});
    log.reads(4, 5, 1_MiB, {4});
    log.reads(4, 6, 1_MiB, {4, 5});
    log.reads(4, 7, 1_MiB, {4, 5, 6});
    log.reads(5, 7, 1_MiB, {5, 6});
    log.reads(4, 7, 0, {4});
    // Each counts with its head of 16 bytes.
    constexpr std::uint64_t first = 56, second = 64, third = 72;
    log.reads(4, 7, first + second, {4, 5});
    log.reads(4, 7, first + second + third / 2, {4, 5});
    log.reads(4, 7, first + second + third - 1, {4, 5});
    log.reads(4, 7, first + second + third, {4, 5, 6});
    // Across records, and from the middle of one.
    log.append(7, {command(6, 4), command(6, 5)});
    log.append(9, {command(7, 6)});
    log.reads(5, 10, 1_MiB, {5, 6, 6, 6, 7});
    log.reads(8, 10, 1_MiB, {6, 7});
    // Entries with no data end a read too.
    log.append(
      10,
      {{7, entry_kind::no_op, {}},
       {7, entry_kind::no_op, {}},
       {7, entry_kind::no_op, {}}});
    log.reads(10, 13, 32, {7, 7});
    // A group that holds nothing has nothing to read, and no entry yet.
    const auto nothing = must(shard.log->group(vnode(99)));
    seastar::abort_source never;
    codec::cooperative_work work{codec::limits::defaults(), never};
    const auto of_nothing = [&](std::uint64_t end) {
        return must(shard.done(shard.log->entries(
          nothing,
          log_index{1},
          log_index{end},
          byte_count{1_MiB},
          *shard.reads,
          work)));
    };
    BOOST_CHECK(of_nothing(1).end == journal_read_end::read);
    BOOST_CHECK(of_nothing(1).entries.empty());
    BOOST_CHECK(of_nothing(2).end == journal_read_end::unavailable);
}

// Entries at an index replace the log from it up, wherever it falls: at a
// record's first entry, inside one, across several, or over the whole log.
template<typename Shard>
void overwrites(Shard& shard) {
    twin log{shard, 2};
    log.create_in({1, 1, 1});
    const auto replaced = log.group->replacements();
    log.append_in(4, {1, 1, 1});
    BOOST_CHECK_EQUAL(log.group->replacements(), replaced);
    // Its last entry, then more than it had, from a boundary.
    log.append_in(4, {2, 2, 2, 2});
    BOOST_CHECK_EQUAL(log.group->replacements(), replaced + 1);
    // Inside a record, shorter than what it replaces.
    log.append_in(6, {3});
    log.append_in(7, {3, 3});
    // Inside the record whose end was replaced, and across both later ones.
    log.append_in(5, {4, 4});
    // A record cut twice.
    log.append_in(5, {5});
    log.append_in(6, {5, 5, 5});
    // Inside the first record of all, and everything.
    log.append_in(3, {6, 6});
    log.append(1, {configured(7, voters({7})), command(7, 90), command(7, 91)});
    // Nothing is replaced below what a snapshot holds.
    log.append_in(4, {7, 7});
    log.snapshot(4);
    log.compact(3);
    log.append_in(5, {9, 9});
}

// A configuration is in force from its entry on, whether or not that is
// committed; losing the entry brings back the one before it.
template<typename Shard>
void configurations_by_index(Shard& shard) {
    twin log{shard, 3};
    log.create(10, {configured(1, voters({1, 2, 3}))});
    log.append(2, {configured(1, voters({3, 4, 5}))});
    std::vector<stated_entry> commands;
    for (std::uint64_t index = 3; index != 100; ++index)
        commands.push_back(command(1, index));
    log.append(3, commands);
    log.append(100, {configured(1, voters({5, 6, 7}))});
    const auto at = [&](std::uint64_t index) {
        return **log.group->configuration_at(log_index{index});
    };
    BOOST_CHECK(at(100) == voters({5, 6, 7}));
    BOOST_CHECK(at(99) == voters({3, 4, 5}));
    BOOST_CHECK(at(1) == voters({1, 2, 3}));
    BOOST_CHECK(
      log.group->configuration_at(log_index{101}).error()
      == log_absence::unavailable);
    log.append_in(100, {2});
    BOOST_CHECK(at(100) == voters({3, 4, 5}));
    // A snapshot keeps the one at its last entry, and those before it go.
    log.snapshot(50);
    log.compact(50);
    BOOST_CHECK(at(50) == voters({3, 4, 5}));
    BOOST_CHECK(
      log.group->configuration_at(log_index{49}).error()
      == log_absence::compacted);
    log.append(51, {configured(3, voters({9}))});
    BOOST_CHECK(at(50) == voters({3, 4, 5}));
    BOOST_CHECK(at(51) == voters({9}));
    log.append_in(51, {4});
    BOOST_CHECK(at(51) == voters({3, 4, 5}));
}

// A snapshot of another replica's puts the log after itself, whatever the log
// held.
template<typename Shard>
void installed_snapshots(Shard& shard) {
    const auto installed = [](
                             std::uint32_t number,
                             std::uint64_t index,
                             std::uint64_t term,
                             const group_configuration& of) {
        return snapshot_marker{
          vnode(number),
          snapshot_marker_kind::installed,
          reference(index, term),
          entry_chain{codec::content_digest{
            static_cast<unsigned char>(index),
            static_cast<unsigned char>(term)}},
          of};
    };
    twin log{shard, 4};
    log.create_in({1, 1, 1, 1, 1, 1, 1, 1, 1, 1});
    // Past the last entry.
    log.mark(installed(4, 20, 2, voters({4, 5, 6})));
    BOOST_CHECK_EQUAL(log.group->first_index().value(), 21U);
    BOOST_CHECK_EQUAL(log.group->last_index().value(), 20U);
    BOOST_CHECK(
      **log.group->configuration_at(log_index{20}) == voters({4, 5, 6}));
    log.append(21, {configured(2, voters({4, 5, 6, 7})), command(2, 1)});
    // Its machine was given all of that, and goes on from there.
    log.group->apply(log_index{21});
    BOOST_CHECK_EQUAL(log.group->applied().value(), 21U);
    BOOST_CHECK(
      **log.group->configuration_at(log_index{22}) == voters({4, 5, 6, 7}));
    BOOST_CHECK(
      **log.group->configuration_at(log_index{20}) == voters({4, 5, 6}));
    // Into the log, whose entries there and above it goes against.
    log.append_in(23, {2, 2, 2});
    log.mark(installed(4, 24, 3, voters({7})));
    log.append_in(25, {3, 3});
    // One no newer than the group's own is out of date.
    log.not_marked(installed(4, 24, 3, voters({7})));
    log.not_marked(installed(4, 21, 3, voters({7})));
    // A term the group has not reached is not one it can hold entries of.
    log.not_marked(installed(4, 40, 11, voters({7})));

    // It makes a group too, beside the hard state that names the replica.
    twin made{shard, 5};
    const hard_state state{
      log_term{4}, std::nullopt, log_index{1000}, voter(9).replica};
    const auto marker = installed(5, 1000, 4, voters({7, 9}));
    staged_batch batch;
    batch.batch.put_hard_state(made.group, state);
    batch.mark(made.group, marker);
    must(shard.write(batch));
    made.model.put(state);
    made.model.mark(marker);
    made.check();
    made.append_in(1001, {4, 4});
}

// What is committed is replaced by nothing, and a snapshot is of what its
// machine was given.
template<typename Shard>
void entries_that_stay(Shard& shard) {
    twin log{shard, 6};
    log.create_in({1, 1, 1, 1, 1, 1, 1, 1, 1, 1});
    auto state = *log.model.state();
    state.commit = log_index{8};
    log.put(state);
    for (const std::uint64_t first : {1U, 5U, 8U})
        log.refused([&](staged_batch& batch) {
            batch.append(
              log.group, log_index{first}, {command(2, 1), command(2, 2)});
        });
    log.append_in(9, {2, 2});
    const auto marker = log.model.taken(8);
    for (std::uint64_t index = 1; index != 8; ++index)
        if (log.group->applied().value() < index)
            log.group->apply(log_index{index});
    log.refused([&](staged_batch& batch) {
        batch.batch.mark_snapshot(log.group, marker);
    });
    log.mark(marker);
}

// A log carried forward is the same log in one place: whatever its records were
// before, with or without a snapshot below it, and of more entries than a
// record holds.
template<typename Shard>
void carried_logs(Shard& shard) {
    twin log{shard, 1};
    log.create(10, {configured(1, voters({7}))});
    log.carry();
    for (std::uint64_t term = 2; term != 7; ++term) {
        log.append_in(log.model.last() + 1, {term, term});
        log.append(
          log.model.last() + 1,
          {configured(term, voters({static_cast<std::uint8_t>(term)}))});
    }
    // Where a record ends, below what a snapshot holds.
    log.snapshot(10);
    log.compact(4);
    const auto replaced = log.group->replacements();
    BOOST_CHECK_GT(log.group->records().size(), 1U);
    log.carry();
    // Of entries retained.
    const auto records = [&] {
        std::size_t count = 0;
        for (const auto* at = log.group->first_record(); at != nullptr;
             at = log.group->records().after(at->from))
            ++count;
        return count;
    };
    // One place for them all, and what each record took is what they take.
    const auto rests = [&] {
        BOOST_CHECK_EQUAL(records(), 1U);
        BOOST_CHECK_EQUAL(log.group->retained(1_MiB), log.model.bytes());
        BOOST_CHECK_GT(log.group->retained(0), 0U);
    };
    rests();
    if (!shard.options.restarts)
        BOOST_CHECK_EQUAL(log.group->replacements(), replaced);
    log.compact(10);
    log.carry();
    rests();
    log.append_in(log.model.last() + 1, {7});
    log.carry();
    rests();
    log.snapshot(log.model.last());
    log.compact(log.model.last());
    std::vector<stated_entry> many;
    for (std::uint64_t i = 0; i != 1300; ++i)
        many.push_back(command(7, i, 40 + i % 9));
    log.append(log.model.last() + 1, many);
    log.carry();
    BOOST_CHECK_EQUAL(records(), 2U);
    BOOST_CHECK_EQUAL(log.group->retained(1_MiB), log.model.bytes());
    log.append_in(log.model.last() + 1, {8});
}

// What a group does not take leaves it as it was.
template<typename Shard>
void refused_changes(Shard& shard) {
    twin log{shard, 6};
    // A group is made by its hard state alone.
    log.refused([&](staged_batch& batch) {
        batch.append(log.group, log_index{1}, {command(1, 1)});
    });
    log.create_in({1, 1, 1});
    log.append_in(4, {2, 2});
    const auto state = *log.group->state();
    const auto stated = [&](std::uint64_t term, std::optional<voter_key> vote) {
        auto changed = state;
        changed.term = log_term{term};
        changed.vote = vote;
        return changed;
    };
    const auto not_put = [&](const hard_state& changed) {
        log.refused([&](staged_batch& batch) {
            batch.batch.put_hard_state(log.group, changed);
        });
    };
    not_put(stated(9, voter(7)));
    not_put(stated(10, voter(8)));
    not_put(stated(10, std::nullopt));
    auto other = stated(11, std::nullopt);
    other.replica = voter(8).replica;
    not_put(other);
    auto past = stated(10, voter(7));
    past.commit = log_index{6};
    not_put(past);
    past.commit = log_index{5};
    log.put(past);
    log.put(stated(11, std::nullopt));
    log.put(stated(11, voter(8)));
    // An entry of a term the group has not reached.
    log.refused([&](staged_batch& batch) {
        batch.append(log.group, log_index{6}, {command(12, 1)});
    });
    // A snapshot past the log, or that is not the one the log would give.
    auto marker = log.model.taken(5);
    marker.snapshot.last_index = log_index{6};
    log.not_marked(marker);
    marker = log.model.taken(5);
    marker.snapshot.last_term = log_term{1};
    log.not_marked(marker);
    marker = log.model.taken(5);
    marker.chain = log.model.chain(4);
    log.not_marked(marker);
    marker = log.model.taken(5);
    marker.configuration = voters({8});
    log.not_marked(marker);
    // One of entries that the same batch replaces.
    log.refused([&](staged_batch& batch) {
        batch.append(log.group, log_index{5}, {command(2, 9)});
        batch.mark(log.group, log.model.taken(5));
    });
    log.snapshot(4);
    log.not_marked(log.model.taken(3));
    log.not_marked(log.model.taken(4));
    // A log that would end before its snapshot, while no hard state says yet
    // that what it holds was committed.
    log.refused([&](staged_batch& batch) {
        batch.append(log.group, log_index{3}, {command(2, 9)});
    });
    // Its entries were committed, whatever commit index comes after it.
    BOOST_CHECK_EQUAL(log.group->state()->commit.value(), 4U);
    auto behind = stated(12, std::nullopt);
    behind.commit = log_index{1};
    log.put(behind);
    BOOST_CHECK_EQUAL(log.group->state()->commit.value(), 4U);
    // Entries terms of which go down, and one that is no configuration.
    log.refused([&](staged_batch& batch) {
        batch.append(log.group, log_index{6}, {command(3, 1), command(2, 2)});
    });
    log.refused([&](staged_batch& batch) {
        batch.append(
          log.group,
          log_index{6},
          {{3, entry_kind::configuration, std::string(48, 'x')}});
    });
    // A marker and the compaction to it are one write, or not at all.
    staged_batch batch;
    batch.mark(log.group, log.model.taken(5));
    batch.batch.compact(log.group, log_index{5});
    must(shard.write(batch));
    log.model.mark(log.model.taken(5));
    log.model.compact(5);
    log.check();
}

// A group that left takes nothing with it: its number is a new replica's, whose
// log begins again.
template<typename Shard>
void clean_then_create(Shard& shard) {
    twin log{shard, 7};
    log.create_in({1, 1, 2});
    log.snapshot(2);
    const auto held = shard.log->history_held();
    BOOST_CHECK_GT(held.value(), 0U);
    staged_batch batch;
    batch.batch.clean(log.group);
    must(shard.write(batch));
    BOOST_CHECK(!log.group->state().has_value());
    BOOST_CHECK(!log.group->snapshot().has_value());
    BOOST_CHECK_EQUAL(log.group->last_index().value(), 0U);
    for (const auto& group : shard.log->groups())
        BOOST_CHECK(group->id() != vnode(7));
    // The handle is the old replica's for ever.
    staged_batch late;
    late.batch.put_hard_state(
      log.group, {log_term{1}, std::nullopt, log_index{}, voter(7).replica});
    BOOST_CHECK(
      shard.done(shard.log->write(late.batch)).error().code()
      == errc::invalid_argument);
    twin again{shard, 7};
    BOOST_CHECK(again.group != log.group);
    again.create(1, {configured(1, voters({8}))}, 8);
    again.append_in(2, {1});
}

// Batches of more entries than a record holds, and records merged of several.
template<typename Shard>
void many_entries(Shard& shard) {
    twin log{shard, 8};
    std::vector<stated_entry> entries{configured(1, voters({7}))};
    while (entries.size() != 2500)
        entries.push_back(command(
          1 + entries.size() / 900, entries.size(), 40 + entries.size() % 40));
    log.create(20, entries);
    std::size_t records = 0;
    for (const auto* at = log.group->records().at_or_before(
           log.group->last_index());
         at;
         at = log.group->records().at_or_before(
           log_index{at->from.value() - 1}))
        ++records;
    BOOST_CHECK_EQUAL(records, 3U);
    // Terms that go down between two of its records.
    auto falling = entries;
    falling.resize(1025);
    for (auto& entry : falling)
        entry.term = 3;
    falling[1023].term = 9;
    log.refused([&](staged_batch& batch) {
        batch.append(log.group, log_index{2501}, falling);
    });
    // From inside each record.
    log.append_in(2050, {5});
    log.append_in(1025, {5, 5});
    log.append_in(1024, {6});
}

// Any sequence of appends, overwrites, snapshots and compactions.
template<typename Shard>
void random_logs(
  Shard& shard,
  std::uint64_t seed,
  unsigned steps,
  std::uint64_t largest = 232) {
    // A fixed stream: a failure is replayed by its seed.
    auto draw = [state = seed](std::uint64_t below) mutable {
        state += 0x9E3779B97F4A7C15;
        auto z = state;
        z = (z ^ (z >> 30U)) * 0xBF58476D1CE4E5B9;
        z = (z ^ (z >> 27U)) * 0x94D049BB133111EB;
        return (z ^ (z >> 31U)) % below;
    };
    twin log{shard, 9};
    log.create(1'000'000, {configured(1, voters({7}))});
    for (unsigned step = 0; step != steps; ++step) {
        log.reading(step % 16 == 15 || step + 1 == steps);
        const auto first = log.model.first(), last = log.model.last();
        switch (draw(8)) {
        case 0:
            if (
              last >= first
              && (!log.model.snapshot() || log.model.snapshot()->snapshot.last_index.value() < last)) {
                const auto after
                  = log.model.snapshot()
                      ? log.model.snapshot()->snapshot.last_index.value() + 1
                      : first;
                log.snapshot(after + draw(last - after + 1));
            }
            break;
        case 1:
            if (
              log.model.snapshot()
              && log.model.snapshot()->snapshot.last_index.value() >= first)
                log.compact(log.model.snapshot()->snapshot.last_index.value());
            break;
        case 2:
            if (
              last >= first
              && log.model.bytes() < shard.config.cohort_bytes.value() / 2)
                log.carry();
            break;
        default: {
            // After the last entry, inside the log, or over all of it but what
            // its snapshot holds.
            const auto low
              = log.model.snapshot()
                  ? log.model.snapshot()->snapshot.last_index.value() + 1
                  : 2;
            const auto kind = draw(4);
            const auto at = kind < 2 || low > last ? last + 1
                            : kind == 2            ? low + draw(last - low + 1)
                                                   : low;
            auto term = *log.model.term(at - 1);
            std::vector<stated_entry> entries;
            for (auto flips = 1 + draw(3); flips != 0; --flips) {
                for (auto run = 1 + draw(6); run != 0; --run)
                    entries.push_back(
                      draw(12) == 0
                        ? configured(
                            term,
                            voters({static_cast<std::uint8_t>(1 + draw(200))}))
                        : command(
                            term,
                            step * 1000 + entries.size(),
                            40 + draw(largest - 40)));
                ++term;
            }
            log.append(at, entries);
        }
        }
    }
}

} // namespace kwaque::raft::testing::journal_contract
