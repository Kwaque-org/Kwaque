#include "src/base/units.h"
#include "src/broker/metadata_start.h"
#include "src/broker/start_verdict.h"
#include "src/metadata/apply.h"
#include "src/metadata/commands.h"
#include "src/metadata/group_machine.h"
#include "src/metadata/objects_held.h"
#include "src/metadata/objects_range.h"
#include "src/metadata/objects_topic.h"
#include "src/metadata/tests/group_fixture.h"
#include "src/metadata/tests/range_fixture.h"
#include "src/model/epoch.h"
#include "src/model/identity.h"
#include "src/model/outcome.h"
#include "src/model/position.h"
#include "src/model/topic_policy.h"
#include "src/model/topic_state.h"
#include "src/raft/journal_recovery.h"
#include "src/raft/journal_types.h"
#include "src/raft/snapshot_pages.h"
#include "src/raft/snapshot_source.h"
#include "src/raft/tests/journal_contract.h"
#include "src/runtime/file.h"
#include "src/runtime/time.h"
#include "src/simulation/tests/journal_simulation.h"
#include "src/simulation/tests/shard_metadata_store.h"
#include "src/storage/local_paths.h"

#include <seastar/core/abort_source.hh>
#include <seastar/core/coroutine.hh>
#include <seastar/core/future.hh>
#include <seastar/testing/test_case.hh>
#include <seastar/util/defer.hh>

#include <algorithm>
#include <array>
#include <chrono>
#include <cstdint>
#include <deque>
#include <initializer_list>
#include <map>
#include <memory>
#include <optional>
#include <string>
#include <utility>
#include <vector>

namespace {
using namespace kwaque;
using broker::start_action;
using broker::start_reason;
using broker::start_verdict;
using metadata::testing::epoch;
using metadata::testing::held_group;
using metadata::testing::page;
using model::metadata_result;
using raft::testing::must;
namespace journal_simulation = raft::testing::journal_simulation;
using raft::testing::journal_simulation::device_changes;
using raft::testing::journal_simulation::simulate;
using raft::testing::journal_simulation::simulated;
using simulation::testing::metadata_store;
using driver = metadata_store::metadata_type::driver;

constexpr std::uint32_t ring = 4;
constexpr raft::group_id vnode(std::uint32_t number) {
    return {raft::group_kind::vnode, number};
}

// Names and identities of one group's topics, as its proposer draws them.
struct client final {
    explicit client(
      std::uint32_t number, std::uint64_t seed = 7, std::uint32_t size = ring)
      : of(number, size, seed) {}

    metadata::create_topic topic(const std::string& name) {
        return of.topic_of(of.name(name));
    }
    seastar::future<driver::answer>
    propose(metadata_store& store, held_group::body body) {
        const auto what = of.made(std::move(body));
        return store.at(0).groups()->propose(
          {must(store.at(0).log()->group(of.objects.group)),
           must(metadata::encode_command(what))},
          raft::journal_lane::ordinary);
    }
    metadata::command_verdict
    run(metadata_store& store, held_group::body body) {
        const auto told = store.done(propose(store, std::move(body)));
        BOOST_REQUIRE(told);
        return *told;
    }
    // As a proposer that asks for the room first: nothing where there is none.
    std::optional<metadata::command_verdict>
    run_if_room(metadata_store& store, held_group::body body) {
        const auto what = of.made(std::move(body));
        auto room = const_cast<metadata::group_machine&>(store.at(0).machine())
                      .allow(of.objects.group, what);
        if (!room) return std::nullopt;
        const auto told = store.done(store.at(0).groups()->propose(
          {must(store.at(0).log()->group(of.objects.group)),
           must(metadata::encode_command(what)),
           std::move(*room)},
          raft::journal_lane::ordinary));
        BOOST_REQUIRE(told);
        return *told;
    }
    [[nodiscard]] const metadata::group_objects&
    objects(metadata_store& store) const {
        const auto* found = store.at(0).machine().objects(of.objects.group);
        BOOST_REQUIRE(found != nullptr);
        return *found;
    }
    raft::snapshot_end snapshot(metadata_store& store) const {
        return store.done(store.at(0).snapshots()->write(
          must(store.at(0).log()->group(of.objects.group))));
    }

    held_group of;
};
metadata::command_verdict
answer(metadata_result with, const model::topic_id& topic) {
    return metadata::command_answer::with(with, topic);
}
void refused(
  const std::optional<broker::metadata_refusal>& what,
  const start_verdict& verdict,
  const std::vector<std::string>& said) {
    BOOST_REQUIRE(what);
    BOOST_TEST_MESSAGE(what->text);
    BOOST_CHECK(what->verdict == verdict);
    for (const auto& one : said)
        BOOST_CHECK_MESSAGE(
          what->text.find(one) != std::string::npos,
          "\"" << what->text << "\" does not say \"" << one << "\"");
}
} // namespace

// A topic is made by one entry of one group: the power may go at any moment of
// it, and the next life finds the topic, its range and its name, or none.
SEASTAR_TEST_CASE(shard_topics_are_made_whole_or_not) {
    unsigned none = 0, whole = 0, ended = 0;
    for (std::uint64_t round = 0; round != 72; ++round)
        co_await simulate(
          [&](const simulated& with) {
              // As its write begins, as it ends, or not at all.
              const auto cut = round % 3;
              const std::uint32_t size = std::array{
                1U, ring, 256U}[round / 3 % 3];
              metadata_store store{with, 1, ring};
              // Room for the first write of as many groups.
              if (size > ring) store.config.file_bytes = byte_count{16_MiB};
              store.state_bytes = byte_count{2_MiB};
              store.lay_out(1, size);
              store.make();
              store.serve();
              const std::uint32_t number = size == 1 ? 0 : 2;
              client one{number, 7, size};
              const auto body = one.topic("orders");
              const auto log = must(store.at(0).log()->group(vnode(number)));
              const auto before = log->last_index().value();
              std::optional<seastar::future<driver::answer>> before_it;
              if (cut == 0) {
                  before_it = one.propose(store, metadata::tick{});
                  journal_simulation::settle();
              }
              if (cut == 1) with.drive.supply->events = 0;
              auto pending = one.propose(store, body);
              if (cut == 0) {
                  journal_simulation::settle();
                  with.drive.supply->cut = device_changes(with.files);
                  static_cast<void>(store.done(std::move(*before_it)));
              }
              const auto told = store.done(std::move(pending));
              const bool went = with.drive.supply->down;
              BOOST_CHECK_EQUAL(went, cut != 2);
              if (told)
                  BOOST_CHECK(
                    *told == answer(metadata_result::applied, body.topic));
              else
                  BOOST_CHECK(went);
              if (!went)
                  BOOST_CHECK_EQUAL(log->last_index().value(), before + 1);
              store.power_back();
              store.serve();
              const auto& found = one.objects(store);
              const auto made = found.topics.size();
              BOOST_CHECK(made == 1 || (made == 0 && went && !told));
              BOOST_CHECK_EQUAL(found.topic_ranges.size(), made);
              BOOST_CHECK_EQUAL(found.ranges.size(), made);
              BOOST_CHECK_EQUAL(found.names.size(), made);
              if (made == 0)
                  ++none;
              else
                  ++(went ? whole : ended);
              // Whoever was not told asks again, and there is one topic.
              const auto again = one.run(store, body);
              BOOST_CHECK(
                again
                == (made == 0 ? answer(metadata_result::applied, body.topic) : metadata::command_verdict{metadata::command_answer::with(metadata_result::name_taken, std::uint64_t{0})}));
              BOOST_CHECK_EQUAL(one.objects(store).topics.size(), 1U);
              must(store.close(0));
          },
          {.long_run = true, .seed = round + 1});
    BOOST_TEST_MESSAGE(
      "cut before it was there: " << none << ", after: " << whole
                                  << ", not cut: " << ended);
    BOOST_CHECK_GT(none, 0U);
    BOOST_CHECK_GT(whole, 0U);
    BOOST_CHECK_GT(ended, 0U);
}

// The storage of a shard is made for a largest batch, and no start goes on over
// a topic that has taken a larger one, whatever its policy says by now: from
// its log and from its snapshot alike, until the topic is purged.
SEASTAR_TEST_CASE(shard_topics_keep_their_largest_batch) {
    return simulate([](const simulated& with) {
        for (const bool from_snapshot : {false, true}) {
            metadata_store store{with, 1, ring};
            store.parts[0].started = false;
            store.maximum_batch = byte_count{2_MiB};
            store.make();
            store.serve();
            client one{1};
            auto values = model::standard_topic_policy;
            values.assign(model::policy_field::maximum_batch_bytes, 2_MiB);
            auto body = one.of.topic_of(
              one.of.name("large"), model::topic_policy::make(values).value());
            BOOST_CHECK(
              one.run(store, body)
              == answer(metadata_result::applied, body.topic));
            BOOST_CHECK(
              one.run(store, one.topic("usual"))->result
              == metadata_result::applied);
            if (from_snapshot)
                BOOST_CHECK(one.snapshot(store) == raft::snapshot_end::marked);
            must(store.close(0));

            const auto writes = device_changes(with.files);
            store.maximum_batch = byte_count{2_MiB - 1};
            refused(
              store.read(0),
              {start_action::not_configured, start_reason::configuration},
              {"topic " + std::string{body.name.text()} + " (",
               "up to 2097152 bytes",
               "storage.maximum_batch_bytes is 2097151"});
            store.end();
            BOOST_CHECK_EQUAL(device_changes(with.files), writes);

            store.maximum_batch = byte_count{2_MiB};
            store.serve();
            // One that is being deleted has its segments still.
            BOOST_CHECK(
              one.run(store, metadata::delete_topic{body.topic, epoch(1), {}})
                ->result
              == metadata_result::applied);
            must(store.close(0));
            store.maximum_batch = byte_count{1'052'672};
            BOOST_CHECK(store.read(0));
            store.maximum_batch = byte_count{2_MiB};
            store.serve();
            for (const auto& step : std::initializer_list<held_group::body>{
                   metadata::delete_range{body.first_range},
                   metadata::purge_topic{body.topic}})
                BOOST_CHECK(
                  one.run(store, step)->result == metadata_result::applied);
            must(store.close(0));
            store.maximum_batch = byte_count{1'052'672};
            store.serve();
            must(store.close(0));
            store.end();
            for (const auto& name : store.names(0))
                must(store.done(with.files.remove_file(
                  storage::local_child_path(
                    store.directory(0), must(runtime::file_name::make(name)))
                    .value())));
        }
    });
}

// Of several the one that needs the most is named, so that whoever follows the
// line is not refused again.
SEASTAR_TEST_CASE(shard_topics_name_the_largest_batch) {
    return simulate([](const simulated& with) {
        metadata_store store{with, 1, ring};
        store.maximum_batch = byte_count{4_MiB};
        store.make();
        store.serve();
        client one{1};
        for (std::uint64_t i = 0; i != 12; ++i) {
            auto values = model::standard_topic_policy;
            values.assign(
              model::policy_field::maximum_batch_bytes,
              2_MiB + (i * 5 % 12) * 4_KiB);
            BOOST_CHECK(
              one
                .run(
                  store,
                  one.of.topic_of(
                    one.of.name("t" + std::to_string(i) + "-"),
                    model::topic_policy::make(values).value()))
                ->result
              == metadata_result::applied);
        }
        must(store.close(0));
        store.maximum_batch = byte_count{1'052'672};
        const auto largest = 2_MiB + 11 * 4_KiB;
        refused(
          store.read(0),
          {start_action::not_configured, start_reason::configuration},
          {"up to " + std::to_string(largest) + " bytes"});
        store.end();
        store.maximum_batch = byte_count{largest};
        store.serve();
        must(store.close(0));
    });
}

// A snapshot whose bytes are the ones that were written is the build's to
// answer for, not the device's: the start is refused with no damage said, and
// changes nothing.
SEASTAR_TEST_CASE(shard_topics_refused_snapshot) {
    return simulate([](const simulated& with) {
        metadata_store store{with, 1, ring};
        store.make();
        store.serve();
        client one{2};
        const auto body = one.topic("orders");
        BOOST_CHECK(
          one.run(store, body) == answer(metadata_result::applied, body.topic));
        // As a build that is wrong would leave it.
        auto& objects = const_cast<metadata::group_objects&>(
          one.objects(store));
        BOOST_REQUIRE(objects.ranges.change(
          body.first_range, raft::log_index{3}, [](metadata::range& of) {
              of.closed_segments = 1;
              of.end = model::range_logical_end{1};
              of.next_generation = model::segment_generation::make(2).value();
          }));
        const auto at
          = must(store.at(0).log()->group(vnode(2)))->applied().value();
        BOOST_CHECK(one.snapshot(store) == raft::snapshot_end::marked);
        must(store.close(0));
        const auto writes = device_changes(with.files);
        refused(
          store.read(0),
          {start_action::not_configured, start_reason::refused_snapshot},
          {"vnode 2 has a snapshot at index " + std::to_string(at)
           + " that holds objects that do not agree with each other"});
        BOOST_CHECK_EQUAL(
          store.at(0).machine().state().held().value(),
          metadata::group_machine::at_rest(static_cast<std::uint32_t>(ring))
            .value());
        store.end();
        BOOST_CHECK_EQUAL(device_changes(with.files), writes);
        metadata::group_machine other{
          []() noexcept { return runtime::monotonic_time{}; },
          byte_count{1_MiB}};
        BOOST_CHECK(
          store.read_into(0, other).verdict == raft::journal_verdict::sound);
        BOOST_REQUIRE(other.refused());
        BOOST_CHECK(other.refused()->group == vnode(2));
    });
}

namespace {
using states
  = std::map<std::pair<std::uint32_t, std::uint64_t>, std::vector<page>>;

// The broker's machine, looked at after each command that a read gives it.
class watched_machine final {
public:
    using result_type = metadata::group_machine::result_type;
    using grant_type = metadata::group_machine::grant_type;

    void stamp(const raft::log_command&) noexcept {}
    result_type apply(const raft::log_command& of) noexcept {
        const auto told = machine_.apply(of);
        look(of.group, of.at.index);
        return told;
    }
    std::unique_ptr<raft::snapshot_source> walk(raft::group_id group) {
        return machine_.walk(group);
    }
    byte_count state_bytes(raft::group_id group) const noexcept {
        return machine_.state_bytes(group);
    }
    seastar::future<runtime::result<void>>
    restore(raft::group_id group, raft::snapshot_pages& pages) {
        const auto at = pages.identity().last_index;
        const auto done = co_await machine_.restore(group, pages);
        if (done) {
            ++restored;
            look(group, at);
        }
        co_return done;
    }

    states seen;
    unsigned restored{0};

private:
    void look(raft::group_id group, raft::log_index at) {
        if (group.kind != raft::group_kind::vnode) return;
        const auto walk = machine_.walk(group);
        seen.emplace(
          std::pair{group.number, at.value()},
          metadata::testing::pages_of(*walk));
    }
    metadata::group_machine machine_{
      []() noexcept { return runtime::monotonic_time{}; }, byte_count{64_MiB}};
};
} // namespace

// Topics that come and go: the state of a group after each command is the same
// whether it was applied as it was committed, read back from the log, or read
// back from a snapshot and the log after it, whatever was applied while the
// snapshot was on its way.
SEASTAR_TEST_CASE(shard_topics_replay_equals_live) {
    return simulate([](const simulated& with) {
        metadata_store store{with, 1, ring};
        store.state_bytes = byte_count{4_MiB};
        // As many as the journal never wants back by itself: a shard writes one
        // snapshot at a time, and these are written from here.
        store.config.files = 32;
        store.lay_out(1, ring);
        store.make();
        journal_simulation::numbers draw{23};
        metadata::testing::draws said{29};
        std::deque<client> clients;
        std::vector<std::vector<metadata::create_topic>> made(ring);
        for (std::uint32_t i = 0; i != ring; ++i)
            clients.emplace_back(i, 100 + i);
        states live;
        const auto body_for = [&](std::uint32_t at) -> held_group::body {
            auto& topics = made[at];
            if (topics.empty() || draw.below(3) == 0) {
                topics.push_back(
                  clients[at].topic(
                    std::string(1 + draw.below(100), 'r')
                    + std::to_string(topics.size())));
                return topics.back();
            }
            const auto& one = topics[draw.below(topics.size())];
            const auto id = one.topic;
            const auto& objects = clients[at].objects(store);
            const auto* there = objects.topics.find(id);
            const auto seen = there ? there->epoch : epoch(1);
            const auto* range = objects.ranges.find(one.first_range);
            if (range && draw.below(2) == 0) {
                if (there && there->state == model::topic_state::deleting)
                    return metadata::delete_range{range->id};
                return metadata::testing::said_to(
                  *range,
                  said,
                  metadata::testing::identity<model::segment_id>(said));
            }
            switch (draw.below(4)) {
            case 0:
                return metadata::seal_topic{id, seen, {}};
            case 1:
                return metadata::topic_sealed{id};
            case 2:
                return metadata::delete_topic{id, seen, {}};
            default:
                return metadata::purge_topic{id};
            }
        };
        unsigned snapshots = 0, compared = 0, restored = 0;
        for (unsigned life = 0; life != 10; ++life) {
            watched_machine read;
            BOOST_REQUIRE(
              store.read_into(0, read).verdict == raft::journal_verdict::sound);
            restored += read.restored;
            for (const auto& [at, state] : read.seen)
                if (const auto held = live.find(at); held != live.end()) {
                    ++compared;
                    BOOST_REQUIRE_MESSAGE(
                      held->second == state,
                      "vnode " << at.first << " at " << at.second);
                }
            store.serve();
            for (unsigned i = 0; i != 40; ++i) {
                const auto at = static_cast<std::uint32_t>(draw.below(ring));
                auto& one = clients[at];
                const auto log = must(
                  store.at(0).log()->group(one.of.objects.group));
                std::optional<seastar::future<raft::snapshot_end>> writing;
                if (draw.below(8) == 0)
                    writing = store.at(0).snapshots()->write(log);
                for (auto more = 1 + draw.below(3); more-- != 0;)
                    BOOST_REQUIRE(one.run(store, body_for(at)));
                if (writing)
                    snapshots += store.done(std::move(*writing))
                                     == raft::snapshot_end::marked
                                   ? 1U
                                   : 0U;
                seastar::abort_source never;
                const auto now = must(store.done(store.at(0).groups()->take(
                  log, raft::log_index{log->applied().value() - 1}, never)));
                live.emplace(
                  std::pair{at, log->applied().value()},
                  metadata::testing::pages_of(*now.state));
            }
            if (draw.below(2) == 0)
                store.lose_power();
            else
                store.end();
        }
        BOOST_TEST_MESSAGE(
          compared << " of the states read were seen live, " << snapshots
                   << " snapshots written, " << restored << " read");
        BOOST_CHECK_GT(snapshots, 10U);
        BOOST_CHECK_GT(restored, 10U);
        BOOST_CHECK_GT(compared, 100U);
    });
}

// Once the metadata that a shard holds is at its bound, what makes more of it
// is refused with nothing written, and what ends some goes on: here, and in a
// later life that was given less.
SEASTAR_TEST_CASE(shard_topics_at_the_bound_are_only_ended) {
    return simulate([](const simulated& with) {
        metadata_store store{with, 1, ring};
        const auto at_rest = metadata::group_machine::at_rest(ring + 1).value();
        store.state_bytes = byte_count{16 * at_rest};
        store.lay_out(1, ring);
        store.make();
        store.serve();
        client one{2};
        std::vector<metadata::create_topic> made;
        const auto full = [&] {
            const auto body = one.topic(
              "t" + std::to_string(made.size()) + "-");
            const auto writes = device_changes(with.files);
            const auto told = one.run_if_room(store, body);
            if (told) {
                BOOST_CHECK(
                  *told == answer(metadata_result::applied, body.topic));
                made.push_back(body);
                return false;
            }
            BOOST_CHECK_EQUAL(device_changes(with.files), writes);
            return true;
        };
        while (!full()) {
        }
        BOOST_REQUIRE_GT(made.size(), 4U);
        const auto held = store.at(0).machine().state().held();
        // Of two groups one is read from its snapshot, the others from the log.
        BOOST_CHECK(one.snapshot(store) == raft::snapshot_end::marked);
        must(store.close(0));

        // Less than it holds, and the histories make up for it.
        store.state_bytes = byte_count{held.value() - at_rest};
        store.spare_history = byte_count{4 * at_rest};
        store.lay_out(1, ring);
        store.serve();
        // A start finds no more than the life before it held.
        BOOST_CHECK(store.at(0).machine().state().held() == held);
        BOOST_CHECK(full());
        for (const auto& body : made) {
            for (const auto& step : std::initializer_list<held_group::body>{
                   metadata::delete_topic{body.topic, epoch(1), {}},
                   metadata::delete_range{body.first_range},
                   metadata::purge_topic{body.topic}})
                BOOST_CHECK(
                  one.run_if_room(store, step).value()->result
                  == metadata_result::applied);
        }
        BOOST_CHECK(store.at(0).machine().state().held() < held);
        BOOST_CHECK(one.objects(store).topics.size() == 0);
        must(store.close(0));
    });
}

// The journal has its files back from groups whose topics come and go: it asks
// for their snapshots itself, commands going on meanwhile, and the next life
// finds what this one had.
SEASTAR_TEST_CASE(shard_topics_are_reclaimed) {
    return simulate([](const simulated& with) {
        metadata_store store{with, 1, ring};
        store.state_bytes = byte_count{4_MiB};
        store.lay_out(1, ring);
        store.make();
        store.serve();
        std::deque<client> clients;
        for (std::uint32_t i = 0; i != ring; ++i)
            clients.emplace_back(i, 200 + i);
        unsigned made = 0;
        while (store.at(0).metrics().snapshots < 4) {
            BOOST_REQUIRE_LT(made, 4'000U);
            auto& one = clients[made++ % ring];
            const auto body = one.topic("t" + std::to_string(made) + "-");
            BOOST_REQUIRE(
              one.run(store, body)->result == metadata_result::applied);
            if (made % 3 == 0) continue;
            for (const auto& step : std::initializer_list<held_group::body>{
                   metadata::delete_topic{body.topic, epoch(1), {}},
                   metadata::delete_range{body.first_range},
                   metadata::purge_topic{body.topic}})
                BOOST_REQUIRE(
                  one.run(store, step)->result == metadata_result::applied);
        }
        const auto state_of = [&](std::uint32_t number) {
            seastar::abort_source never;
            const auto log = must(store.at(0).log()->group(vnode(number)));
            const auto now = must(store.done(store.at(0).groups()->take(
              log, raft::log_index{log->applied().value() - 1}, never)));
            return metadata::testing::pages_of(*now.state);
        };
        std::vector<std::vector<page>> before;
        for (std::uint32_t i = 0; i != ring; ++i)
            before.push_back(state_of(i));
        store.lose_power();
        store.serve();
        for (std::uint32_t i = 0; i != ring; ++i)
            BOOST_CHECK(state_of(i) == before[i]);
        BOOST_TEST_MESSAGE(made << " topics made; seen live, reclaimed");
        must(store.close(0));
    });
}

// A read that the shard's memory ends says how much was read by then, of a
// snapshot too that it leaves in the middle and gives back.
SEASTAR_TEST_CASE(shard_topics_read_ends_in_a_snapshot) {
    return simulate([](const simulated& with) {
        metadata_store store{with, 1, 1};
        store.state_bytes = byte_count{4_MiB};
        store.lay_out(1, 1);
        store.make();
        store.serve();
        client one{0, 7, 1};
        for (int i = 0; i != 400; ++i)
            BOOST_REQUIRE(
              one
                .run(
                  store,
                  one.topic(std::string(200, 'l') + std::to_string(i) + "-"))
                ->result
              == metadata_result::applied);
        BOOST_CHECK(one.snapshot(store) == raft::snapshot_end::marked);
        const auto whole = store.at(0).machine().state().held().value();
        must(store.close(0));
        const auto restored = seastar::defer(
          []() noexcept { metadata_store::reads_left = UINT64_MAX; });
        std::vector<std::uint64_t> read;
        for (std::uint64_t left = 0;; ++left) {
            metadata_store::reads_left = left;
            const auto what = store.read(0);
            if (!what) break;
            const auto end = what->text.find(" bytes of it were read");
            BOOST_REQUIRE(end != std::string::npos);
            const auto begin = what->text.rfind('(', end) + 1;
            read.push_back(std::stoull(what->text.substr(begin, end - begin)));
        }
        BOOST_REQUIRE_GT(read.size(), 5U);
        BOOST_CHECK(std::ranges::is_sorted(read));
        BOOST_CHECK_EQUAL(read.front(), 0U);
        BOOST_CHECK_GT(read[read.size() / 2], 100'000U);
        BOOST_CHECK_LE(read.back(), whole);
    });
}
