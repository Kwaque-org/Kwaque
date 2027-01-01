#include "src/base/units.h"
#include "src/metadata/alteration.h"
#include "src/metadata/apply.h"
#include "src/metadata/commands.h"
#include "src/metadata/commands_next.h"
#include "src/metadata/metrics.h"
#include "src/metadata/objects_held.h"
#include "src/metadata/objects_topic.h"
#include "src/metadata/proposer.h"
#include "src/metadata/service.h"
#include "src/metadata/state_account.h"
#include "src/metadata/tests/group_fixture.h"
#include "src/metadata/tests/range_fixture.h"
#include "src/model/epoch.h"
#include "src/model/identity.h"
#include "src/model/metadata_group.h"
#include "src/model/outcome.h"
#include "src/model/topic_name.h"
#include "src/model/topic_policy.h"
#include "src/model/topic_state.h"
#include "src/runtime/deadlines.h"
#include "src/runtime/testing/allocation_failures.h"
#include "src/runtime/time.h"
#include "src/simulation/tests/metadata_plane.h"

#include <seastar/core/abort_source.hh>
#include <seastar/core/future.hh>
#include <seastar/testing/thread_test_case.hh>

#include <algorithm>
#include <array>
#include <chrono>
#include <cstdint>
#include <cstdlib>
#include <map>
#include <memory>
#include <optional>
#include <set>
#include <string>
#include <utility>
#include <variant>
#include <vector>

namespace {
using namespace kwaque;
using metadata::command_outcome;
using metadata::testing::epoch;
using metadata::testing::identity;
using metadata::testing::named;
using model::metadata_result;
using model::proposer_outcome;
using simulation::testing::metadata_plane;

// Of commands and names, whichever shard asks.
metadata::testing::draws ids{17};

metadata::topic_creation creation(const std::string& name) {
    return {.request = identity<model::command_id>(ids), .name = named(name)};
}
metadata_result result_of(const command_outcome& of) {
    BOOST_REQUIRE_MESSAGE(
      of.has_value(),
      "a command ended with no answer: "
        << static_cast<int>(of ? proposer_outcome{} : of.error()));
    return of->result;
}
// The range that a topic began with, as the shard that has it holds it.
metadata::range range_of(metadata_plane& on, const model::topic_id& topic) {
    std::optional<metadata::range> found;
    const auto ring = on.on(0, [&] { return on.requests(0).routes(); });
    const auto group = ring.group_of(model::key_hash(topic));
    const auto shard = ring.shard_of(group);
    on.on(shard, [&] {
        on.at(shard).machine().objects(group)->ranges.each(
          std::nullopt, [&](const auto&, const metadata::range& of) {
              if (of.topic == topic) found = of;
              return !found;
          });
    });
    BOOST_REQUIRE(found);
    return *found;
}
command_outcome
step(metadata_plane& on, std::uint32_t asks, const metadata::step_body& what) {
    return on.on(
      asks, [&on, asks, what] { return on.requests(asks).step(what); });
}

seastar::future<command_outcome> create(
  metadata_plane& on,
  std::uint32_t shard,
  metadata::topic_creation what,
  metadata::proposal_terms terms = {}) {
    return on.asked(
      shard, [&on, shard, what = std::move(what), terms]() mutable {
          return on.requests(shard).create(std::move(what), terms);
      });
}
template<typename Body>
command_outcome change(
  metadata_plane& on,
  std::uint32_t shard,
  Body body,
  std::optional<model::command_id> id = std::nullopt) {
    const auto request = id.value_or(identity<model::command_id>(ids));
    return on.on(shard, [&on, shard, request, body]() mutable {
        return on.requests(shard).change(request, std::move(body));
    });
}
template<typename Key>
std::optional<metadata::topic>
find(metadata_plane& on, std::uint32_t shard, Key key) {
    auto found = on.on(shard, [&on, shard, key]() mutable {
        if constexpr (std::same_as<Key, model::topic_id>)
            return on.requests(shard).find(key);
        else
            return on.requests(shard).find(std::nullopt, key);
    });
    BOOST_REQUIRE(found);
    return std::move(*found);
}
// What the state of every shard is planned for, as the ledger has it and as it
// is. No shard is planned for more than it has.
std::pair<metadata::planned_load, metadata::planned_load>
planned(metadata_plane& on, bool fits = true) {
    on.settle();
    metadata::planned_load held;
    std::vector<std::pair<std::uint64_t, std::uint64_t>> rooms;
    for (std::uint32_t shard = 0; shard != on.shards(); ++shard)
        on.on(shard, [&] {
            const auto& machine = on.at(shard).machine();
            held += machine.planned();
            // What is there already is in the plan.
            BOOST_CHECK_GE(
              machine.planned().own, machine.state().held().value());
            rooms.emplace_back(
              machine.state().most_planned().value(), machine.planned().own);
        });
    const auto many = std::max<std::uint64_t>(rooms.size(), 1);
    for (const auto& [room, own] : rooms)
        BOOST_CHECK(!fits || own + (held.shared + many - 1) / many <= room);
    const auto ledger = on.on(
      0, [&on] { return on.requests(0).ledger()->planned(); });
    return {ledger, held};
}
void agrees(metadata_plane& on) {
    const auto [ledger, held] = planned(on);
    BOOST_CHECK(ledger == held);
}
std::uint64_t left(metadata_plane& on, std::uint32_t of) {
    on.settle();
    return on.on(
      0, [&on, of] { return on.requests(0).ledger()->left(of).value(); });
}
// What one more topic takes of the shard that has its name.
std::uint64_t one_topic(const metadata_plane& on) {
    const auto load = metadata::creation_plan(
      model::topic_policy::make(model::standard_topic_policy).value(),
      on.shards());
    return load.own + (load.shared + on.shards() - 1) / on.shards();
}
std::uint32_t shard_of(metadata_plane& on, const model::topic_name& name) {
    return on.on(0, [&on, &name] {
        const auto& routes = on.requests(0).routes();
        return routes.shard_of(routes.group_of(
          model::key_hash(model::name_key{on.at(0).default_tenant(), name})));
    });
}
// A creation of a name that the shard has.
metadata::topic_creation
creation_on(metadata_plane& on, std::uint32_t shard, const std::string& base) {
    for (int i = 0;; ++i) {
        auto what = creation(base + std::to_string(i));
        if (shard_of(on, what.name) == shard) return what;
    }
}
constexpr std::array<std::uint16_t, 3> broker_sizes{1, 2, 4};
} // namespace

namespace {
using named_fields = std::vector<std::pair<model::policy_field, std::uint64_t>>;
constexpr std::uint64_t a_minute = 60'000'000'000, an_hour = 60 * a_minute,
                        a_day = 24 * an_hour;
metadata::topic_alteration alteration(
  const model::topic_id& topic,
  std::uint64_t seen,
  const named_fields& fields) {
    metadata::topic_alteration of{
      .request = identity<model::command_id>(ids),
      .topic = topic,
      .expected = model::policy_version::make(seen).value()};
    for (const auto& [field, number] : fields)
        of.policy.name(field, number);
    return of;
}
seastar::future<metadata::alteration_outcome> altering(
  metadata_plane& on,
  std::uint32_t shard,
  metadata::topic_alteration what,
  metadata::proposal_terms terms = {}) {
    return on.asked(
      shard, [&on, shard, terms, what = std::move(what)]() mutable {
          return on.requests(shard).alter(std::move(what), terms);
      });
}
metadata::altered_policy alter(
  metadata_plane& on, std::uint32_t shard, metadata::topic_alteration what) {
    const auto told = on.run(altering(on, shard, std::move(what)));
    BOOST_REQUIRE(told);
    return *told;
}
void is(
  const metadata::altered_policy& told,
  metadata_result result,
  std::uint64_t number) {
    BOOST_CHECK_EQUAL(
      static_cast<int>(told.answer.result), static_cast<int>(result));
    BOOST_CHECK_EQUAL(told.answer.number(), number);
}
// The step that carries a topic's policy to its range.
void carry(metadata_plane& on, std::uint32_t asks, const model::topic_id& id) {
    const auto topic = find(on, asks, id).value();
    const auto range = range_of(on, id);
    BOOST_CHECK(
      metadata::next_step(topic.state, topic.policy_version, range)
      == metadata::workflow_step::update_range_policy);
    const auto told = step(
      on,
      asks,
      metadata::update_range_policy{
        range.id, topic.policy_version, topic.policy});
    BOOST_CHECK(result_of(told) == metadata_result::applied);
    BOOST_CHECK_EQUAL(told->number(), topic.policy_version.value());
}
} // namespace

// Whichever shard is asked, a request is done on the one that has its key, and
// every shard then finds the same.
SEASTAR_THREAD_TEST_CASE(any_shard_same_answer) {
    for (const auto shards : broker_sizes) {
        metadata_plane on{{.shards = shards}};
        on.start();
        for (std::uint32_t asks = 0; asks != shards; ++asks) {
            const auto what = creation("orders" + std::to_string(asks));
            const auto made = on.run(create(on, asks, what));
            BOOST_REQUIRE(result_of(made) == metadata_result::applied);
            BOOST_CHECK(metadata_plane::committed_in == on.runs());
            const auto id = made->topic();
            // A copy of the request, and another for the name, from anywhere.
            for (std::uint32_t other = 0; other != shards; ++other) {
                const auto again = on.run(create(on, other, what));
                BOOST_CHECK(result_of(again) == metadata_result::same_request);
                BOOST_CHECK(again->topic() == id);
                BOOST_CHECK(
                  result_of(on.run(
                    create(on, other, creation(std::string{what.name.text()}))))
                  == metadata_result::name_taken);
                const auto by_id = find(on, other, id);
                const auto by_name = find(on, other, what.name);
                BOOST_REQUIRE(by_id && by_name);
                BOOST_CHECK(*by_id == *by_name);
                BOOST_CHECK(by_id->state == model::topic_state::active);
            }
            const auto last = shards - 1 - asks;
            const auto sealing = change(
              on, last, metadata::seal_topic{id, epoch(1), {}});
            BOOST_CHECK(result_of(sealing) == metadata_result::applied);
            BOOST_CHECK_EQUAL(sealing->number(), 2U);
            BOOST_CHECK(
              result_of(
                change(on, asks, metadata::delete_topic{id, epoch(1), {}}))
              == metadata_result::stale_epoch);
            const auto range = range_of(on, id).id;
            BOOST_CHECK(
              result_of(step(on, asks, metadata::topic_sealed{id}))
              == metadata_result::illegal_transition);
            BOOST_CHECK(
              result_of(step(on, last, metadata::seal_range{range}))
              == metadata_result::applied);
            BOOST_CHECK(
              result_of(step(on, asks, metadata::topic_sealed{id}))
              == metadata_result::applied);
            BOOST_CHECK(
              result_of(
                change(on, last, metadata::delete_topic{id, epoch(3), {}}))
              == metadata_result::applied);
            BOOST_CHECK(!find(on, asks, what.name));
            BOOST_CHECK(
              result_of(step(on, asks, metadata::delete_range{range}))
              == metadata_result::applied);
            BOOST_CHECK(
              result_of(step(on, last, metadata::purge_topic{id}))
              == metadata_result::applied);
            BOOST_CHECK(!find(on, asks, id));
            BOOST_CHECK(
              result_of(
                change(on, asks, metadata::seal_topic{id, epoch(1), {}}))
              == metadata_result::not_found);
        }
    }
}

// With one unit between any two shards, sixty-four creations from each at once,
// every one of which asks another shard while it is asked: all are answered.
SEASTAR_THREAD_TEST_CASE(requests_wait_for_installs) {
    for (const std::uint64_t seed : {1U, 2U, 3U}) {
        metadata_plane on{
          {.shards = 4, .seed = seed, .state = byte_count{16_MiB}}};
        on.start();
        std::vector<seastar::future<command_outcome>> asked;
        for (std::uint32_t shard = 0; shard != 4; ++shard)
            on.on(shard, [&on, &asked, shard] {
                for (int i = 0; i != 64; ++i)
                    asked.push_back(on.requests(shard).create(creation(
                      "t" + std::to_string(i) + "-" + std::to_string(shard))));
            });
        for (auto& one : asked) {
            const auto told = on.run(std::move(one));
            BOOST_CHECK(result_of(told) == metadata_result::applied);
        }
        agrees(on);
    }
}

// What the request says wrong is answered where it is asked, with nothing
// written; one that is only to be validated is answered after every check, and
// changes nothing.
SEASTAR_THREAD_TEST_CASE(a_creation_is_checked_whole) {
    metadata_plane on{{.shards = 2}};
    on.start();
    const auto before = planned(on).first;
    auto what = creation("orders");
    what.note.reason = std::string(257, 'r');
    auto told = on.run(create(on, 0, what));
    BOOST_CHECK(result_of(told) == metadata_result::out_of_range);
    BOOST_CHECK_EQUAL(told->number(), 256U);
    what.note = {.reason = {}, .by = std::string(65, 'b')};
    told = on.run(create(on, 1, what));
    BOOST_CHECK(result_of(told) == metadata_result::out_of_range);
    BOOST_CHECK_EQUAL(told->number(), 64U);
    what = creation("orders");
    what.policy.name(model::policy_field::maximum_batch_bytes, 2_MiB);
    told = on.run(create(on, 1, what));
    BOOST_CHECK(result_of(told) == metadata_result::invalid_policy);
    BOOST_CHECK_EQUAL(
      told->number(),
      static_cast<std::uint64_t>(model::policy_field::maximum_batch_bytes));
    what = creation("orders");
    what.validate_only = true;
    for (std::uint32_t shard = 0; shard != 2; ++shard) {
        told = on.run(create(on, shard, what));
        BOOST_CHECK(result_of(told) == metadata_result::applied);
        BOOST_CHECK(told->topic().is_nil());
    }
    BOOST_CHECK(!find(on, 0, what.name));
    BOOST_CHECK(planned(on).first == before);
    // One that is there is told of, whether it is only asked or not.
    BOOST_CHECK(
      result_of(on.run(create(on, 0, creation("orders"))))
      == metadata_result::applied);
    BOOST_CHECK(
      result_of(on.run(create(on, 1, what))) == metadata_result::name_taken);
    // What the request did not name is the broker's default.
    what = creation("short");
    what.policy.name(model::policy_field::retention_time, 86'400'000'000'000);
    BOOST_CHECK(
      result_of(on.run(create(on, 1, what))) == metadata_result::applied);
    const auto made = find(on, 0, what.name);
    BOOST_REQUIRE(made);
    auto expected = model::standard_topic_policy;
    expected.name(model::policy_field::retention_time, 86'400'000'000'000);
    BOOST_CHECK(made->policy.values() == expected);
    // A tenant that the request names has its own names.
    const auto tenant = identity<model::tenant_id>(ids);
    what = creation("orders");
    what.tenant = tenant;
    told = on.run(create(on, 0, what));
    BOOST_CHECK(result_of(told) == metadata_result::applied);
    const auto theirs = on.on(
      1, [&] { return on.requests(1).find(tenant, what.name); });
    BOOST_REQUIRE(theirs && *theirs);
    BOOST_CHECK((*theirs)->id == told->topic());
    BOOST_CHECK(find(on, 1, what.name)->id != told->topic());
}

// What no request has, a caller may still leave empty: it is told so, on any
// shard, whether or not there is anything to do.
SEASTAR_THREAD_TEST_CASE(what_is_left_empty_is_refused) {
    metadata_plane on{{.shards = 2}};
    on.start();
    const auto refused = [](const command_outcome& told) {
        return result_of(told) == metadata_result::out_of_range
               && told->number() == 1;
    };
    const auto made = on.run(create(on, 0, creation("orders")));
    BOOST_REQUIRE(result_of(made) == metadata_result::applied);
    for (std::uint32_t shard = 0; shard != 2; ++shard) {
        auto what = creation("empty");
        what.request = {};
        BOOST_CHECK(refused(on.run(create(on, shard, what))));
        what = creation("empty");
        what.tenant = model::tenant_id{};
        BOOST_CHECK(refused(on.run(create(on, shard, what))));
        // Before the topic was sealed and after it.
        const metadata::seal_topic seal{made->topic(), epoch(1), {}};
        BOOST_CHECK(refused(change(on, shard, seal, model::command_id{})));
        BOOST_CHECK(refused(
          change(on, shard, metadata::seal_topic{made->topic(), {}, {}})));
        BOOST_CHECK(
          result_of(change(on, shard, seal)) == metadata_result::applied);
        BOOST_CHECK(refused(
          change(on, shard, metadata::seal_topic{made->topic(), {}, {}})));
        BOOST_CHECK(refused(
          change(on, shard, metadata::delete_topic{made->topic(), {}, {}})));
    }
}

// What clients ask of a range and of producers is done where each lies, from
// any shard.
SEASTAR_THREAD_TEST_CASE(ranges_and_producers_from_any_shard) {
    for (const auto shards : broker_sizes) {
        metadata_plane on{{.shards = shards}};
        on.start();
        const auto made = on.run(create(on, 0, creation("orders")));
        BOOST_REQUIRE(result_of(made) == metadata_result::applied);
        const auto now = [&] { return range_of(on, made->topic()); };
        const auto fresh = [&] { return identity<model::segment_id>(ids); };
        const auto last = shards - 1U;
        const auto done =
          [&](std::uint32_t asks, const metadata::step_body& body) {
              BOOST_REQUIRE(
                result_of(step(on, asks, body)) == metadata_result::applied);
          };
        done(0, metadata::testing::opening(now(), fresh()));
        done(last, metadata::testing::rolling(now(), 7, fresh()));
        const auto id = now().id;
        const auto offset = metadata::testing::offset;
        // A copy of it, from elsewhere, is told how the range stands.
        const metadata::trim_range trim{id, offset(5), {"why", "who"}};
        const auto request = identity<model::command_id>(ids);
        for (const auto asks : {0U, last}) {
            const auto told = change(on, asks, trim, request);
            BOOST_CHECK(result_of(told) == metadata_result::applied);
            BOOST_CHECK_EQUAL(told->number(), 5U);
        }
        BOOST_REQUIRE_EQUAL(now().records.size(), 1U);
        BOOST_CHECK(now().records[0].command == request);
        BOOST_CHECK_EQUAL(now().records[0].by, "who");
        const metadata::declare_lost lost{
          id, {}, {{offset(0), now().segments[0].segment}}};
        BOOST_CHECK(
          result_of(change(on, last, lost)) == metadata_result::applied);
        BOOST_CHECK(now().segments[0].state == metadata::closed_state::lost);
        done(0, metadata::testing::sealing_active(now(), 1));
        // Named in any order, by whoever chose them.
        const metadata::declare_lost both{
          id,
          {},
          {{offset(7), now().segments[1].segment},
           {offset(0), now().segments[0].segment}}};
        BOOST_CHECK(result_of(change(on, 0, both)) == metadata_result::applied);
        BOOST_CHECK(now().segments[1].state == metadata::closed_state::lost);
        BOOST_CHECK(
          result_of(change(on, last, metadata::trim_range{id, offset(7), {}}))
          == metadata_result::applied);
        BOOST_CHECK(
          result_of(step(on, last, metadata::segments_deleted{id, offset(7)}))
          == metadata_result::applied);
        BOOST_CHECK_EQUAL(now().segments.size(), 1U);
        BOOST_CHECK(
          result_of(step(on, 0, metadata::expire_segments{id, offset(8)}))
          == metadata_result::stale_epoch);
        // What no command can say is told before any is made.
        const auto bound = [&](const metadata::change_body& body) {
            const auto told = std::visit(
              [&](const auto& one) { return change(on, last, one); }, body);
            BOOST_CHECK(result_of(told) == metadata_result::out_of_range);
            return told->number();
        };
        BOOST_CHECK_EQUAL(bound(metadata::declare_lost{id, {}, {}}), 1U);
        metadata::declare_lost many{id, {}, {}};
        many.segments.resize(metadata::lost_segments_max + 1);
        BOOST_CHECK_EQUAL(bound(many), metadata::lost_segments_max);
        BOOST_CHECK_EQUAL(
          bound(
            metadata::declare_lost{
              id,
              {},
              {{offset(9), fresh()},
               {offset(3), fresh()},
               {offset(9), fresh()}}}),
          9U);
        BOOST_CHECK_EQUAL(
          bound(
            metadata::trim_range{id, offset(8), {std::string(257, 'r'), {}}}),
          metadata::reason_bytes_max);

        const auto begin =
          [&](std::uint32_t asks, const metadata::producer_start& what) {
              return on.on(asks, [&on, asks, what] {
                  return on.requests(asks).begin_producer(what);
              });
          };
        const auto first = model::producer_epoch::make(1).value();
        for (std::uint32_t asks = 0; asks != shards; ++asks) {
            const auto other = shards - 1 - asks;
            const auto begun = begin(asks, {});
            BOOST_REQUIRE(result_of(begun.outcome) == metadata_result::applied);
            BOOST_CHECK(begun.outcome->init() == metadata::producer_init::made);
            BOOST_CHECK(!begun.producer.is_nil());
            const metadata::producer_start again{
              .producer = begun.producer, .tenant = {}, .expected = first};
            for (const auto how :
                 {metadata::producer_init::bumped,
                  metadata::producer_init::repeated}) {
                const auto raised = begin(other, again);
                BOOST_CHECK(raised.producer == begun.producer);
                BOOST_CHECK(raised.outcome->init() == how);
                BOOST_CHECK_EQUAL(raised.outcome->number(), 2U);
                BOOST_CHECK(raised.outcome->last_epoch() == first);
            }
            auto stranger = again;
            stranger.tenant = identity<model::tenant_id>(ids);
            BOOST_CHECK(
              result_of(begin(asks, stranger).outcome)
              == metadata_result::unknown_producer);
            const auto closed = [&](std::uint64_t epoch) {
                const metadata::producer_at one{
                  begun.producer, model::producer_epoch::make(epoch).value()};
                const auto told = on.on(asks, [&on, asks, one] {
                    return on.requests(asks).close_producer(one);
                });
                BOOST_CHECK(result_of(told) == metadata_result::applied);
                return told->number();
            };
            BOOST_CHECK_EQUAL(closed(1), 0U);
            BOOST_CHECK_EQUAL(closed(2), 1U);
            BOOST_CHECK_EQUAL(closed(2), 0U);
            BOOST_CHECK(
              result_of(begin(other, again).outcome)
              == metadata_result::unknown_producer);
            // An epoch of none, and one that no producer has.
            BOOST_CHECK(
              result_of(begin(asks, {.expected = first}).outcome)
              == metadata_result::out_of_range);
            BOOST_CHECK(
              result_of(begin(
                          asks,
                          {.producer = begun.producer,
                           .expected = model::producer_epoch{}})
                          .outcome)
              == metadata_result::out_of_range);
        }
        BOOST_CHECK_EQUAL(on.decisions, 4U);
        agrees(on);
    }
}

// Creations that meet at the ledger's end, from every shard: as many are let in
// as fit, on the shard that has each and in all the others, and the rest are
// told what they needed and what was left. The fewer the vnodes, the sooner one
// shard is full, with room in the others.
SEASTAR_THREAD_TEST_CASE(creations_never_pass_the_ledger) {
    for (const auto shards : broker_sizes)
        for (const std::uint32_t ring : {8U, 2U, 1U})
            for (const std::uint64_t seed : {1U, 2U}) {
                metadata_plane on{
                  {.shards = shards, .ring = ring, .units = 4, .seed = seed}};
                on.start();
                const auto most = shards * (left(on, 0) / one_topic(on)) + 10;
                std::vector<metadata::topic_creation> whats;
                std::vector<seastar::future<command_outcome>> asked;
                for (std::uint64_t i = 0; i != most; ++i) {
                    whats.push_back(creation("other" + std::to_string(i)));
                    asked.push_back(create(
                      on, static_cast<std::uint32_t>(i % shards), whats[i]));
                }
                std::uint64_t made = 0;
                std::vector<metadata::topic_creation> refused;
                for (std::uint64_t i = 0; i != most; ++i) {
                    const auto told = on.run(std::move(asked[i]));
                    if (result_of(told) == metadata_result::applied) {
                        ++made;
                        continue;
                    }
                    BOOST_CHECK(
                      told->result == metadata_result::metadata_exhausted);
                    BOOST_CHECK_GT(told->number(), told->left());
                    refused.push_back(whats[i]);
                }
                BOOST_CHECK_GT(made, 0U);
                BOOST_CHECK(!refused.empty());
                agrees(on);
                // None of those would fit now, whoever asks.
                for (auto& what : refused) {
                    what.validate_only = true;
                    const auto told = on.run(create(on, shards - 1U, what));
                    BOOST_CHECK(
                      result_of(told) == metadata_result::metadata_exhausted);
                }
                agrees(on);
            }
}

// Names that all lie on one shard fill what it has for its own, and those of
// another are still let in: each needs a little of the first one too.
SEASTAR_THREAD_TEST_CASE(a_full_shard_stops_its_own_names_alone) {
    metadata_plane on{{.shards = 4, .units = 4}};
    on.start();
    const auto fill = [&on](std::uint32_t shard, unsigned most) {
        for (unsigned made = 0;; ++made) {
            auto what = creation_on(
              on, shard, "t" + std::to_string(made) + "-");
            // The fewest segments, so that most of a topic is on its shard.
            what.policy.name(
              model::policy_field::segment_lifetime, 86'400'000'000'000);
            what.policy.name(
              model::policy_field::retention_time, 86'400'000'000'000);
            const auto told = on.run(create(on, 0, what));
            if (made == most) return made;
            if (result_of(told) != metadata_result::applied) {
                BOOST_CHECK(
                  told->result == metadata_result::metadata_exhausted);
                BOOST_CHECK_GT(told->number(), told->left());
                return made;
            }
        }
    };
    BOOST_CHECK_GT(fill(0, UINT32_MAX), 40U);
    BOOST_CHECK_EQUAL(fill(1, 10), 10U);
    agrees(on);
}

// At the ledger's end too, many creations of one name at once are answered by
// what becomes of the name: one makes it, copies of its request find it, and
// others find it taken; and so is one of a name that is there.
SEASTAR_THREAD_TEST_CASE(creations_of_one_name) {
    for (const auto shards : broker_sizes) {
        // The first shard has every topic.
        const metadata_plane::options how{
          .shards = shards, .ring = 1, .units = 4};
        const auto fill = [](metadata_plane& on, unsigned most) {
            unsigned made = 0;
            while (made != most
                   && result_of(on.run(create(
                        on, 0, creation("before" + std::to_string(made)))))
                        == metadata_result::applied)
                ++made;
            return made;
        };
        unsigned fit = 0;
        {
            metadata_plane on{how};
            on.start();
            fit = fill(on, UINT32_MAX);
        }
        BOOST_REQUIRE_GT(fit, 1U);
        // There is room for one.
        metadata_plane on{how};
        on.start();
        fill(on, fit - 1);
        const auto what = creation("wanted");
        std::vector<seastar::future<command_outcome>> same, others;
        for (std::uint32_t i = 0; i != 15; ++i) {
            same.push_back(create(on, i % shards, what));
            others.push_back(create(on, (i + 1) % shards, creation("wanted")));
        }
        std::set<std::string> topics;
        std::uint64_t made = 0;
        const auto look = [&](seastar::future<command_outcome>& one) {
            const auto told = on.run(std::move(one));
            const auto result = result_of(told);
            BOOST_CHECK(
              result == metadata_result::applied
              || result == metadata_result::same_request
              || result == metadata_result::name_taken);
            made += result == metadata_result::applied ? 1 : 0;
            if (result != metadata_result::name_taken) {
                const auto id = told->topic();
                topics.emplace(id.bytes().begin(), id.bytes().end());
            }
        };
        for (auto& one : same)
            look(one);
        for (auto& one : others)
            look(one);
        BOOST_CHECK_EQUAL(made, 1U);
        BOOST_CHECK_EQUAL(topics.size(), 1U);
        BOOST_CHECK(
          result_of(on.run(create(on, 0, creation("before0"))))
          == metadata_result::name_taken);
        BOOST_CHECK(
          result_of(on.run(create(on, 0, creation("more"))))
          == metadata_result::metadata_exhausted);
        agrees(on);
    }
}

// While creations wait for the only unit that they have between two shards,
// what reads, ends or frees goes past them, and so it does on the shard itself.
SEASTAR_THREAD_TEST_CASE(what_frees_passes_what_grows) {
    for (const std::uint32_t asks : {0U, 1U}) {
        metadata_plane on{
          {.shards = 2,
           .state = byte_count{16_MiB},
           .write_takes = runtime::duration_of(std::chrono::milliseconds{1})}};
        on.start();
        const auto there = creation_on(on, 0, "there");
        const auto made = on.run(create(on, asks, there));
        BOOST_REQUIRE(result_of(made) == metadata_result::applied);
        std::vector<seastar::future<command_outcome>> grow;
        for (int i = 0; i != 8; ++i)
            grow.push_back(create(
              on, asks, creation_on(on, 0, "t" + std::to_string(i) + "-")));
        const auto waiting = [&grow] {
            return std::ranges::count_if(
              grow, [](const auto& one) { return !one.available(); });
        };
        BOOST_CHECK(find(on, asks, there.name));
        BOOST_CHECK_EQUAL(waiting(), 8);
        BOOST_CHECK(
          result_of(change(
            on, asks, metadata::delete_topic{made->topic(), epoch(1), {}}))
          == metadata_result::applied);
        BOOST_CHECK_GE(waiting(), 6);
        const auto range = range_of(on, made->topic()).id;
        BOOST_CHECK(
          result_of(step(on, asks, metadata::delete_range{range}))
          == metadata_result::applied);
        BOOST_CHECK(
          result_of(step(on, asks, metadata::purge_topic{made->topic()}))
          == metadata_result::applied);
        BOOST_CHECK_GE(waiting(), 3);
        for (auto& one : grow) {
            const auto told = on.run(std::move(one));
            BOOST_CHECK(result_of(told) == metadata_result::applied);
        }
    }
}

// The same of what the broker does by itself: rolls that wait for the only unit
// that steps which add have do not keep back a seal, whichever shard asks.
SEASTAR_THREAD_TEST_CASE(a_seal_passes_rolls_that_wait) {
    using metadata::testing::opening;
    for (const std::uint32_t asks : {0U, 1U}) {
        metadata_plane on{
          {.shards = 2,
           .state = byte_count{16_MiB},
           .write_takes = runtime::duration_of(std::chrono::milliseconds{1})}};
        on.start();
        metadata::testing::draws ids{5};
        const auto segment = [&ids] {
            return metadata::testing::identity<model::segment_id>(ids);
        };
        const auto step = [&](metadata::step_body what) {
            return on.asked(asks, [&on, asks, what = std::move(what)] {
                return on.requests(asks).step(what);
            });
        };
        std::vector<metadata::range> ranges;
        for (int i = 0; i != 9; ++i) {
            const auto made = on.run(
              create(on, 0, creation_on(on, 0, "t" + std::to_string(i) + "-")));
            BOOST_REQUIRE(result_of(made) == metadata_result::applied);
        }
        const auto look = [&] {
            ranges.clear();
            on.on(0, [&] {
                for (std::uint32_t number = 0; number < 256; number += 2)
                    if (
                      const auto* there = on.at(0).machine().objects(
                        {raft::group_kind::vnode, number}))
                        there->ranges.each(
                          std::nullopt, [&](const auto&, const auto& of) {
                              ranges.push_back(of);
                              return true;
                          });
            });
        };
        look();
        BOOST_REQUIRE_EQUAL(ranges.size(), 9U);
        BOOST_CHECK(
          result_of(on.run(step(opening(ranges[0], segment()))))
          == metadata_result::applied);
        look();
        const auto open = *std::ranges::find_if(
          ranges, [](const auto& of) { return of.active.has_value(); });
        std::vector<seastar::future<command_outcome>> grow;
        for (const auto& of : ranges)
            if (!of.active) grow.push_back(step(opening(of, segment())));
        BOOST_REQUIRE_EQUAL(grow.size(), 8U);
        const auto waiting = [&grow] {
            return std::ranges::count_if(
              grow, [](const auto& one) { return !one.available(); });
        };
        BOOST_CHECK(
          result_of(on.run(step(metadata::testing::sealing_active(open, 5))))
          == metadata_result::applied);
        BOOST_CHECK_GE(waiting(), 6);
        BOOST_CHECK(
          result_of(on.run(step(metadata::seal_range{open.id})))
          == metadata_result::applied);
        BOOST_CHECK_GE(waiting(), 4);
        for (auto& one : grow) {
            const auto told = on.run(std::move(one));
            BOOST_CHECK(result_of(told) == metadata_result::applied);
        }
        look();
        BOOST_CHECK_EQUAL(
          std::ranges::count_if(
            ranges, [](const auto& of) { return of.active.has_value(); }),
          8);
    }
}

// A range that rolls for long enough fills its journal, which then has the
// group snapshotted by itself, segments and all, and goes on in the files that
// it gets back. A start makes the same range of the snapshot and what came
// after it.
SEASTAR_THREAD_TEST_CASE(rolls_go_on_past_the_journals_end) {
    metadata_plane on{{.ring = 1, .state = byte_count{16_MiB}}};
    on.start();
    const auto made = on.run(create(on, 0, creation("orders")));
    BOOST_REQUIRE(result_of(made) == metadata_result::applied);
    const auto now = [&] { return range_of(on, made->topic()); };
    const auto segment = [] { return identity<model::segment_id>(ids); };
    const auto goes = [&](const metadata::step_body& what) {
        BOOST_REQUIRE(result_of(step(on, 0, what)) == metadata_result::applied);
    };
    // Of the newest snapshot, the command that it is of.
    const auto snapshotted = [&] {
        return on.on(0, [&]() -> std::uint64_t {
            const auto group = on.at(0).log()->group(
              {raft::group_kind::vnode, 0});
            const auto held = group ? (*group)->snapshot() : std::nullopt;
            return held ? held->snapshot.last_index.value() : 0;
        });
    };
    goes(metadata::testing::opening(now(), segment()));
    std::set<std::uint64_t> snapshots;
    std::uint32_t rolls = 0;
    for (; snapshots.size() != 3 && rolls != 20'000; ++rolls) {
        goes(metadata::testing::rolling(now(), 5, segment()));
        const auto held = now();
        goes(metadata::testing::sealing(held, held.segments.back()));
        if (const auto at = snapshotted()) snapshots.insert(at);
    }
    BOOST_CHECK_EQUAL(snapshots.size(), 3U);
    BOOST_TEST_MESSAGE(rolls << " rolls, 3 snapshots");
    const auto before = now();
    BOOST_CHECK_EQUAL(before.segments.size(), rolls);
    for (int life = 0; life != 2; ++life) {
        on.close();
        on.start();
        BOOST_CHECK(now() == before);
    }
    goes(metadata::testing::rolling(now(), 5, segment()));
    on.close();
}

// Whichever shard is asked, a deadline tells on which side of its acceptance it
// ended the wait for a command.
SEASTAR_THREAD_TEST_CASE(a_deadline_on_either_side) {
    using ms = std::chrono::milliseconds;
    for (const std::uint32_t asks : {0U, 1U})
        for (const bool may_leave : {false, true}) {
            metadata_plane on{
              {.shards = 2, .write_takes = runtime::duration_of(ms{10})}};
            on.start();
            seastar::abort_source leaves;
            const auto terms = [&](ms from_now) {
                return on.on(asks, [&] {
                    return metadata::proposal_terms{
                      .abort = may_leave ? &leaves : nullptr,
                      .deadline
                      = runtime::deadlines_handle{on.world().deadlines()}
                          .now()
                          .checked_add(runtime::duration_of(from_now))};
                });
            };
            const auto what = creation_on(on, 0, "orders");
            const auto before = planned(on).first;
            // It is accepted, and its write takes longer.
            auto first = create(on, asks, what, terms(ms{5}));
            // Another waits for the only unit until its own.
            auto second = create(
              on, asks, creation_on(on, 0, "others"), terms(ms{2}));
            const auto told = on.run(std::move(first));
            BOOST_REQUIRE(!told);
            BOOST_CHECK(
              told.error() == proposer_outcome::timed_out_after_acceptance);
            const auto timed_out = [&] {
                return on.on(asks, [&] {
                    return on.at(asks).metrics().commands_timed_out;
                });
            };
            // What it took is still its own.
            BOOST_CHECK_GT(
              on.on(
                0, [&on] { return on.requests(0).ledger()->planned().shared; }),
              before.shared);
            BOOST_CHECK(!find(on, 0, what.name));
            const auto late = on.run(std::move(second));
            BOOST_REQUIRE(!late);
            BOOST_CHECK(
              late.error() == proposer_outcome::timed_out_before_acceptance);
            BOOST_CHECK_EQUAL(timed_out(), 2U);
            // The first happens all the same.
            const auto again = on.run(create(on, asks, what));
            BOOST_CHECK(result_of(again) == metadata_result::same_request);
            BOOST_CHECK(!find(on, asks, creation("others0").name));
            agrees(on);
        }
}

// Creations that wait for their turn at the ledger go when their time comes,
// all but the one that is being asked for; what the ledger gave goes back.
SEASTAR_THREAD_TEST_CASE(a_wait_for_the_ledger_has_an_end) {
    // One after another they would take four seconds and more.
    constexpr std::uint64_t ms = 1'000'000, hop = 10 * ms;
    metadata_plane on{
      {.shards = 2,
       .units = 64,
       .install_units = 1,
       .state = byte_count{16_MiB},
       .hop_takes = runtime::monotonic_duration{hop}}};
    on.start();
    const auto now = [&] {
        return runtime::deadlines_handle{on.world().deadlines()}.now();
    };
    std::vector<metadata::topic_creation> whats;
    for (int i = 0; i != 64; ++i)
        whats.push_back(creation_on(on, 1, "t" + std::to_string(i) + "-"));
    std::vector<seastar::future<command_outcome>> asked;
    const auto deadline = on.on(1, now)
                            .checked_add(runtime::monotonic_duration{10 * hop})
                            .value();
    on.on(1, [&] {
        for (const auto& what : whats)
            asked.push_back(
              on.requests(1).create(what, {.deadline = deadline}));
    });
    std::uint64_t late = 0;
    for (auto& one : asked) {
        const auto told = on.run(std::move(one));
        if (
          !told
          && told.error() == proposer_outcome::timed_out_before_acceptance)
            ++late;
    }
    BOOST_CHECK_GT(late, 32U);
    BOOST_CHECK_LT(
      on.on(1, now).nanoseconds(), deadline.nanoseconds() + 10 * hop);
    agrees(on);
}

// Calls are answered as closed until every shard serves, and those of clients
// again from the first moment of a stop, whatever their caller says; the
// broker's own steps go on until the shards close.
SEASTAR_THREAD_TEST_CASE(calls_are_taken_between_start_and_stop) {
    metadata_plane on{
      {.shards = 2,
       .write_takes = runtime::duration_of(std::chrono::milliseconds{1})}};
    seastar::abort_source gone;
    gone.request_abort();
    const auto closed = [](const auto& told) {
        return !told
               && told.error() == proposer_outcome::closed_before_acceptance;
    };
    std::vector<command_outcome> early;
    on.before_open = [&] {
        for (std::uint32_t shard = 0; shard != 2; ++shard)
            early.push_back(on.run(create(on, shard, creation("early"))));
        // One shard is open, and the one that has the name is not yet.
        on.on(1, [&] { on.at(1).open(); });
        early.push_back(on.run(create(on, 1, creation_on(on, 0, "early"))));
    };
    on.start();
    BOOST_CHECK_EQUAL(early.size(), 3U);
    BOOST_CHECK(std::ranges::all_of(early, closed));
    // One whose caller has gone already does not begin.
    const auto left = creation_on(on, 0, "left");
    for (const std::uint32_t asks : {0U, 1U}) {
        const auto told = on.run(create(on, asks, left, {.abort = &gone}));
        BOOST_REQUIRE(!told);
        BOOST_CHECK(
          told.error() == proposer_outcome::aborted_before_acceptance);
        BOOST_CHECK(!find(on, asks, left.name));
    }
    const auto what = creation_on(on, 0, "orders");
    const auto made = on.run(create(on, 1, what));
    BOOST_REQUIRE(result_of(made) == metadata_result::applied);
    BOOST_REQUIRE(
      result_of(
        change(on, 1, metadata::seal_topic{made->topic(), epoch(1), {}}))
      == metadata_result::applied);
    std::vector<seastar::future<command_outcome>> waiting;
    for (int i = 0; i != 4; ++i)
        waiting.push_back(
          create(on, 1, creation_on(on, 0, "t" + std::to_string(i) + "-")));
    on.stop_requests();
    for (const auto* abort :
         {static_cast<seastar::abort_source*>(nullptr), &gone})
        BOOST_CHECK(closed(on.run(create(
          on,
          0,
          creation("late"),
          {.abort = const_cast<seastar::abort_source*>(abort)}))));
    BOOST_CHECK(
      result_of(
        step(on, 1, metadata::seal_range{range_of(on, made->topic()).id}))
      == metadata_result::applied);
    BOOST_CHECK(
      result_of(step(on, 1, metadata::topic_sealed{made->topic()}))
      == metadata_result::applied);
    on.close();
    // Of those only the one that was under way may have gone on.
    std::vector<command_outcome> ended;
    for (auto& one : waiting)
        ended.push_back(on.run(std::move(one)));
    BOOST_CHECK_GE(std::ranges::count_if(ended, closed), 3);
}

// The ledger's sum is made again of the state by each start.
SEASTAR_THREAD_TEST_CASE(a_start_finds_the_ledger_again) {
    for (const auto shards : broker_sizes) {
        metadata_plane on{{.shards = shards, .units = 4}};
        on.start();
        for (std::uint32_t i = 0; i != 4; ++i)
            BOOST_REQUIRE(
              result_of(on.run(
                create(on, i % shards, creation("t" + std::to_string(i)))))
              == metadata_result::applied);
        const auto before = planned(on);
        const auto room = left(on, 0);
        on.close();
        on.start();
        BOOST_CHECK(planned(on) == before);
        BOOST_CHECK(before.first == before.second);
        BOOST_CHECK_EQUAL(left(on, 0), room);
    }
}

// A start with less memory than the topics are planned for goes on with all of
// them, and lets none in until it has more.
SEASTAR_THREAD_TEST_CASE(a_start_with_less_memory_lets_none_in) {
    metadata_plane on{{.shards = 2, .units = 4}};
    on.start();
    std::vector<model::topic_id> topics;
    for (std::uint32_t i = 0; i != 4; ++i) {
        const auto made = on.run(
          create(on, i % 2, creation("t" + std::to_string(i))));
        BOOST_REQUIRE(result_of(made) == metadata_result::applied);
        topics.push_back(made->topic());
    }
    const auto before = planned(on);
    on.close();
    on.give(byte_count{192_KiB});
    on.start();
    BOOST_CHECK(planned(on, false) == before);
    for (const std::uint32_t shard : {0U, 1U})
        BOOST_CHECK_EQUAL(left(on, shard), 0U);
    // What makes one of them hold more is refused too, and what makes it hold
    // less is not: it is the way out.
    const auto less = [&](std::uint64_t seen, const named_fields& fields) {
        auto ask = alteration(topics[0], seen, fields);
        ask.may_expire_data = true;
        return alter(on, 1, ask);
    };
    using enum model::policy_field;
    BOOST_CHECK(
      less(1, {{segment_lifetime, 30 * a_minute}}).answer.result
      == metadata_result::metadata_exhausted);
    is(less(1, {{retry_depth, 4}}), metadata_result::applied, 2);
    is(less(2, {{retention_time, a_day}}), metadata_result::applied, 3);
    BOOST_CHECK(planned(on, false) == before);
    carry(on, 0, topics[0]);
    BOOST_CHECK_LT(planned(on, false).first.shared, before.first.shared);
    const auto refused = on.run(create(on, 1, creation("more")));
    BOOST_CHECK(result_of(refused) == metadata_result::metadata_exhausted);
    BOOST_CHECK_EQUAL(refused->left(), 0U);
    for (std::uint32_t i = 0; i != 4; ++i) {
        BOOST_CHECK(find(on, i % 2, topics[i]));
        BOOST_CHECK(
          result_of(
            change(on, i % 2, metadata::delete_topic{topics[i], epoch(1), {}}))
          == metadata_result::applied);
    }
    on.close();
    on.give(byte_count{1_MiB});
    on.start();
    BOOST_CHECK(
      result_of(on.run(create(on, 1, creation("more"))))
      == metadata_result::applied);
}

#if defined(SEASTAR_ENABLE_ALLOC_FAILURE_INJECTION)
// A call that is refused an allocation, where it is asked or where it is done,
// is answered so, with nothing done and nothing kept: the only unit between the
// two shards is there for the next.
SEASTAR_THREAD_TEST_CASE(a_call_without_memory_does_nothing) {
    using runtime::testing::allocation_window;
    const auto sample = std::getenv("KWAQUE_FULL_SWEEPS") != nullptr ? 0U : 40U;
    for (const std::uint16_t shards : std::array<std::uint16_t, 2>{1, 2})
        for (const bool may_leave : {false, true}) {
            std::uint64_t refusals = 0;
            const auto swept = runtime::testing::sweep_allocation_failures(
              sample, [&](allocation_window& window) {
                  metadata_plane on{{.shards = shards, .apart = false}};
                  on.start();
                  seastar::abort_source leaves;
                  const metadata::proposal_terms terms{
                    .abort = may_leave ? &leaves : nullptr};
                  // Its vnode is the first shard's, and no text of it is
                  // short enough to need no memory.
                  const std::string base
                    = "orders-of-a-customer-whose-name-is-a-long-one-";
                  auto what = creation(base);
                  for (int i = 0;
                       on.on(
                         0,
                         [&on, &what] {
                             const auto& routes = on.requests(0).routes();
                             return routes.shard_of(routes.group_of(
                               model::key_hash(
                                 model::name_key{
                                   on.at(0).default_tenant(), what.name})));
                         })
                       != 0;
                       ++i)
                      what = creation(base + std::to_string(i));
                  what.note = {
                    .reason = std::string(200, 'r'),
                    .by = std::string(60, 'b')};
                  const auto told = on.on(
                    shards - 1U, [&on, &what, &window, shards, terms] {
                        auto asked = what;
                        window.open();
                        auto answer = on.requests(shards - 1U)
                                        .create(std::move(asked), terms);
                        window.close();
                        return answer;
                    });
                  const bool applied = result_of(told)
                                       == metadata_result::applied;
                  if (!applied) {
                      ++refusals;
                      BOOST_CHECK(
                        told->result == metadata_result::metadata_exhausted);
                  }
                  BOOST_CHECK(
                    find(on, shards - 1U, what.name).has_value() == applied);
                  agrees(on);
                  BOOST_CHECK(
                    result_of(on.run(create(on, shards - 1U, what, terms)))
                    == (applied ? metadata_result::same_request : metadata_result::applied));
              });
            runtime::testing::print_sweep("a creation", swept);
            BOOST_CHECK_GT(refusals, 0U);
            BOOST_CHECK_EQUAL(swept.leaks, 0U);
        }
}

// Memory that is refused keeps a trim from being asked, and never parts it from
// its reason: the range has both or neither.
SEASTAR_THREAD_TEST_CASE(a_trim_without_memory_does_nothing) {
    using runtime::testing::allocation_window;
    const auto sample = std::getenv("KWAQUE_FULL_SWEEPS") != nullptr ? 0U : 40U;
    for (const std::uint16_t shards : std::array<std::uint16_t, 2>{1, 2}) {
        std::uint64_t refusals = 0;
        const auto swept = runtime::testing::sweep_allocation_failures(
          sample, [&](allocation_window& window) {
              metadata_plane on{{.shards = shards, .apart = false}};
              on.start();
              const auto made = on.run(create(on, 0, creation("orders")));
              BOOST_REQUIRE(result_of(made) == metadata_result::applied);
              const auto now = [&] { return range_of(on, made->topic()); };
              BOOST_REQUIRE(
                result_of(step(
                  on,
                  0,
                  metadata::testing::opening(
                    now(), identity<model::segment_id>(ids))))
                == metadata_result::applied);
              const metadata::trim_range trim{
                now().id,
                metadata::testing::offset(5),
                {std::string(200, 'r'), std::string(60, 'b')}};
              const auto request = identity<model::command_id>(ids);
              const auto told = on.on(
                shards - 1U, [&on, &trim, &window, request, shards] {
                    auto asked = trim;
                    window.open();
                    auto answer = on.requests(shards - 1U)
                                    .change(request, std::move(asked));
                    window.close();
                    return answer;
                });
              const bool applied = result_of(told) == metadata_result::applied;
              if (!applied) {
                  ++refusals;
                  BOOST_CHECK(
                    told->result == metadata_result::metadata_exhausted);
              }
              BOOST_CHECK_EQUAL(now().records.size(), applied ? 1U : 0U);
              BOOST_CHECK_EQUAL(now().begin.value(), applied ? 5U : 0U);
              BOOST_CHECK_EQUAL(on.decisions, applied ? 1U : 0U);
              BOOST_CHECK(
                result_of(change(on, 0, trim, request))
                == metadata_result::applied);
              BOOST_REQUIRE_EQUAL(now().records.size(), 1U);
              BOOST_CHECK(now().records[0].command == request);
              BOOST_CHECK_EQUAL(now().records[0].reason, trim.note.reason);
              agrees(on);
          });
        runtime::testing::print_sweep("a trim", swept);
        BOOST_CHECK_EQUAL(swept.leaks, 0U);
#if defined(SEASTAR_ENABLE_ALLOC_FAILURE_INJECTION)
        BOOST_CHECK_GT(refusals, 0U);
#endif
    }
}

// The same of an alteration that asks the ledger for more: its topic has the
// policy or not, and what it took goes with it.
SEASTAR_THREAD_TEST_CASE(an_alteration_without_memory_does_nothing) {
    using runtime::testing::allocation_window;
    const auto sample = std::getenv("KWAQUE_FULL_SWEEPS") != nullptr ? 0U : 40U;
    for (const std::uint16_t shards : std::array<std::uint16_t, 2>{1, 2}) {
        std::uint64_t refusals = 0;
        const auto swept = runtime::testing::sweep_allocation_failures(
          sample, [&](allocation_window& window) {
              metadata_plane on{{.shards = shards, .apart = false}};
              on.start();
              const auto made = on.run(create(on, 0, creation("orders")));
              BOOST_REQUIRE(result_of(made) == metadata_result::applied);
              const auto id = made->topic();
              auto ask = alteration(
                id,
                1,
                {{model::policy_field::segment_lifetime, 30 * a_minute}});
              ask.note = {std::string(200, 'r'), std::string(60, 'b')};
              const auto before = planned(on);
              const auto told = on.on(
                shards - 1U, [&on, &ask, &window, shards] {
                    auto asked = ask;
                    window.open();
                    auto answer
                      = on.requests(shards - 1U).alter(std::move(asked));
                    window.close();
                    return answer;
                });
              BOOST_REQUIRE(told);
              const bool applied = told->answer.result
                                   == metadata_result::applied;
              if (!applied) {
                  ++refusals;
                  BOOST_CHECK(
                    told->answer.result == metadata_result::metadata_exhausted);
                  std::uint64_t counted = 0;
                  for (std::uint32_t shard = 0; shard != shards; ++shard)
                      counted += on.on(shard, [&] {
                          return on.at(shard).metrics().commands_exhausted;
                      });
                  BOOST_CHECK_EQUAL(counted, 1U);
                  BOOST_CHECK(planned(on) == before);
              }
              BOOST_CHECK_EQUAL(
                find(on, 0, id)->policy_version.value(), applied ? 2U : 1U);
              is(alter(on, 0, ask), metadata_result::applied, 2);
              agrees(on);
          });
        runtime::testing::print_sweep("an alteration", swept);
        BOOST_CHECK_EQUAL(swept.leaks, 0U);
#if defined(SEASTAR_ENABLE_ALLOC_FAILURE_INJECTION)
        BOOST_CHECK_GT(refusals, 0U);
#endif
    }
}
#endif

// A caller that leaves is told whether anything may still happen; what is under
// way ends all the same, and what it took is the topic's or is given back.
SEASTAR_THREAD_TEST_CASE(a_caller_may_leave) {
    std::set<proposer_outcome> ends, expiries;
    std::uint64_t stayed = 0;
    for (std::uint64_t steps = 0; steps != 40; ++steps)
        for (const bool by_deadline : {false, true}) {
            const bool same = steps % 2 == 1;
            // An abort may be a deadline's, and is then told as one.
            const bool expired = !by_deadline && steps % 4 >= 2;
            metadata_plane on{
              {.shards = 2, .units = same ? 2U : 1U, .seed = steps + 1}};
            on.start();
            seastar::abort_source leaves;
            metadata::proposal_terms terms{.abort = &leaves};
            if (by_deadline)
                terms = {.deadline = on.on(1, [&on, steps] {
                    return runtime::deadlines_handle{on.world().deadlines()}
                      .now()
                      .checked_add(runtime::monotonic_duration{steps * 700})
                      .value();
                })};
            // One before it has the only unit there is for a while, or the
            // name, where there are two.
            const auto what = creation("orders");
            auto before = create(on, 1, creation(same ? "orders" : "before"));
            auto asked = create(on, 1, what, terms);
            if (!by_deadline) {
                for (std::uint64_t i = 0; i != steps && !asked.available(); ++i)
                    on.step();
                if (expired)
                    leaves.request_abort_ex(runtime::deadline_exceeded());
                else
                    leaves.request_abort();
            }
            const auto told = on.run(std::move(asked));
            static_cast<void>(on.run(std::move(before)));
            const auto there = find(on, 0, what.name);
            if (told) {
                ++stayed;
                // Two of one name may come in either order.
                BOOST_CHECK(
                  told->result == metadata_result::applied
                  || (same && told->result == metadata_result::name_taken));
                BOOST_CHECK(there);
            } else {
                (expired ? expiries : ends).insert(told.error());
                const bool open
                  = told.error() == proposer_outcome::timed_out_after_acceptance
                    || told.error()
                         == proposer_outcome::aborted_after_acceptance;
                if (!open && !same) BOOST_CHECK(!there);
            }
            agrees(on);
        }
    BOOST_CHECK_GT(stayed, 0U);
    BOOST_CHECK(ends.contains(proposer_outcome::timed_out_before_acceptance));
    BOOST_CHECK(ends.contains(proposer_outcome::aborted_before_acceptance));
    BOOST_CHECK(
      (expiries
       == std::set{
         proposer_outcome::timed_out_before_acceptance,
         proposer_outcome::timed_out_after_acceptance}));
    BOOST_CHECK(ends.contains(proposer_outcome::aborted_after_acceptance));
}

// A stop with calls on their way everywhere, waiting for a unit, for a name,
// for the ledger or for the journal: each is answered, and none after the stop.
SEASTAR_THREAD_TEST_CASE(a_stop_ends_every_call) {
    for (const auto shards : broker_sizes) {
        metadata_plane on{{.shards = shards, .state = byte_count{16_MiB}}};
        on.start();
        const auto each = std::max(1'024U / shards, 1U);
        std::vector<seastar::future<command_outcome>> asked;
        for (std::uint32_t shard = 0; shard != shards; ++shard)
            on.on(shard, [&on, &asked, shard, each] {
                for (std::uint32_t i = 0; i != each; ++i)
                    asked.push_back(on.requests(shard).create(
                      creation("t" + std::to_string(i % 300))));
            });
        std::uint64_t answered = 0, closed = 0;
        on.close();
        std::map<std::uint32_t, std::uint32_t> closed_of, asked_of;
        for (std::uint32_t at = 0; at != asked.size(); ++at) {
            const auto i = at % each;
            ++asked_of[i % 300U];
            const auto told = on.run(std::move(asked[at]));
            if (told) {
                ++answered;
                continue;
            }
            ++closed;
            BOOST_CHECK(
              told.error() == proposer_outcome::closed_before_acceptance);
            ++closed_of[i % 300U];
        }
        // One shard alone answers them all as fast as they come.
        if (shards != 1) BOOST_CHECK_GT(closed, 0U);
        BOOST_TEST_MESSAGE(
          shards << " shards: " << answered << " answered, " << closed
                 << " ended by the stop");
        on.start();
        agrees(on);
        // Those of which every creation was refused are not there.
        for (const auto& [name, many] : closed_of)
            if (many == asked_of[name])
                BOOST_CHECK(!find(on, 0, named("t" + std::to_string(name))));
    }
}

// A policy is altered from any shard, over what its client saw, and a copy of a
// request is told what the first one was, by whichever shard it comes to.
SEASTAR_THREAD_TEST_CASE(policies_altered_from_any_shard) {
    using enum model::policy_field;
    using enum metadata_result;
    for (const auto shards : broker_sizes) {
        metadata_plane on{{.shards = shards}};
        on.start();
        const auto made = on.run(create(on, 0, creation("orders")));
        BOOST_REQUIRE(result_of(made) == applied);
        const auto id = made->topic();
        const auto last = shards - 1U;
        const auto now = [&] { return find(on, last, id).value(); };
        const auto standard = now().policy;
        const auto told_before = on.commands.size();
        // What would come of it, and nothing comes of it.
        auto ask = alteration(id, 1, {{retention_time, 6 * a_day}});
        ask.validate_only = true;
        is(
          alter(on, last, ask),
          would_expire_data,
          static_cast<std::uint64_t>(retention_time));
        ask.may_expire_data = true;
        auto would = alter(on, 0, ask);
        is(would, applied, 2);
        BOOST_REQUIRE(would.policy);
        BOOST_CHECK_EQUAL(
          would.policy->values().number(retention_time), 6 * a_day);
        BOOST_CHECK(now().policy == standard);
        BOOST_CHECK_EQUAL(on.commands.size(), told_before);
        agrees(on);
        for (const auto asks : {0U, last}) {
            ask.validate_only = false;
            would = alter(on, asks, ask);
            is(would, applied, 2);
            BOOST_REQUIRE(would.policy);
            BOOST_CHECK(*would.policy == now().policy);
        }
        BOOST_CHECK_EQUAL(on.commands.size(), told_before + 1);
        BOOST_CHECK_EQUAL(now().policy_version.value(), 2U);
        // One that changes nothing, one that saw another policy, one that no
        // policy is, and one of no topic.
        is(
          alter(on, last, alteration(id, 2, {{retention_time, 6 * a_day}})),
          applied,
          2);
        is(alter(on, 0, alteration(id, 1, {{retry_depth, 1}})), stale_epoch, 2);
        is(
          alter(on, 0, alteration(id, 2, {{retry_depth, 33}})),
          invalid_policy,
          static_cast<std::uint64_t>(retry_depth));
        auto odd = alteration(id, 2, {{maximum_batch_bytes, 1'052'673}});
        is(
          alter(on, 0, odd),
          invalid_policy,
          static_cast<std::uint64_t>(maximum_batch_bytes));
        odd.note.reason = std::string(257, 'r');
        is(alter(on, 0, odd), out_of_range, metadata::reason_bytes_max);
        is(
          alter(
            on,
            last,
            alteration(identity<model::topic_id>(ids), 1, {{retry_depth, 1}})),
          not_found,
          0);
        BOOST_CHECK_EQUAL(on.commands.size(), told_before + 1);
        carry(on, last, id);
        BOOST_CHECK(range_of(on, id).policy == now().policy);
        agrees(on);
        // Two that saw one policy, from the ends of the broker at once: one
        // makes the next, and the other is told of it.
        auto one = altering(on, 0, alteration(id, 2, {{retry_depth, 3}}));
        auto other = altering(on, last, alteration(id, 2, {{retry_depth, 5}}));
        const auto first = on.run(std::move(one));
        const auto second = on.run(std::move(other));
        BOOST_REQUIRE(first && second);
        const bool one_won = first->answer.result == applied;
        is(one_won ? *first : *second, applied, 3);
        is(one_won ? *second : *first, stale_epoch, 3);
        BOOST_CHECK_EQUAL(now().policy.values().retry_depth, one_won ? 3 : 5);
        on.close();
    }
}

// Once a raised retention is answered and the range has it, nothing goes by the
// one before it; and the answer of a lowered one says what goes.
SEASTAR_THREAD_TEST_CASE(a_raised_retention_saves_what_is_there) {
    using enum model::policy_field;
    using enum metadata_result;
    metadata_plane on{{.shards = 2}};
    on.start();
    auto what = creation("orders");
    what.policy.name(retention_time, an_hour);
    what.policy.name(segment_lifetime, a_minute);
    const auto made = on.run(create(on, 0, what));
    BOOST_REQUIRE(result_of(made) == applied);
    const auto id = made->topic();
    const auto now = [&] { return range_of(on, id); };
    const auto fresh = [&] { return identity<model::segment_id>(ids); };
    const auto done = [&](const metadata::step_body& body) {
        BOOST_REQUIRE(result_of(step(on, 1, body)) == applied);
    };
    done(metadata::testing::opening(now(), fresh()));
    done(metadata::testing::rolling(now(), 7, fresh()));
    done(metadata::testing::sealing(now(), now().segments[0]));
    on.pass(runtime::duration_of(std::chrono::minutes{61}));
    // It may go by now, and is not asked for before the policy is raised.
    const auto range = now();
    const metadata::expire_segments expiry{range.id, range.segments[0].end};
    auto ask = alteration(id, 1, {{retention_time, 2 * an_hour}});
    is(alter(on, 1, ask), applied, 2);
    carry(on, 0, id);
    BOOST_CHECK(result_of(step(on, 0, expiry)) == stale_epoch);
    BOOST_CHECK_EQUAL(now().begin.value(), 0U);
    ask = alteration(id, 2, {{retention_time, an_hour}});
    ask.may_expire_data = true;
    const auto lowered = alter(on, 1, ask);
    is(lowered, applied, 3);
    BOOST_CHECK_EQUAL(lowered.segments, 1U);
    BOOST_CHECK_EQUAL(
      lowered.bytes.value(), range.segments[0].facts.data.value());
    BOOST_CHECK(result_of(step(on, 0, expiry)) == stale_epoch);
    carry(on, 0, id);
    BOOST_CHECK(result_of(step(on, 0, expiry)) == applied);
    on.close();
}

// Copies of one request want its room once: each is told what became of the one
// before it, whoever waited for that one. Of that request and another over the
// same policy one has its way, and the other is told that it came too late.
// None is told that there was no room.
SEASTAR_THREAD_TEST_CASE(copies_of_an_alteration_want_its_room_once) {
    using enum model::policy_field;
    using enum metadata_result;
    using ms = std::chrono::milliseconds;
    for (const auto shards : broker_sizes)
        for (const bool first_leaves : {false, true}) {
            metadata_plane on{
              {.shards = shards,
               .ring = 1,
               .units = 8,
               .write_takes = runtime::duration_of(ms{10})}};
            on.start();
            auto what = creation("orders");
            what.policy.name(retention_time, a_day);
            const auto id = on.run(create(on, 0, what))->topic();
            const auto policy = find(on, 0, id).value().policy;
            named_fields raised{
              {segment_lifetime, an_hour}, {retention_time, 7 * a_day}};
            const auto takes = [&] {
                auto to = policy.values();
                for (const auto& [field, value] : raised)
                    to.name(field, value);
                const auto by = metadata::plan_growth(
                  policy, model::topic_policy::make(to).value());
                return by.own + (by.shared + shards - 1U) / shards;
            };
            while (raised[0].second > a_minute && takes() <= left(on, 0) / 2)
                raised[0].second -= a_minute;
            // Of longer retentions, where its shortest segments leave room for
            // two.
            while (takes() <= left(on, 0) / 2)
                raised[1].second += a_day;
            BOOST_REQUIRE_LE(takes(), left(on, 0));
            const auto same = alteration(id, 1, raised);
            if (first_leaves) {
                const auto told = on.run(altering(on, 0, same, on.on(0, [&] {
                    return metadata::proposal_terms{
                      .abort = nullptr,
                      .deadline
                      = runtime::deadlines_handle{on.world().deadlines()}
                          .now()
                          .checked_add(runtime::duration_of(ms{5}))};
                })));
                BOOST_REQUIRE(!told);
                BOOST_CHECK(
                  told.error() == proposer_outcome::timed_out_after_acceptance);
            }
            std::vector<seastar::future<metadata::alteration_outcome>> copies;
            for (std::uint32_t i = 0; i != 6; ++i)
                copies.push_back(altering(on, i % shards, same));
            auto other = altering(on, 0, alteration(id, 1, raised));
            const auto another = on.run(std::move(other));
            BOOST_REQUIRE(another);
            // Whichever had its turn first, unless one was on its way already.
            const bool won = another->answer.result != applied;
            BOOST_CHECK(won || !first_leaves);
            is(*another, won ? stale_epoch : applied, 2);
            for (auto& copy : copies) {
                const auto told = on.run(std::move(copy));
                BOOST_REQUIRE(told);
                is(*told, won ? applied : stale_epoch, 2);
                BOOST_CHECK_EQUAL(told->policy.has_value(), won);
            }
            agrees(on);
            on.close();
        }
}

// An alteration is let in where what its topic may come to hold beyond what it
// does fits every shard. Of some that meet with room for one, one is, and one
// that is not changes nothing. What was let in is held for it although its
// range takes it later, and over a start.
SEASTAR_THREAD_TEST_CASE(alterations_are_held_to_the_ledger) {
    using enum model::policy_field;
    using enum metadata_result;
    for (const auto shards : broker_sizes) {
        metadata_plane on{{.shards = shards, .ring = 1, .units = 4}};
        on.start();
        std::vector<model::topic_id> topics;
        for (int i = 0; i != 4; ++i) {
            auto what = creation("t" + std::to_string(i));
            what.policy.name(retention_time, a_day);
            const auto made = on.run(create(on, 0, what));
            BOOST_REQUIRE(result_of(made) == applied);
            topics.push_back(made->topic());
        }
        const auto policy = find(on, 0, topics[0]).value().policy;
        // Of the lifetimes the longest of which one alteration fits, two do
        // not.
        const auto takes = [&](std::uint64_t lifetime) {
            auto to = policy.values();
            to.name(segment_lifetime, lifetime);
            to.name(retention_time, 7 * a_day);
            const auto by = metadata::plan_growth(
              policy, model::topic_policy::make(to).value());
            return by.own + (by.shared + shards - 1U) / shards;
        };
        std::uint64_t lifetime = an_hour;
        while (lifetime > a_minute && takes(lifetime) <= left(on, 0) / 2)
            lifetime -= a_minute;
        BOOST_REQUIRE_LE(takes(lifetime), left(on, 0));
        BOOST_REQUIRE_GT(2 * takes(lifetime), left(on, 0));
        const named_fields raised{
          {segment_lifetime, lifetime}, {retention_time, 7 * a_day}};
        std::vector<seastar::future<metadata::alteration_outcome>> asked;
        for (std::uint32_t i = 0; i != topics.size(); ++i)
            asked.push_back(
              altering(on, i % shards, alteration(topics[i], 1, raised)));
        std::optional<std::size_t> in;
        for (std::size_t i = 0; i != asked.size(); ++i) {
            const auto told = on.run(std::move(asked[i]));
            BOOST_REQUIRE(told);
            if (told->answer.result == applied) {
                BOOST_CHECK(!in);
                in = i;
                continue;
            }
            BOOST_CHECK(told->answer.result == metadata_exhausted);
            BOOST_CHECK_GT(told->answer.number(), told->answer.left());
            BOOST_CHECK(find(on, 0, topics[i]).value().policy == policy);
        }
        BOOST_REQUIRE(in);
        const auto counted = on.on(0, [&] { return on.at(0).metrics(); });
        BOOST_CHECK_EQUAL(counted.commands_exhausted, topics.size() - 1);
        BOOST_CHECK_EQUAL(counted.commands_refused, topics.size() - 1);
        const auto& it = topics[*in];
        const auto another = topics[(*in + 1) % topics.size()];
        agrees(on);
        for (int life = 0; life != 3; ++life) {
            auto ask = alteration(another, 1, raised);
            ask.validate_only = life != 1;
            is(
              alter(on, 0, ask),
              metadata_exhausted,
              alter(on, 0, ask).answer.number());
            BOOST_CHECK_LT(left(on, 0), takes(lifetime));
            if (life == 0) {
                // The range has none of it yet.
                on.close();
                on.start();
                BOOST_CHECK_EQUAL(range_of(on, it).policy_version.value(), 1U);
            } else if (life == 1) {
                carry(on, shards - 1U, it);
            }
            agrees(on);
        }
        // It is given back with the range's policy, not before it.
        auto lower = alteration(it, 2, {{retention_time, a_day}});
        lower.may_expire_data = true;
        is(alter(on, 0, lower), applied, 3);
        BOOST_CHECK_LT(left(on, 0), takes(lifetime));
        carry(on, 0, it);
        agrees(on);
        is(alter(on, 0, alteration(another, 1, raised)), applied, 2);
        agrees(on);
        on.close();
    }
}

// Each command moves the counter of what it was answered, and what there is, is
// what the gauges say; a start counts no command that its logs hold, and tells
// of none.
SEASTAR_THREAD_TEST_CASE(commands_are_counted_and_told_of) {
    using enum model::policy_field;
    using enum metadata_result;
    using kind = metadata::command_kind;
    for (const auto shards : broker_sizes) {
        metadata_plane on{
          {.shards = shards,
           .write_takes = runtime::duration_of(std::chrono::milliseconds{1})}};
        on.start();
        const auto all = [&] {
            on.settle();
            metadata::metric_values sum;
            for (std::uint32_t shard = 0; shard != shards; ++shard) {
                const auto one = on.on(
                  shard, [&] { return on.at(shard).metrics(); });
                sum.commands += one.commands;
                sum.commands_refused += one.commands_refused;
                sum.commands_exhausted += one.commands_exhausted;
                sum.topics += one.topics;
                sum.ranges += one.ranges;
                sum.segments += one.segments;
                sum.producers += one.producers;
                sum.state_bytes += one.state_bytes;
                sum.state_reserved_bytes += one.state_reserved_bytes;
                sum.state_unreserved_bytes += one.state_unreserved_bytes;
                sum.command_microseconds += one.command_microseconds;
                BOOST_CHECK_GT(one.state_limit_bytes, one.state_bytes);
                BOOST_CHECK(
                  shard == 0
                  || one.state_reserved_bytes + one.served_seconds == 0);
            }
            return sum;
        };
        std::uint64_t done = 0, refused = 0;
        const auto counts = [&] {
            const auto now = all();
            BOOST_CHECK_EQUAL(now.commands, done);
            BOOST_CHECK_EQUAL(now.commands_refused, refused);
            BOOST_CHECK_EQUAL(now.commands_exhausted, 0U);
            return now;
        };
        const auto empty = counts();
        const auto last = shards - 1U;
        const std::string longest(249, 'n');
        auto what = creation(longest);
        what.note = {"a \"quoted\"\nreason", "me"};
        const auto made = on.run(create(on, last, what));
        BOOST_REQUIRE(result_of(made) == applied);
        ++done;
        const auto id = made->topic();
        // Found, taken, and of no name that is asked: the last is not counted.
        BOOST_CHECK(result_of(on.run(create(on, 0, what))) == same_request);
        ++done;
        BOOST_CHECK(
          result_of(on.run(create(on, 0, creation(longest)))) == name_taken);
        ++refused;
        what.validate_only = true;
        BOOST_CHECK(result_of(on.run(create(on, 0, what))) == same_request);
        // Nor what cannot be asked, where it was only to be looked at.
        for (const bool only : {true, false}) {
            auto bad = creation("other");
            bad.validate_only = only;
            bad.policy.name(retry_depth, 33);
            const auto told = on.run(create(on, last, bad));
            BOOST_CHECK(result_of(told) == invalid_policy);
            BOOST_CHECK_EQUAL(told->left(), 32U);
            bad.note.by = std::string(65, 'b');
            BOOST_CHECK(
              result_of(on.run(create(on, last, bad))) == out_of_range);
            auto ask = alteration(id, 1, {{retry_depth, 33}});
            ask.validate_only = only;
            is(
              alter(on, 0, ask),
              invalid_policy,
              static_cast<std::uint64_t>(retry_depth));
            ask.note.by = std::string(65, 'b');
            is(alter(on, 0, ask), out_of_range, metadata::operator_bytes_max);
            refused += only ? 0 : 4;
        }
        const auto now = [&] { return range_of(on, id); };
        const auto fresh = [&] { return identity<model::segment_id>(ids); };
        const auto does = [&](const metadata::step_body& body) {
            BOOST_REQUIRE(result_of(step(on, last, body)) == applied);
            ++done;
        };
        does(metadata::testing::opening(now(), fresh()));
        does(metadata::testing::rolling(now(), 7, fresh()));
        does(metadata::testing::sealing(now(), now().segments[0]));
        is(alter(on, 0, alteration(id, 1, {{retry_depth, 2}})), applied, 2);
        ++done;
        is(
          alter(on, last, alteration(id, 1, {{retry_depth, 3}})),
          stale_epoch,
          2);
        ++refused;
        carry(on, last, id);
        ++done;
        auto there = counts();
        BOOST_CHECK_EQUAL(there.topics, 1U);
        BOOST_CHECK_EQUAL(there.ranges, 1U);
        BOOST_CHECK_EQUAL(there.segments, 2U);
        BOOST_CHECK_GT(there.state_bytes, empty.state_bytes);
        BOOST_CHECK_LT(
          there.state_unreserved_bytes, empty.state_unreserved_bytes);
        BOOST_CHECK_EQUAL(there.state_unreserved_bytes, [&] {
            auto least = left(on, 0);
            for (std::uint32_t shard = 1; shard != shards; ++shard)
                least = std::min(least, left(on, shard));
            return least;
        }());
        BOOST_CHECK_GT(there.command_microseconds, 0U);
        BOOST_CHECK_GT(there.state_reserved_bytes, empty.state_reserved_bytes);
        BOOST_CHECK(
          result_of(change(on, 0, metadata::seal_topic{id, epoch(1), {}}))
          == applied);
        ++done;
        does(metadata::seal_range{now().id});
        does(metadata::testing::sealing_active(now(), 0));
        does(metadata::topic_sealed{id});
        there = counts();
        BOOST_CHECK_EQUAL(there.ranges, 0U);
        BOOST_CHECK_EQUAL(there.segments, 1U);
        const auto told = [&] {
            std::vector<kind> kinds;
            for (const auto& one : on.commands) {
                BOOST_CHECK(one.topic == id);
                BOOST_CHECK(one.answer.result == applied);
                kinds.push_back(one.kind);
            }
            return kinds;
        };
        const std::vector<kind> until_now{
          kind::create_topic,
          kind::alter_topic_policy,
          kind::update_range_policy,
          kind::seal_topic,
          kind::seal_range,
          kind::topic_sealed};
        BOOST_CHECK(told() == until_now);
        // In one line, with the name whole and the caller's words escaped.
        const auto& line = on.commands.front().line;
        BOOST_CHECK(line.starts_with("metadata_topic_made vnode="));
        BOOST_CHECK(line.contains(" name=\"" + longest + "\" request="));
        BOOST_CHECK(line.ends_with(
          " operator=\"me\" reason=\"a \\\"quoted\\\"\\nreason\""));
        // What became other than it was, and nothing else.
        BOOST_CHECK(on.commands[1].line.contains(
          " policy_version=2 retry_depth=8(default)->2 request="));
        BOOST_CHECK(on.commands[2].line.empty());
        // Another life finds all of it, in a snapshot and in the logs, and
        // nothing was done in it.
        const auto group = on.on(0, [&] {
            return on.requests(0).routes().group_of(model::key_hash(id));
        });
        const auto holds = group.number % shards;
        BOOST_CHECK(on.on(holds, [&] {
            return on.at(holds).snapshots()->write(
              on.at(holds).log()->group(group).value());
        }) == raft::snapshot_end::marked);
        on.close();
        on.start();
        done = refused = 0;
        auto again = counts();
        BOOST_CHECK_EQUAL(again.topics, there.topics);
        BOOST_CHECK_EQUAL(again.ranges, there.ranges);
        BOOST_CHECK_EQUAL(again.segments, there.segments);
        BOOST_CHECK_EQUAL(
          again.state_reserved_bytes, there.state_reserved_bytes);
        BOOST_CHECK(told() == until_now);
        BOOST_CHECK(
          result_of(change(on, 0, metadata::delete_topic{id, epoch(3), {}}))
          == applied);
        ++done;
        does(metadata::delete_range{now().id});
        does(metadata::segments_deleted{now().id, now().segments.back().end});
        does(metadata::purge_topic{id});
        again = counts();
        BOOST_CHECK_EQUAL(again.topics, 0U);
        BOOST_CHECK_EQUAL(again.segments, 0U);
        BOOST_CHECK_EQUAL(
          again.state_reserved_bytes, empty.state_reserved_bytes);
        // The last of them knows the name of what is gone.
        BOOST_CHECK(on.commands.back().kind == kind::purge_topic);
        BOOST_CHECK(on.commands.back().line.contains(longest));
        on.close();
    }
}
