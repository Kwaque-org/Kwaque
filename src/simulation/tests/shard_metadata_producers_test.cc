#include "src/base/error.h"
#include "src/base/units.h"
#include "src/broker/metadata_event.h"
#include "src/metadata/apply.h"
#include "src/metadata/commands.h"
#include "src/metadata/group_machine.h"
#include "src/metadata/objects_held.h"
#include "src/metadata/producer_expiry.h"
#include "src/metadata/proposer.h"
#include "src/metadata/tests/group_fixture.h"
#include "src/metadata/tests/range_fixture.h"
#include "src/model/epoch.h"
#include "src/model/identity.h"
#include "src/model/outcome.h"
#include "src/model/vnode.h"
#include "src/observability/event.h"
#include "src/raft/journal_types.h"
#include "src/raft/tests/journal_contract.h"
#include "src/resource/workload_class.h"
#include "src/runtime/error.h"
#include "src/runtime/time.h"
#include "src/simulation/tests/journal_simulation.h"
#include "src/simulation/tests/shard_metadata_store.h"

#include <seastar/core/future.hh>
#include <seastar/testing/test_case.hh>

#include <algorithm>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <iterator>
#include <optional>
#include <set>
#include <span>
#include <string>
#include <utility>
#include <vector>

namespace {
using namespace kwaque;
using namespace std::chrono_literals;
using metadata::idle_producer;
using metadata::producer_expiry;
using metadata::testing::draws;
using metadata::testing::identity;
using model::metadata_result;
using raft::testing::must;
namespace journal_simulation = raft::testing::journal_simulation;
using raft::testing::journal_simulation::simulate;
using raft::testing::journal_simulation::simulated;
using simulation::testing::metadata_store;

struct by_octets final {
    bool operator()(
      const model::producer_id& one,
      const model::producer_id& other) const noexcept {
        return one.canonical_less(other);
    }
};

// Clients that begin producers with one shard's metadata, and what of them is
// in use.
class clients final {
public:
    clients(
      const simulated& with,
      std::uint32_t ring,
      std::optional<byte_count> state = std::nullopt)
      : with_(with)
      , ring_(ring)
      , store(with, 1, 1) {
        store.config.files = 16;
        if (ring > 32) store.config.file_bytes = byte_count{4_MiB};
        if (state) store.state_bytes = *state;
        store.lay_out(1, ring);
        store.used = [this](std::span<const idle_producer> asked)
          -> runtime::result<producer_expiry::in_use> {
            producer_expiry::in_use found;
            for (std::size_t i = 0; i != asked.size(); ++i)
                found[i] = in_use.contains(asked[i].id);
            return found;
        };
        store.make();
    }
    [[nodiscard]] raft::group_id vnode_of(const model::producer_id& id) const {
        return {
          raft::group_kind::vnode, model::vnode_of(ring_, model::key_hash(id))};
    }
    seastar::future<metadata::command_outcome>
    propose(const model::producer_id& id, metadata::command_body body) {
        return store.at(0).proposes()->commit(
          vnode_of(id), std::move(body), std::nullopt, {});
    }
    // Whether there was room for one more.
    std::optional<model::producer_id> begin() {
        const auto id = identity<model::producer_id>(ids_);
        const auto told = store.done(
          propose(id, metadata::init_producer{id, tenant_, {}, true}));
        BOOST_REQUIRE(told);
        if (told->result == metadata_result::metadata_exhausted)
            return std::nullopt;
        BOOST_REQUIRE(told->result == metadata_result::applied);
        return id;
    }
    void close(const model::producer_id& id) {
        const auto told = store.done(propose(
          id,
          metadata::expire_producers{
            metadata::expiry_reason::closed,
            {},
            {{id, model::producer_epoch::make(1).value()}}}));
        BOOST_REQUIRE(told && told->number() == 1);
    }
    [[nodiscard]] const metadata::producer* find(const model::producer_id& id) {
        return store.at(0).machine().objects(vnode_of(id))->producers.find(id);
    }
    [[nodiscard]] std::uint64_t held() {
        return store.at(0).machine().state().producers();
    }
    // So long, in steps, each with whatever became due.
    void
    pass(std::chrono::milliseconds span, std::chrono::milliseconds step = 60s) {
        for (; span > 0ms; span -= std::min(span, step)) {
            journal_simulation::pass(with_, std::min(span, step));
            journal_simulation::settle();
        }
    }
    draws& ids() { return ids_; }

private:
    const simulated& with_;
    std::uint32_t ring_;
    draws ids_{41};
    model::tenant_id tenant_{identity<model::tenant_id>(ids_)};

public:
    metadata_store store;
    std::set<model::producer_id, by_octets> in_use;
};

// In a store of its own for each.
template<typename Body>
seastar::future<>
of_each_ring(Body body, std::vector<std::uint32_t> rings = {1, 4}) {
    for (const auto ring : rings)
        co_await simulate(
          [body, ring](const simulated& with) { body(with, ring); });
}
} // namespace

// Time that is idle is counted over restarts: a broker that starts every five
// hours, sooner than its next pass is due, removes a producer that was not used
// since the first day, and keeps one that is, though no life of it is as long
// as a producer is kept and its client is away for the first minutes of each.
SEASTAR_TEST_CASE(shard_producers_age_over_restarts) {
    return of_each_ring([](const simulated& with, std::uint32_t ring) {
        clients of{with, ring};
        of.store.serve();
        const auto left = of.begin().value();
        const auto used = of.begin().value();
        std::optional<int> gone;
        for (int life = 1; life != 15; ++life) {
            of.in_use.clear();
            of.pass(2min);
            of.in_use.insert(used);
            of.pass(5h - 2min, 10min);
            if (!gone && !of.find(left)) gone = life;
            BOOST_REQUIRE_MESSAGE(of.find(used), "in life " << life);
            must(of.store.close(0));
            of.store.serve();
        }
        BOOST_REQUIRE(gone);
        // No sooner than a day, and no later than the first pass after it.
        BOOST_CHECK_GE(*gone, 5);
        BOOST_CHECK_LE(*gone, 6);
        BOOST_CHECK_EQUAL(of.find(used)->epoch.value(), 1U);
        // Its use is in the log, for whoever comes to have that.
        BOOST_CHECK_LT(
          of.store.at(0).machine().served().nanoseconds()
            - of.find(used)->active_at.nanoseconds(),
          runtime::duration_of(24h).nanoseconds());
        must(of.store.close(0));
    });
}

// One that was used for a moment, between two passes that did not ask about it,
// is kept from then on for as long as any.
SEASTAR_TEST_CASE(shard_producers_are_asked_about_their_whole_idle_time) {
    return simulate([](const simulated& with) {
        clients of{with, 1};
        std::optional<runtime::monotonic_time> last_used;
        const auto now = [&] { return with.deadlines.now(); };
        of.store.used = [&](std::span<const idle_producer> asked)
          -> runtime::result<producer_expiry::in_use> {
            producer_expiry::in_use found;
            for (std::size_t i = 0; i != asked.size(); ++i)
                found[i] = last_used
                           && now().nanoseconds() - last_used->nanoseconds()
                                < asked[i].idle.nanoseconds();
            return found;
        };
        of.store.serve();
        const auto one = of.begin().value();
        of.pass(7h, 10min);
        last_used = now();
        of.pass(23h, 10min);
        BOOST_CHECK(of.find(one));
        of.pass(25h, 10min);
        BOOST_CHECK(!of.find(one));
        must(of.store.close(0));
    });
}

// A use that no pass asked about yet is in the log before the broker ends: the
// next life has nobody left to ask.
SEASTAR_TEST_CASE(shard_producers_used_before_a_stop_are_kept) {
    return of_each_ring([](const simulated& with, std::uint32_t ring) {
        clients of{with, ring};
        of.store.serve();
        const auto left = of.begin().value();
        const auto used = of.begin().value();
        of.pass(10h, 10min);
        of.in_use.insert(used);
        must(of.store.close(0));
        of.in_use.clear();
        of.store.serve();
        const auto idle = [&](const model::producer_id& id) {
            return of.store.at(0).machine().served().nanoseconds()
                   - of.find(id)->active_at.nanoseconds();
        };
        BOOST_CHECK_LT(idle(used), runtime::duration_of(1min).nanoseconds());
        BOOST_CHECK_GE(idle(left), runtime::duration_of(10h).nanoseconds());
        of.pass(20h, 10min);
        BOOST_CHECK(!of.find(left));
        BOOST_CHECK(of.find(used));
        must(of.store.close(0));
    });
}

// Whoever cannot be asked about is not taken for idle.
SEASTAR_TEST_CASE(shard_producers_stay_if_nobody_answers) {
    return simulate([](const simulated& with) {
        clients of{with, 1};
        of.store.used = [](std::span<const idle_producer>)
          -> runtime::result<producer_expiry::in_use> {
            return runtime::failure(
              runtime::operation_error{
                errc::unavailable, runtime::operation_kind::runtime});
        };
        of.store.serve();
        const auto one = of.begin().value();
        of.pass(60h, 10min);
        BOOST_CHECK(of.find(one));
        of.store.used = {};
        of.pass(7h, 10min);
        BOOST_CHECK(!of.find(one));
        must(of.store.close(0));
    });
}

namespace {
// Of clients that come at a steady rate and leave without a word, how many were
// refused, with room for `most` producers and as many a minute as `each`.
struct churned final {
    std::uint64_t asked{0}, refused{0}, gone_too_soon{0};
};
churned churn(
  const simulated& with,
  std::uint32_t ring,
  std::uint64_t most,
  unsigned each) {
    const auto charge = metadata::producer_charge().value();
    // An eighth of what the reservation leaves is theirs.
    clients of{with, ring, byte_count{8 * most * charge + 1'024}};
    of.store.serve();
    BOOST_REQUIRE_EQUAL(of.store.at(0).machine().state().producers_max(), most);
    churned all;
    const auto served = [&] {
        return of.store.at(0).machine().served().nanoseconds();
    };
    std::vector<std::pair<model::producer_id, std::uint64_t>> newest;
    of.pass(2min);
    for (unsigned second = 0; second != 600; ++second) {
        for (unsigned i = second * each / 60; i != (second + 1) * each / 60;
             ++i) {
            ++all.asked;
            if (const auto id = of.begin())
                newest.emplace_back(*id, served());
            else
                ++all.refused;
        }
        of.pass(1s, 1s);
        std::erase_if(newest, [&](const auto& one) {
            if (served() - one.second >= 60'000'000'000) return true;
            if (!of.find(one.first)) ++all.gone_too_soon;
            return false;
        });
    }
    must(of.store.close(0));
    return all;
}
} // namespace

// A thousandth of 100,000 a minute, each with room for a minute and a half of
// them: none is refused, though the pass that is due is hours away.
SEASTAR_TEST_CASE(shard_producers_that_churn_have_room) {
    return of_each_ring(
      [](const simulated& with, std::uint32_t ring) {
          const auto told = churn(with, ring, 160, 100);
          BOOST_CHECK_EQUAL(told.asked, 1'000U);
          BOOST_CHECK_EQUAL(told.refused, 0U);
          BOOST_CHECK_EQUAL(told.gone_too_soon, 0U);
      },
      {1, 4, 16, 64});
}
// With less than a minute's room some are, but none of the last minute goes for
// it.
SEASTAR_TEST_CASE(shard_producers_of_the_last_minute_stay) {
    return simulate([](const simulated& with) {
        const auto told = churn(with, 1, 40, 100);
        BOOST_TEST_MESSAGE(told.refused << " refused");
        BOOST_CHECK_GT(told.refused, 300U);
        BOOST_CHECK_LT(told.refused, 700U);
        BOOST_CHECK_EQUAL(told.gone_too_soon, 0U);
    });
}

// Those go that were idle the longest, and no more of them than have to.
SEASTAR_TEST_CASE(shard_producers_idle_the_longest_go_first) {
    return of_each_ring([](const simulated& with, std::uint32_t ring) {
        const auto charge = metadata::producer_charge().value();
        clients of{with, ring, byte_count{8 * 160 * charge + 1'024}};
        of.store.serve();
        const auto ten = [&] {
            std::vector<model::producer_id> made;
            for (int i = 0; i != 10; ++i)
                made.push_back(of.begin().value());
            return made;
        };
        const auto there = [&](const std::vector<model::producer_id>& some) {
            return std::ranges::count_if(
              some, [&](const auto& id) { return of.find(id) != nullptr; });
        };
        // Of twelve ages, each twice the one after it.
        std::vector<std::vector<model::producer_id>> all;
        for (int age = 11; age != 0; --age) {
            all.push_back(ten());
            of.pass(std::chrono::seconds{30 << (age - 1)}, 10min);
        }
        // The oldest are in use, as is told then.
        of.in_use.insert(all[0].begin(), all[0].end());
        all.push_back(ten());
        BOOST_CHECK_EQUAL(of.held(), 120U);
        of.pass(10s, 1s);
        BOOST_CHECK_EQUAL(of.held(), 120U);
        for (int i = 0; i != 5; ++i)
            static_cast<void>(of.begin().value());
        of.pass(10s, 1s);
        BOOST_CHECK_EQUAL(of.held(), 120U);
        BOOST_CHECK_EQUAL(there(all[0]), 10);
        BOOST_CHECK_EQUAL(there(all[1]), 5);
        for (std::size_t i = 2; i != all.size(); ++i)
            BOOST_CHECK_EQUAL(there(all[i]), 10);
        std::uint64_t told = 0;
        for (const auto& [at, what] : of.store.decided) {
            BOOST_CHECK(what.reason == metadata::decision_reason::memory);
            told += what.items;
        }
        BOOST_CHECK_EQUAL(told, 5U);
        must(of.store.close(0));
    });
}

// As many go as have to, however many groups look at once and however long the
// answers take.
SEASTAR_TEST_CASE(shard_producers_go_by_one_count) {
    return simulate([](const simulated& with) {
        const auto charge = metadata::producer_charge().value();
        clients of{with, 16, byte_count{8 * 800 * charge + 1'024}};
        of.store.serve();
        for (int i = 0; i != 600; ++i)
            static_cast<void>(of.begin().value());
        of.pass(5min);
        BOOST_CHECK_EQUAL(of.held(), 600U);
        // All are of one age, and each group has more of them than are to go.
        for (int i = 0; i != 3; ++i)
            static_cast<void>(of.begin().value());
        of.pass(5s, 1s);
        BOOST_CHECK_EQUAL(of.held(), 600U);
        // One pass, and one word of it for all the groups.
        BOOST_REQUIRE_EQUAL(of.store.decided.size(), 1U);
        const auto& [at, what] = of.store.decided[0];
        BOOST_CHECK(at == raft::log_index{});
        BOOST_CHECK(what.kind == metadata::command_kind::expire_producers);
        BOOST_CHECK_EQUAL(what.items, 3U);
        must(of.store.close(0));
    });
}

// Where some of those that would go turn out to be in use, others go for them
// in the same pass.
SEASTAR_TEST_CASE(shard_producers_in_use_are_made_up_for) {
    return simulate([](const simulated& with) {
        const auto charge = metadata::producer_charge().value();
        clients of{with, 1, byte_count{8 * 800 * charge + 1'024}};
        of.store.serve();
        std::set<model::producer_id, by_octets> made;
        for (int i = 0; i != 600; ++i)
            made.insert(of.begin().value());
        of.pass(5min + 1s);
        const auto passes = [&] {
            return of.store.at(0).producers()->statistics().passes;
        };
        const auto before = passes();
        // Those that a pass comes to first.
        of.in_use.insert(made.begin(), std::next(made.begin(), 3));
        for (int i = 0; i != 3; ++i)
            static_cast<void>(of.begin().value());
        // One pass at once for the first that came, and one for the others.
        of.pass(1'500ms, 100ms);
        BOOST_CHECK_EQUAL(of.held(), 600U);
        BOOST_CHECK_EQUAL(passes(), before + 2);
        for (const auto& one : of.in_use)
            BOOST_CHECK(of.find(one));
        must(of.store.close(0));
    });
}

// A pass that the power ends anywhere is made again by the next life, and what
// went before is not missed.
SEASTAR_TEST_CASE(shard_producers_go_though_a_pass_was_cut) {
    std::set<std::uint64_t> left;
    for (unsigned cut = 0; cut != 24; cut += 2)
        co_await simulate([&left, cut](const simulated& with) {
            BOOST_TEST_CONTEXT("after " << cut << " events") {
                clients of{with, 4};
                of.store.serve();
                for (int i = 0; i != 40; ++i)
                    static_cast<void>(of.begin().value());
                const auto used = of.begin().value();
                of.in_use.insert(used);
                of.pass(24h, 1h);
                BOOST_CHECK_EQUAL(of.held(), 41U);
                with.drive.supply->events = cut;
                of.pass(7h, 1h);
                BOOST_CHECK(with.drive.supply->down);
                of.store.power_back();
                of.store.serve();
                left.insert(of.held());
                of.pass(7h, 1h);
                BOOST_CHECK_EQUAL(of.held(), 1U);
                BOOST_CHECK(of.find(used));
                must(of.store.close(0));
            }
        });
    // Some cuts came before any went, and some between two groups.
    BOOST_CHECK_GT(left.size(), 1U);
}

// Producers give way to the rest of the state: where that fills seven eighths,
// a topic still has room however many of them come, and none that is in use
// goes for it.
SEASTAR_TEST_CASE(shard_producers_yield) {
    return simulate([](const simulated& with) {
        clients of{with, 1, byte_count{256_KiB}};
        of.store.serve();
        const auto& state = of.store.at(0).machine().state();
        metadata::testing::held_group names{0, 1, 77};
        const auto topic = [&](int number) {
            const auto body = names.topic_of(
              names.name("t" + std::to_string(number) + "-"));
            const auto told = of.store.done(of.store.at(0).proposes()->commit(
              {raft::group_kind::vnode, 0},
              body,
              identity<model::command_id>(names.ids),
              {}));
            BOOST_REQUIRE(told);
            return told->result == metadata_result::applied;
        };
        std::vector<model::producer_id> kept;
        for (int i = 0; i != 20; ++i) {
            kept.push_back(of.begin().value());
            of.in_use.insert(kept.back());
        }
        int topics = 0;
        while (!state.near())
            BOOST_REQUIRE(topic(topics++));
        of.pass(2min);
        std::uint64_t begun = 0;
        for (int second = 0; second != 300; ++second) {
            for (int i = 0; i != 10; ++i)
                if (of.begin()) ++begun;
            of.pass(1s, 1s);
            BOOST_REQUIRE_MESSAGE(
              of.store.at(0).machine().state().held()
                <= of.store.at(0).machine().state().most_grown(),
              "in second " << second);
        }
        BOOST_TEST_MESSAGE(
          topics << " topics, " << begun << " producers begun, " << of.held()
                 << " there");
        BOOST_CHECK_GT(begun, 40U);
        BOOST_CHECK(topic(topics));
        for (const auto& one : kept)
            BOOST_CHECK(of.find(one));
        must(of.store.close(0));
    });
}

// One that its client closed is gone at once, and what is there is the same
// after a start, from the log and from a snapshot.
SEASTAR_TEST_CASE(shard_producers_are_closed_and_read_back) {
    return simulate([](const simulated& with) {
        clients of{with, 4};
        of.store.serve();
        std::vector<model::producer_id> made;
        for (int i = 0; i != 40; ++i)
            made.push_back(of.begin().value());
        for (int i = 0; i != 10; ++i)
            of.close(made[static_cast<std::size_t>(i)]);
        BOOST_CHECK_EQUAL(of.held(), 30U);
        for (int life = 0; life != 3; ++life) {
            if (life == 1)
                for (std::uint32_t number = 0; number != 4; ++number)
                    BOOST_REQUIRE(
                      of.store.done(of.store.at(0).snapshots()->write(
                        must(of.store.at(0).log()->group(
                          {raft::group_kind::vnode, number}))))
                      == raft::snapshot_end::marked);
            std::vector<std::optional<metadata::producer>> before;
            for (const auto& id : made)
                before.push_back(
                  of.find(id) ? std::optional{*of.find(id)} : std::nullopt);
            must(of.store.close(0));
            of.store.serve();
            BOOST_CHECK_EQUAL(of.held(), 30U);
            for (std::size_t i = 0; i != made.size(); ++i)
                BOOST_CHECK(
                  before[i]
                  == (of.find(made[i]) ? std::optional{*of.find(made[i])} : std::nullopt));
        }
        must(of.store.close(0));
    });
}

// What was decided is told once, as it is applied, and by no start that reads
// it back.
SEASTAR_TEST_CASE(shard_decisions_are_told_as_they_are_applied) {
    return simulate([](const simulated& with) {
        clients of{with, 1};
        of.store.serve();
        const auto gone = of.begin().value();
        of.close(gone);
        BOOST_CHECK(of.store.decided.empty());
        metadata::testing::held_group names{0, 1, 77};
        const raft::group_id group{raft::group_kind::vnode, 0};
        const auto run = [&](metadata::command_body body) {
            const auto told = of.store.done(of.store.at(0).proposes()->commit(
              group,
              std::move(body),
              identity<model::command_id>(names.ids),
              {}));
            BOOST_REQUIRE(told && told->result == metadata_result::applied);
        };
        const auto topic = names.topic_of(names.name("t"));
        run(topic);
        const auto now = [&]() -> const metadata::range& {
            return *of.store.at(0).machine().objects(group)->ranges.find(
              topic.first_range);
        };
        const auto fresh = [&] {
            return identity<model::segment_id>(names.ids);
        };
        run(metadata::testing::opening(now(), fresh()));
        run(metadata::testing::rolling(now(), 7, fresh()));
        run(metadata::testing::sealing(now(), now().segments[0]));
        BOOST_CHECK(of.store.decided.empty());
        of.pass(8 * 24h, 1h);
        run(metadata::expire_segments{now().id, now().segments[0].end});
        run(
          metadata::trim_range{
            now().id, metadata::testing::offset(9), {"why", "who"}});
        BOOST_REQUIRE_EQUAL(of.store.decided.size(), 2U);
        const auto [at, what] = of.store.decided[0];
        BOOST_CHECK(what.kind == metadata::command_kind::expire_segments);
        BOOST_CHECK(what.reason == metadata::decision_reason::retention_time);
        BOOST_CHECK(at == now().records[0].last);
        BOOST_CHECK(of.store.decided[1].second.from == what.to);
        // As an event has it.
        const auto event = broker::event_of(at, what);
        BOOST_CHECK_EQUAL(event.count, observability::event_fields_max);
        const auto request = observability::event_request::make(
          observability::event_request_context{
            .kind = observability::event_kind::metadata_decision,
            .severity = event.severity,
            .monotonic = runtime::monotonic_time{1},
            .wall = runtime::wall_time{1},
            .workload = resource::workload_class::maintenance},
          event.fields());
        BOOST_CHECK(request);
        const auto records = now().records;
        must(of.store.close(0));
        of.store.serve();
        BOOST_CHECK(now().records == records);
        BOOST_CHECK_EQUAL(of.store.decided.size(), 2U);
        must(of.store.close(0));
    });
}
