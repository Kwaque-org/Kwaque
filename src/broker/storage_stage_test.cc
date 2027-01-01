#include "src/admin/admin_limits.h"
#include "src/base/metric_schema.h"
#include "src/broker/storage_sampling.h"
#include "src/broker/storage_stage_test_support.h"
#include "src/metadata/group_machine.h"
#include "src/metadata/proposer.h"
#include "src/metadata/service.h"
#include "src/model/identity.h"
#include "src/model/outcome.h"
#include "src/model/topic_name.h"
#include "src/raft/journal.h"
#include "src/runtime/production/clocks.h"
#include "src/runtime/production/stall_judge.h"
#include "src/runtime/stall_watch.h"
#include "src/storage/local_paths.h"

#include <seastar/core/coroutine.hh>
#include <seastar/core/map_reduce.hh>
#include <seastar/core/metrics_api.hh>
#include <seastar/core/sleep.hh>
#include <seastar/core/smp.hh>
#include <seastar/testing/test_case.hh>

#include <boost/test/unit_test.hpp>

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <exception>
#include <filesystem>
#include <fstream>
#include <optional>
#include <string>
#include <tuple>
#include <unistd.h>
#include <vector>

using namespace kwaque::broker::testing::stage;

namespace {

// The cause the data device has in shard `shard`'s device table.
seastar::future<kwaque::storage::device_failure>
data_cause_on(const setup_type* shared, unsigned shard) {
    return seastar::smp::submit_to(shard, [shared, shard] {
        return shared->stages[shard]->engine()->placement()->cause(
          device(data_device));
    });
}

// A storage gauge's value on this shard: the series of `device`, or the
// family's one series; -100 when it is not registered.
double storage_gauge(const std::string& name, const std::string& device = {}) {
    const auto& values = seastar::metrics::impl::get_value_map();
    const auto found = values.find(seastar::sstring{"storage_" + name});
    if (found == values.end()) return -100;
    for (const auto& [holder, registered] : found->second) {
        const auto& labels = holder.labels();
        const auto label = labels.find("device");
        const seastar::sstring wanted{device};
        if (
          device.empty()
          || (label != labels.end() && label->second.value() == wanted))
            return (*registered)().d();
    }
    return -100;
}

// What a sampler pass hands for every pool: `each` to promise, sampled or
// not.
storage::space_sampler::pool_shares
pool_shares(const setup_type& setup, std::uint64_t each, bool sampled) {
    storage::space_sampler::pool_shares made{};
    for (std::size_t pool = 0; pool != setup.pool_filesystems.size(); ++pool)
        made[pool] = storage::device_pool_share{
          .sampled = sampled,
          .share = byte_count{each},
          .filesystem = setup.pool_filesystems[pool]};
    return made;
}

// One sampler pass by hand: every shard answers, shard 0 judges, and every
// shard takes `shares`.
seastar::future<> sample_by_hand(
  const setup_type* shared, storage::space_sampler::pool_shares shares) {
    for (unsigned shard = 0; shard != seastar::this_smp_shard_count();
         ++shard) {
        const auto told = co_await seastar::smp::submit_to(shard, [shared] {
            return shared->stages[seastar::this_shard_id()]->space_owed().told;
        });
        shared->view->shard_told(shard, told);
    }
    shared->view->judge(test_context::clock_type::now());
    co_await seastar::smp::invoke_on_all([shared, shares] {
        shared->stages[seastar::this_shard_id()]->space_handed(shares);
    });
}

using device_event = std::
  tuple<std::uint32_t, broker::device_event_state, broker::device_event_reason>;
using told = std::vector<device_event>;

// The events case once every shard's engine is ready: each change is told
// once, and the gauges on shard 0 and on another shard show what they own.
seastar::future<> events_follow_states(const setup_type* shared, told& events) {
    using state = broker::device_event_state;
    using why = broker::device_event_reason;
    require(
      events == told{{3, state::set_aside, why::permission}},
      "the device the store step set aside was not told once");
    events.clear();
    const auto room = pool_shares(*shared, 1_GiB, true);
    const auto none = pool_shares(*shared, 0, true);
    const auto unread = pool_shares(*shared, 0, false);
    co_await sample_by_hand(shared, room);
    co_await sample_by_hand(shared, room);
    require(events.empty(), "a device in service was told");
    // No room anywhere: low on every shard.
    co_await sample_by_hand(shared, none);
    co_await sample_by_hand(shared, none);
    require(
      events
        == told{
          {0, state::low, why::space},
          {1, state::low, why::space},
          {2, state::low, why::space},
        },
      "a device with no room was not told low once");
    // One shard's write is refused by a quota.
    co_await seastar::smp::submit_to(1, [shared] {
        shared->stages[1]->engine()->placement()->failed(
          device(data_device),
          runtime::make_file_error(
            runtime::file_failure_code(runtime::file_failure_detail::quota),
            runtime::file_failure_detail::quota));
    });
    co_await sample_by_hand(shared, none);
    require(
      events.size() == 4
        && events[3] == device_event{1, state::full, why::quota},
      "a write refused by a quota on one shard was not told full");
    require(
      storage_gauge("device_state", "1") == 4.0
        && storage_gauge("device_state", "3") == 6.0
        && storage_gauge("device_state", "4") == -100
        && storage_gauge("space_sample_failures_total") == 0.0,
      "the state gauge did not show the full device or the one set aside, or "
      "showed an index no device is configured at");
    // Room again: every device is in service once, its better state told
    // only once it has held for the delay.
    co_await sample_by_hand(shared, room);
    co_await sample_by_hand(shared, room);
    require(events.size() == 4, "a better state was told before its delay");
    co_await seastar::sleep(std::chrono::milliseconds{150});
    co_await sample_by_hand(shared, room);
    require(
      events.size() == 7 && std::get<1>(events[4]) == state::in_service
        && std::get<1>(events[5]) == state::in_service
        && std::get<1>(events[6]) == state::in_service,
      "a freed device was not told in service once");
    // A stall on another shard moves shard 0's gauge, and tells nothing.
    const auto stall = [shared](bool stalled) {
        return seastar::smp::submit_to(2, [shared, stalled] {
            shared->stages[2]->engine()->placement()->aged(
              device(spare_device), stalled ? 6'000'000'000 : 0);
        });
    };
    co_await stall(true);
    co_await sample_by_hand(shared, room);
    require(
      events.size() == 7 && storage_gauge("device_state", "2") == 5.0,
      "a stalled device was told, or not shown stalled");
    co_await stall(false);
    co_await sample_by_hand(shared, room);
    require(
      events.size() == 7 && storage_gauge("device_state", "2") != 5.0,
      "a stall that ended still showed");
    // A pool whose sample failed: stale once, then in service.
    co_await sample_by_hand(shared, unread);
    co_await sample_by_hand(shared, unread);
    co_await sample_by_hand(shared, room);
    co_await sample_by_hand(shared, room);
    co_await seastar::sleep(std::chrono::milliseconds{150});
    co_await sample_by_hand(shared, room);
    require(
      events.size() == 13
        && events[7] == device_event{0, state::stale, why::unsampled}
        && std::get<1>(events[12]) == state::in_service,
      "an unsampled pool was not told stale once and in service once");
    // Every shard shows its share; only shard 0 the device families.
    const auto other = co_await seastar::smp::submit_to(1, [] {
        return std::pair{
          storage_gauge("device_share_bytes", "1"),
          storage_gauge("device_state", "1")};
    });
    require(
      other.first > 0 && other.second == -100,
      "a shard other than 0 did not show its share, or showed the "
      "broker-wide state");
}

} // namespace

namespace {

// Waits, a millisecond at a time and for at most `limit`, until `done()`.
template<typename Done>
seastar::future<bool> waited_for(std::chrono::milliseconds limit, Done done) {
    for (std::chrono::milliseconds waited{0}; waited < limit;
         waited += std::chrono::milliseconds{1}) {
        if (co_await done()) co_return true;
        co_await seastar::sleep(std::chrono::milliseconds{1});
    }
    co_return co_await done();
}

// What shard `shard`'s device table holds the spare device to be now.
seastar::future<kwaque::storage::device_state>
spare_state_on(const setup_type* shared, unsigned shard) {
    return seastar::smp::submit_to(shard, [shared, shard] {
        return *shared->stages[shard]->engine()->placement()->state(
          device(spare_device), test_context::clock_type::now());
    });
}

// Arms shard `shard`'s owner to park its first store access, or to refuse
// every access to `failing`.
seastar::future<> on_owner(
  std::vector<test_context>& contexts,
  unsigned shard,
  bool arm,
  std::optional<kwaque::storage::device_store_id> failing = std::nullopt) {
    return seastar::smp::submit_to(
      shard, [table = stage_test_shared{&contexts}, arm, failing] {
          auto& owner = table.owner();
          owner.armed = arm;
          owner.parked = false;
          owner.failing = failing;
      });
}

} // namespace

// Each change of a device's broker-wide state is one event on shard 0: a
// fill and free (low on every shard, then full raised by one shard's write
// refused by a quota, then room) is low, full and in service once each; a
// pool whose sample fails is stale once and in service once it is read again;
// a device the store step set aside is told once as the stage starts. The
// state gauge on shard 0 shows each, and the other shards register no
// broker-wide family.
SEASTAR_TEST_CASE(storage_stage_events_each_change_of_a_devices_state) {
    BOOST_REQUIRE_GE(seastar::this_smp_shard_count(), 3U);
    co_await with_stage(
      [](
        setup_type& setup,
        std::vector<test_context>& contexts) -> seastar::future<> {
          std::vector<device_event> events;
          events.reserve(64);
          // The storage entry, which feeds stalls from the device's own
          // operations, does not run.
          setup.period = std::chrono::hours{1};
          // A fourth configured device the store step set aside.
          setup.configured_count = 4;
          setup.unread = {
            {.index = 3,
             .root = take(runtime::file_path::make("/unread")),
             .device = std::nullopt,
             .why = storage::device_failure_error(
               storage::device_failure::permission)}};
          // A better state is told 100 ms after it first holds.
          setup.view = view_of(
            setup,
            [&events](
              std::uint32_t device,
              broker::device_event_state state,
              broker::device_event_reason reason) noexcept {
                if (events.size() != events.capacity())
                    events.emplace_back(device, state, reason);
            },
            std::chrono::milliseconds{100});
          const auto ended = co_await run_stage(
            setup,
            contexts,
            [](storage_owner&) { return seastar::make_ready_future<>(); },
            false,
            [shared = static_cast<const setup_type*>(&setup), &events](
              storage_owner&) { return events_follow_states(shared, events); });
          if (ended) std::rethrow_exception(ended);
      });
}

// Every shard's engine starts at once: each parks its first store access, and
// all of them park together, which a shard-by-shard start never does. Then
// each is ready.
SEASTAR_TEST_CASE(storage_stage_starts_every_shard_at_once) {
    BOOST_REQUIRE_GE(seastar::this_smp_shard_count(), 2U);
    co_await with_stage(
      [](
        setup_type& setup,
        std::vector<test_context>& contexts) -> seastar::future<> {
          bool all = false;
          const auto ended = co_await run_stage(
            setup,
            contexts,
            [&all](storage_owner&) -> seastar::future<> {
                all = co_await every_shard_parked();
            },
            true);
          BOOST_CHECK(all);
          BOOST_CHECK(!ended);
          if (ended) std::rethrow_exception(ended);
      });
}

// A stop request while every shard's start is parked ends each start at its
// next step; the step raises the abort, and the owners stop cleanly. A
// second request changes nothing.
SEASTAR_TEST_CASE(storage_stage_stop_inside_every_shards_start) {
    co_await with_stage(
      [](
        setup_type& setup,
        std::vector<test_context>& contexts) -> seastar::future<> {
          bool all = false;
          const auto ended = co_await run_stage(
            setup,
            contexts,
            [&all](storage_owner& owners) -> seastar::future<> {
                all = co_await every_shard_parked();
                co_await owners.request_abort();
                co_await owners.request_abort();
            },
            true,
            [shared = static_cast<const setup_type*>(&setup)](
              storage_owner&) -> seastar::future<> {
                // Each start ended at its next step: no shard became ready.
                for (unsigned shard = 0;
                     shard != seastar::this_smp_shard_count();
                     ++shard) {
                    const auto state = co_await seastar::smp::submit_to(
                      shard, [shared, shard] {
                          return shared->stages[shard]->engine()->state();
                      });
                    require(
                      state != kwaque::storage::engine_state::ready,
                      "a start a stop request reached ran to ready");
                }
            });
          BOOST_CHECK(all);
          BOOST_REQUIRE(ended);
          bool aborted = false;
          try {
              std::rethrow_exception(ended);
          } catch (const seastar::abort_requested_exception&) {
              aborted = true;
          } catch (...) {
          }
          BOOST_CHECK(aborted);
      });
}

// A data device one shard's device table fails is set aside there and, by one
// message a shard, failed in every other shard's device table too; nothing is
// told back, and the stage goes on.
SEASTAR_TEST_CASE(storage_stage_carries_a_set_aside_device_to_every_shard) {
    BOOST_REQUIRE_GE(seastar::this_smp_shard_count(), 2U);
    co_await with_stage(
      [](
        setup_type& setup,
        std::vector<test_context>& contexts) -> seastar::future<> {
          // Shard 0 hears the device set aside once, however many shards
          // fail it.
          std::vector<std::pair<std::uint32_t, broker::device_event_reason>>
            asides;
          asides.reserve(8);
          setup.view = view_of(
            setup,
            [&asides](
              std::uint32_t device,
              broker::device_event_state state,
              broker::device_event_reason reason) noexcept {
                if (
                  state == broker::device_event_state::set_aside
                  && asides.size() != asides.capacity())
                    asides.emplace_back(device, reason);
            });
          const auto ended = co_await run_stage(
            setup,
            contexts,
            [](storage_owner&) { return seastar::make_ready_future<>(); },
            false,
            [shared = static_cast<const setup_type*>(&setup),
             &asides](storage_owner& owners) -> seastar::future<> {
                // Three shards fail it, as three of their own writes would.
                for (const unsigned shard : {1U, 0U, 2U}) {
                    if (shard >= seastar::this_smp_shard_count()) continue;
                    co_await seastar::smp::submit_to(shard, [shared] {
                        shared->stages[seastar::this_shard_id()]
                          ->engine()
                          ->placement()
                          ->failed(
                            device(data_device),
                            storage::device_failure_error(
                              storage::device_failure::io_error));
                    });
                }
                // The carries are one message each: within a second every
                // shard holds the device failed.
                for (int waited = 0; waited != 1000; ++waited) {
                    bool all = true;
                    for (unsigned shard = 0;
                         shard != seastar::this_smp_shard_count();
                         ++shard)
                        all = all
                              && co_await data_cause_on(shared, shard)
                                   == storage::device_failure::io_error;
                    if (all) break;
                    co_await seastar::sleep(std::chrono::milliseconds{1});
                }
                co_await owners.invoke_on_all([](stage_type& shard) {
                    auto* engine = shard.engine();
                    require(
                      engine->placement()->cause(device(data_device))
                          == storage::device_failure::io_error
                        && engine->placement()->cause(device(spare_device))
                             == storage::device_failure::none
                        && shard.devices()
                             .devices[*shard.devices().find(
                               device(data_device))]
                             .aside
                        && !engine->failure().failed(),
                      "a data device one shard set aside was not failed in "
                      "every shard's device table, or failed a shard");
                });
                require(
                  asides.size() == 1 && asides[0].first == 1
                    && asides[0].second
                         == broker::device_event_reason::io_error,
                  "a device set aside was not told set aside once");
                require(
                  storage_gauge("device_state", "1") == 6.0,
                  "the state gauge did not show the device failed");
            });
          if (ended) std::rethrow_exception(ended);
      });
}

// A device another shard set aside while this shard's start runs is kept, and
// applied once the start returns ready: the step returns with it failed here.
SEASTAR_TEST_CASE(storage_stage_applies_a_device_told_during_the_start) {
    BOOST_REQUIRE_GE(seastar::this_smp_shard_count(), 3U);
    co_await with_stage(
      [](
        setup_type& setup,
        std::vector<test_context>& contexts) -> seastar::future<> {
          const setup_type* shared = &setup;
          const auto ended = co_await run_stage(
            setup,
            contexts,
            [shared](storage_owner&) -> seastar::future<> {
                require(
                  co_await every_shard_parked(), "the shards did not park");
                co_await seastar::smp::submit_to(2, [shared] {
                    auto* stage = shared->stages[2];
                    stage->told_failed(
                      *stage->devices().find(device(data_device)),
                      storage::device_failure::permission);
                });
            },
            true,
            [shared](storage_owner&) -> seastar::future<> {
                const auto told = co_await data_cause_on(shared, 2);
                const auto other = co_await data_cause_on(shared, 0);
                require(
                  told == storage::device_failure::permission
                    && other == storage::device_failure::none,
                  "a device told while the start ran was not applied once it "
                  "returned, or reached a shard it was not told to");
            });
          if (ended) std::rethrow_exception(ended);
      });
}

// The latch that the stage lends an owner beside the engine is the one that the
// engine's own owners keep their failures in and look at before a proof.
SEASTAR_TEST_CASE(storage_stage_shares_the_control_devices_latch) {
    co_await with_stage(
      [](
        setup_type& setup,
        std::vector<test_context>& contexts) -> seastar::future<> {
          const auto ended = co_await run_stage(
            setup,
            contexts,
            [](storage_owner&) { return seastar::make_ready_future<>(); },
            false,
            [](storage_owner& owners) {
                return owners.invoke_on_all([](stage_type& shard) {
                    const auto& lent = shard.control_latch();
                    require(
                      lent
                        && lent
                             == shard.engine()->append()->held_device_latch(
                               device(store_device)),
                      "the engine keeps a latch of its own");
                });
            });
          if (ended) std::rethrow_exception(ended);
      });
}

// One told while this shard's engine stops is applied at once: what the stop
// still drains is proved there no more.
SEASTAR_TEST_CASE(storage_stage_applies_a_device_told_during_the_stop) {
    BOOST_REQUIRE_GE(seastar::this_smp_shard_count(), 2U);
    co_await with_stage(
      [](
        setup_type& setup,
        std::vector<test_context>& contexts) -> seastar::future<> {
          const setup_type* shared = &setup;
          const auto ended = co_await run_stage(
            setup,
            contexts,
            [](storage_owner&) { return seastar::make_ready_future<>(); },
            false,
            [shared](storage_owner&) -> seastar::future<> {
                const auto told = co_await seastar::smp::submit_to(
                  1, [shared]() -> seastar::future<bool> {
                      auto* stage = shared->stages[1];
                      auto* engine = stage->engine();
                      const auto latch = engine->append()->held_device_latch(
                        device(data_device));
                      require(
                        latch && !latch->failure(),
                        "a data device had no latch, or had failed");
                      auto stopping = engine->stop();
                      stage->told_failed(
                        *stage->devices().find(device(data_device)),
                        storage::device_failure::io_error);
                      const bool kept = latch->failure().has_value();
                      const auto stopped = co_await std::move(stopping);
                      require(
                        stopped.has_value(),
                        "an engine told of a failed device did not stop");
                      co_return kept;
                  });
                require(
                  told,
                  "a device told while the engine stopped was kept for a "
                  "start that never comes");
            });
          if (ended) std::rethrow_exception(ended);
      });
}

// A device one shard's device table fails while other shards' starts still run
// is carried to them and applied once each start returns: the step returns
// with it failed in every shard's device table.
SEASTAR_TEST_CASE(storage_stage_carries_a_set_aside_to_shards_still_starting) {
    BOOST_REQUIRE_GE(seastar::this_smp_shard_count(), 2U);
    co_await with_stage(
      [](
        setup_type& setup,
        std::vector<test_context>& contexts) -> seastar::future<> {
          const setup_type* shared = &setup;
          // Shard 1 starts; every other shard is held at its first store
          // access.
          for (unsigned shard = 0; shard != seastar::this_smp_shard_count();
               ++shard)
              co_await on_owner(contexts, shard, shard != 1);
          std::vector<test_context>* table = &contexts;
          const auto ended = co_await run_stage(
            setup,
            contexts,
            [shared, table](storage_owner&) -> seastar::future<> {
                require(
                  co_await waited_for(
                    std::chrono::seconds{10},
                    [shared]() -> seastar::future<bool> {
                        co_return parked_shards.load()
                            == seastar::this_smp_shard_count() - 1
                          && co_await seastar::smp::submit_to(1, [shared] {
                                 return shared->stages[1]->engine()->state()
                                        == kwaque::storage::engine_state::ready;
                             });
                    }),
                  "shard 1 did not start, or the others did not park");
                // Shard 1's own operation fails the device: its table's
                // verdict reaches the stage through the engine's sink.
                co_await seastar::smp::submit_to(1, [shared] {
                    shared->stages[1]->engine()->placement()->failed(
                      device(data_device),
                      storage::device_failure_error(
                        storage::device_failure::io_error));
                });
                co_await on_every_owner(*table, false, true);
            },
            false,
            [shared](storage_owner&) -> seastar::future<> {
                for (unsigned shard = 0;
                     shard != seastar::this_smp_shard_count();
                     ++shard)
                    require(
                      co_await data_cause_on(shared, shard)
                        == kwaque::storage::device_failure::io_error,
                      "a device one shard set aside while another's start ran "
                      "was not failed in that shard's device table when the "
                      "step returned");
            });
          if (ended) std::rethrow_exception(ended);
      });
}

// A write-side operation held under one shard takes its device out of
// placement on every shard: each shard's storage entry reads the device's
// column of stall stamps across the shards by the stall judge's rule, with
// placement's lower threshold. Shard 1's operation on the spare device marks
// it stalled on shard 0 within a few periods, and its end clears it there.
SEASTAR_TEST_CASE(
  storage_stage_a_stall_under_one_shard_is_seen_on_every_shard) {
    BOOST_REQUIRE_GE(seastar::this_smp_shard_count(), 2U);
    co_await with_stage(
      [](
        setup_type& setup,
        std::vector<test_context>& contexts) -> seastar::future<> {
          auto& stamps = setup.stamps;
          // The judge reads the stamps every 20 ms and never ends anything.
          runtime::production::stall_judge judge{
            stamps,
            {.threshold = std::chrono::hours{1},
             .period = std::chrono::milliseconds{20}},
            [](void*, const runtime::stalled_operation&) noexcept {},
            nullptr};
          require(judge.start().has_value(), "the judge did not start");
          setup.period = std::chrono::milliseconds{20};
          setup.configuration->placement.stalled_nanoseconds = 200'000'000;
          const setup_type* shared = &setup;
          std::exception_ptr failed;
          try {
              const auto ended = co_await run_stage(
                setup,
                contexts,
                [](storage_owner&) { return seastar::make_ready_future<>(); },
                false,
                [shared, &stamps](storage_owner&) -> seastar::future<> {
                    // The spare device is configured index 2.
                    stamps.at(1, 2)->start.store(
                      runtime::production::monotonic_clock::now()
                        .nanoseconds());
                    const auto stalled_on = [shared](unsigned shard) {
                        return [shared, shard]() -> seastar::future<bool> {
                            co_return co_await spare_state_on(shared, shard)
                              == kwaque::storage::device_state::stalled;
                        };
                    };
                    require(
                      co_await waited_for(
                        std::chrono::seconds{3}, stalled_on(0)),
                      "a device another shard holds an operation on was not "
                      "taken out of placement on shard 0");
                    // Each shard reads the column at its own period.
                    require(
                      co_await waited_for(
                        std::chrono::seconds{3}, stalled_on(1)),
                      "a device was not taken out of placement on the shard "
                      "whose operation it holds");
                    stamps.at(1, 2)->start.store(
                      runtime::no_file_operation_in_flight);
                    require(
                      co_await waited_for(
                        std::chrono::seconds{3},
                        [shared]() -> seastar::future<bool> {
                            co_return co_await spare_state_on(shared, 0)
                              != kwaque::storage::device_state::stalled;
                        }),
                      "a device whose operation ended stayed out of "
                      "placement");
                });
              if (ended) std::rethrow_exception(ended);
          } catch (...) {
              failed = std::current_exception();
          }
          judge.stop();
          if (failed) std::rethrow_exception(failed);
      });
}

// Nothing a shard does for itself runs beside another shard's start: while
// shard 1's start is held, shard 0, whose own start returned, completes no
// file operation, so the start's report to the service manager counts only
// the start's own work.
SEASTAR_TEST_CASE(storage_stage_nothing_runs_beside_a_held_start) {
    BOOST_REQUIRE_GE(seastar::this_smp_shard_count(), 2U);
    co_await with_stage(
      [](
        setup_type& setup,
        std::vector<test_context>& contexts) -> seastar::future<> {
          setup.period = std::chrono::milliseconds{20};
          for (const auto& spec : setup.specs)
              setup.probes.push_back(
                storage::idle_probe_spec{
                  .path = take(
                    runtime::file_path::make(
                      spec.root.value() + "/"
                      + std::string{storage::local_deployment_probe_name})),
                  .block = byte_count{4096}});
          co_await on_owner(contexts, 1, true);
          const setup_type* shared = &setup;
          std::vector<test_context>* table = &contexts;
          const auto ended = co_await run_stage(
            setup,
            contexts,
            [shared, table](storage_owner&) -> seastar::future<> {
                require(
                  co_await waited_for(
                    std::chrono::seconds{10},
                    [shared]() -> seastar::future<bool> {
                        co_return parked_shards.load() == 1
                          && shared->stages[0]->engine()->state()
                               == kwaque::storage::engine_state::ready;
                    }),
                  "shard 1 did not park, or shard 0 did not start");
                // Ten periods of the storage entry.
                co_await seastar::sleep(std::chrono::milliseconds{50});
                auto& files = (*table)[0].file_system();
                const auto before = files.statistics().completed;
                co_await seastar::sleep(std::chrono::milliseconds{200});
                const auto after = files.statistics().completed;
                co_await on_every_owner(*table, false, true);
                require(
                  after == before,
                  "shard 0 completed file operations of its own while "
                  "another shard's start was held");
            },
            false);
          if (ended) std::rethrow_exception(ended);
      });
}

// A shard whose start is refused stops the others' starts at once: the step
// ends with its refusal, and no other shard goes on writing behind a store
// whose start was refused.
SEASTAR_TEST_CASE(storage_stage_a_refused_start_stops_every_other_start) {
    BOOST_REQUIRE_GE(seastar::this_smp_shard_count(), 2U);
    co_await with_stage(
      [](
        setup_type& setup,
        std::vector<test_context>& contexts) -> seastar::future<> {
          // Shard 1's start is refused permission on the control device;
          // every other shard's is held at its first store access.
          for (unsigned shard = 0; shard != seastar::this_smp_shard_count();
               ++shard)
              co_await on_owner(
                contexts,
                shard,
                shard != 1,
                shard == 1 ? std::optional{device(store_device)}
                           : std::nullopt);
          const setup_type* shared = &setup;
          std::vector<test_context>* table = &contexts;
          bool stopped = false;
          const auto ended = co_await run_stage(
            setup,
            contexts,
            [shared, table, &stopped](storage_owner&) -> seastar::future<> {
                require(
                  co_await waited_for(
                    std::chrono::seconds{10},
                    []() -> seastar::future<bool> {
                        co_return parked_shards.load()
                          == seastar::this_smp_shard_count() - 1;
                    }),
                  "the other shards did not park");
                stopped = co_await waited_for(
                  std::chrono::seconds{3}, [shared]() -> seastar::future<bool> {
                      co_return shared->stages[0]->stopping();
                  });
                co_await on_every_owner(*table, false, true);
            },
            false);
          require(
            stopped,
            "a held start was not stopped once another shard's start was "
            "refused");
          require(ended != nullptr, "a refused start was served");
          try {
              std::rethrow_exception(ended);
          } catch (const broker::storage_start_refused& refused) {
              require(
                refused.verdict()
                  == broker::
                    start_verdict{broker::start_action::not_configured, broker::start_reason::permission},
                "the step did not end with the refusal that came first");
          } catch (...) {
              require(false, "the step did not end with the refusal");
          }
      });
}

// What shard 0's probe of the spare device has completed: each overwrite of
// its block is a native write and sync there.
std::uint64_t spare_progress(const setup_type& setup) {
    return setup.stamps.at(0, 2)->progress.load();
}
// The spare device's probe file.
std::filesystem::path probe_of(const setup_type& setup, std::size_t ordinal) {
    return std::filesystem::path{setup.specs[ordinal].root.value()}
           / std::string{storage::local_deployment_probe_name};
}

// Shard 0's idle probes, each to its device's probe file, every period.
void probe_every_device(setup_type& setup) {
    setup.period = std::chrono::milliseconds{20};
    for (const auto& spec : setup.specs)
        setup.probes.push_back(
          storage::idle_probe_spec{
            .path = take(
              runtime::file_path::make(
                spec.root.value() + "/"
                + std::string{storage::local_deployment_probe_name})),
            .block = byte_count{4096}});
}

// A probe that fails its device is a write failure there: a data device whose
// probe file its device refuses is kept in shard 0's latch and set aside on
// every shard.
SEASTAR_TEST_CASE(storage_stage_a_probe_that_fails_its_device_sets_it_aside) {
    BOOST_REQUIRE_GE(seastar::this_smp_shard_count(), 2U);
    if (::geteuid() == 0) {
        BOOST_TEST_MESSAGE("root bypasses file permissions");
        co_return;
    }
    co_await with_stage(
      [](
        setup_type& setup,
        std::vector<test_context>& contexts) -> seastar::future<> {
          probe_every_device(setup);
          // The data device's probe file refuses every write.
          {
              std::ofstream made{probe_of(setup, 1)};
          }
          std::filesystem::permissions(
            probe_of(setup, 1),
            std::filesystem::perms::owner_read,
            std::filesystem::perm_options::replace);
          const setup_type* shared = &setup;
          const auto ended = co_await run_stage(
            setup,
            contexts,
            [](storage_owner&) { return seastar::make_ready_future<>(); },
            false,
            [shared](storage_owner& owners) -> seastar::future<> {
                require(
                  co_await waited_for(
                    std::chrono::seconds{5},
                    [shared]() -> seastar::future<bool> {
                        for (unsigned shard = 0;
                             shard != seastar::this_smp_shard_count();
                             ++shard)
                            if (
                              co_await data_cause_on(shared, shard)
                              != kwaque::storage::device_failure::permission)
                                co_return false;
                        co_return true;
                    }),
                  "a data device its probe failed was not set aside on every "
                  "shard");
                co_await owners.invoke_on_all([](stage_type& shard) {
                    if (seastar::this_shard_id() != 0) return;
                    const auto latch
                      = shard.engine()->append()->held_device_latch(
                        device(data_device));
                    require(
                      latch && latch->failure().has_value(),
                      "the probe's failure was not kept in its shard's latch");
                });
            });
          std::filesystem::permissions(
            probe_of(setup, 1),
            std::filesystem::perms::owner_read
              | std::filesystem::perms::owner_write,
            std::filesystem::perm_options::replace);
          if (ended) std::rethrow_exception(ended);
      });
}

// A probe that fails for something that fails no device is made again: while
// the spare device's probe file is a directory, nothing is written there; once
// it is a file again, the probe writes each period.
SEASTAR_TEST_CASE(storage_stage_a_probe_that_fails_is_made_again) {
    co_await with_stage(
      [](
        setup_type& setup,
        std::vector<test_context>& contexts) -> seastar::future<> {
          probe_every_device(setup);
          std::filesystem::create_directory(probe_of(setup, 2));
          setup_type* shared = &setup;
          const auto ended = co_await run_stage(
            setup,
            contexts,
            [](storage_owner&) { return seastar::make_ready_future<>(); },
            false,
            [shared](storage_owner&) -> seastar::future<> {
                co_await seastar::sleep(std::chrono::milliseconds{200});
                const auto refused = spare_progress(*shared);
                co_await seastar::sleep(std::chrono::milliseconds{200});
                require(
                  spare_progress(*shared) == refused,
                  "a probe whose file is a directory wrote its device");
                std::filesystem::remove(probe_of(*shared, 2));
                require(
                  co_await waited_for(
                    std::chrono::seconds{5},
                    [shared, refused]() -> seastar::future<bool> {
                        co_return spare_progress(*shared) > refused + 2;
                    }),
                  "a probe that failed for no device's fault was not made "
                  "again");
            });
          if (ended) std::rethrow_exception(ended);
      });
}

// When the sampler's passes stop, shard 0 tells its devices stale from its own
// samples going stale, as no pass carries that any more.
SEASTAR_TEST_CASE(storage_stage_tells_stale_when_the_passes_stop) {
    co_await with_stage(
      [](
        setup_type& setup,
        std::vector<test_context>& contexts) -> seastar::future<> {
          std::vector<device_event> events;
          events.reserve(16);
          setup.period = std::chrono::hours{1};
          setup.configuration->placement.stale_nanoseconds = 300'000'000;
          setup.view = view_of(
            setup,
            [&events](
              std::uint32_t device,
              broker::device_event_state state,
              broker::device_event_reason reason) noexcept {
                if (events.size() != events.capacity())
                    events.emplace_back(device, state, reason);
            });
          const auto ended = co_await run_stage(
            setup,
            contexts,
            [](storage_owner&) { return seastar::make_ready_future<>(); },
            false,
            [shared = static_cast<const setup_type*>(&setup),
             &events](storage_owner&) -> seastar::future<> {
                co_await sample_by_hand(
                  shared, pool_shares(*shared, 1_GiB, true));
                require(events.empty(), "a sampled device was told");
                // No pass comes again.
                require(
                  co_await waited_for(
                    std::chrono::seconds{3},
                    [&events]() -> seastar::future<bool> {
                        co_return events.size() == 3;
                    }),
                  "devices whose passes stopped were not told stale");
                for (const auto& [device, state, reason] : events)
                    require(
                      state == broker::device_event_state::stale
                        && reason == broker::device_event_reason::unsampled,
                      "a device whose passes stopped was told another state");
                require(
                  storage_gauge("device_state", "0") == 3.0,
                  "the state gauge did not show a device whose passes stopped "
                  "stale");
            });
          if (ended) std::rethrow_exception(ended);
      });
}

// The pool of the control device, and every pool, set before any shard is
// asked.
std::size_t control_pool{0};
const std::vector<std::uint64_t>* asked_pools{nullptr};
std::span<const std::uint64_t> pools() { return *asked_pools; }

// What a shard owes on the control device's pool counts what the next snapshot
// of its metadata takes, and no other pool's does.
SEASTAR_TEST_CASE(storage_stage_owes_what_a_metadata_snapshot_takes) {
    co_await with_stage(
      [](
        setup_type& setup,
        std::vector<test_context>& contexts) -> seastar::future<> {
          const auto control = std::ranges::find_if(
            setup.specs, [](const auto& spec) { return spec.controls(); });
          setup.journal = small_journal(seastar::this_smp_shard_count());
          asked_pools = &setup.pool_filesystems;
          control_pool = static_cast<std::size_t>(
            std::ranges::find(setup.pool_filesystems, control->directory.device)
            - setup.pool_filesystems.begin());
          const auto ended = co_await run_stage(
            setup,
            contexts,
            [](storage_owner&) { return seastar::make_ready_future<>(); },
            false,
            [](storage_owner& owners) -> seastar::future<> {
                co_await owners.invoke_on_all([](stage_type& shard) {
                    const auto snapshot = shard.metadata()->owed();
                    require(
                      snapshot >= byte_count{8_KiB}, "no snapshot is owed");
                    auto owed = shard.engine()->space_owed(pools());
                    owed[control_pool] = byte_count{
                      owed[control_pool].value() + snapshot.value()};
                    require(
                      shard.space_owed().owed == owed,
                      "a snapshot's room was not owed once, on its pool");
                });
            });
          if (ended) std::rethrow_exception(ended);
      });
}

// Each shard's, by its number: what it was given, and what its groups
// record.
std::vector<model::tenant_id> tenants_of_shards;
std::vector<std::optional<model::tenant_id>> tenants_recorded;

// The tenant that vnode 0's shard has recorded is every shard's before any of
// them serves.
SEASTAR_TEST_CASE(storage_stage_gives_every_shard_the_default_tenant) {
    BOOST_REQUIRE_GE(seastar::this_smp_shard_count(), 2U);
    co_await with_stage(
      [](
        setup_type& setup,
        std::vector<test_context>& contexts) -> seastar::future<> {
          setup.journal = small_journal(seastar::this_smp_shard_count());
          tenants_of_shards.assign(seastar::this_smp_shard_count(), {});
          tenants_recorded.assign(seastar::this_smp_shard_count(), {});
          const auto ended = co_await run_stage(
            setup,
            contexts,
            [](storage_owner&) { return seastar::make_ready_future<>(); },
            false,
            [](storage_owner& owners) -> seastar::future<> {
                co_await owners.invoke_on_all([](stage_type& shard) {
                    const auto at = seastar::this_shard_id();
                    tenants_of_shards[at] = shard.metadata()->default_tenant();
                    tenants_recorded[at] = shard.metadata()->recorded_tenant();
                });
            });
          if (ended) std::rethrow_exception(ended);
          BOOST_REQUIRE(tenants_recorded.front());
          BOOST_CHECK(!tenants_recorded.front()->is_nil());
          for (const auto& each : tenants_of_shards)
              BOOST_CHECK(each == *tenants_recorded.front());
          BOOST_CHECK_EQUAL(
            std::ranges::count_if(
              tenants_recorded, [](const auto& of) { return of.has_value(); }),
            1);
      });
}

// Of each shard, by its number: the calls that it made and has no answer to.
std::vector<std::vector<seastar::future<metadata::command_outcome>>>
  requests_left;
metadata::topic_creation topic_asked(std::uint32_t by, std::uint32_t number) {
    std::array<std::uint8_t, model::command_id::width> octets{};
    octets[0] = static_cast<std::uint8_t>(by + 1);
    octets[1] = static_cast<std::uint8_t>(number);
    octets[2] = static_cast<std::uint8_t>(number >> 8U);
    return {
      .request = model::command_id::make(octets).value(),
      .name = model::topic_name::make(
                "t" + std::to_string(by) + "-" + std::to_string(number))
                .value()};
}

// Every shard takes requests for every topic while the shards serve, and a stop
// answers those that are on their way between them.
SEASTAR_TEST_CASE(storage_stage_takes_requests_on_any_shard) {
    BOOST_REQUIRE_GE(seastar::this_smp_shard_count(), 2U);
    constexpr std::uint32_t topics = 12;
    co_await with_stage(
      [](
        setup_type& setup,
        std::vector<test_context>& contexts) -> seastar::future<> {
          setup.journal = small_journal(seastar::this_smp_shard_count());
          requests_left.clear();
          requests_left.resize(seastar::this_smp_shard_count());
          const auto ended = co_await run_stage(
            setup,
            contexts,
            [](storage_owner&) { return seastar::make_ready_future<>(); },
            false,
            [](storage_owner& owners) -> seastar::future<> {
                co_await owners.invoke_on_all(
                  [](stage_type& shard) -> seastar::future<> {
                      const auto here = seastar::this_shard_id();
                      auto& asks = *shard.metadata()->requests();
                      for (std::uint32_t i = 0; i != topics; ++i) {
                          const auto told = co_await asks.create(
                            topic_asked(here, i));
                          BOOST_REQUIRE(told);
                          BOOST_CHECK(
                            told->result == model::metadata_result::applied);
                      }
                  });
                // Each finds what all of them made.
                co_await owners.invoke_on_all(
                  [](stage_type& shard) -> seastar::future<> {
                      auto& asks = *shard.metadata()->requests();
                      for (unsigned by = 0;
                           by != seastar::this_smp_shard_count();
                           ++by)
                          for (std::uint32_t i = 0; i != topics; ++i) {
                              const auto what = topic_asked(by, i);
                              const auto found = co_await asks.find(
                                std::nullopt, what.name);
                              BOOST_REQUIRE(found && *found);
                              const auto again = co_await asks.create(what);
                              BOOST_REQUIRE(again);
                              BOOST_CHECK(
                                again->result
                                == model::metadata_result::same_request);
                              BOOST_CHECK(again->topic() == (*found)->id);
                          }
                  });
                co_await owners.invoke_on_all([](stage_type& shard) {
                    const auto here = seastar::this_shard_id();
                    for (std::uint32_t i = 0; i != 400; ++i)
                        requests_left[here].push_back(
                          shard.metadata()->requests()->create(
                            topic_asked(here, topics + i)));
                });
            });
          if (ended) std::rethrow_exception(ended);
          std::atomic<unsigned> answered{0};
          static std::atomic<unsigned>* counts;
          counts = &answered;
          co_await seastar::smp::invoke_on_all([]() -> seastar::future<> {
              for (auto& one : requests_left[seastar::this_shard_id()]) {
                  BOOST_CHECK(one.available());
                  const auto told = co_await std::move(one);
                  if (!told)
                      BOOST_CHECK(
                        told.error()
                        == model::proposer_outcome::closed_before_acceptance);
                  ++*counts;
              }
              requests_left[seastar::this_shard_id()].clear();
          });
          BOOST_CHECK_EQUAL(
            answered.load(), 400 * seastar::this_smp_shard_count());
      });
}

// Of several shards whose metadata does not fit the one with the most is
// named.
SEASTAR_TEST_CASE(metadata_that_does_not_fit_is_the_fullest_shards) {
    const auto read = [](std::uint64_t held, std::uint64_t most) {
        return broker::metadata_read{{byte_count{held}, byte_count{most}}};
    };
    using reads = std::vector<broker::metadata_read>;
    BOOST_CHECK(
      broker::fullest_that_does_not_fit(
        reads{read(11, 10), read(9, 10), read(30, 10), read(20, 10)})
      == 2U);
    BOOST_CHECK(
      !broker::fullest_that_does_not_fit(reads{read(10, 10), read(0, 10)}));
    BOOST_CHECK(!broker::fullest_that_does_not_fit(reads{}));
    co_return;
}

// A store whose metadata does not fit is refused once every shard was read,
// with what the shard that is named holds.
SEASTAR_TEST_CASE(storage_stage_refuses_metadata_that_does_not_fit) {
    co_await with_stage(
      [](
        setup_type& setup,
        std::vector<test_context>& contexts) -> seastar::future<> {
          const auto shards = seastar::this_smp_shard_count();
          setup.journal = small_journal(shards);
          setup.journal->history_bytes = raft::journal::least_history(
            *setup.journal);
          // Little more than the reservation itself costs.
          setup.limits.state.bytes = byte_count{1'100};
          const auto ended = co_await run_stage(
            setup,
            contexts,
            [](storage_owner&) { return seastar::make_ready_future<>(); },
            false);
          BOOST_REQUIRE(ended);
          try {
              std::rethrow_exception(ended);
          } catch (const broker::storage_start_refused& refused) {
              BOOST_TEST_MESSAGE(refused.what());
              BOOST_CHECK(
                refused.verdict().action
                == broker::start_action::not_configured);
              BOOST_CHECK(
                refused.verdict().reason == broker::start_reason::budget);
              BOOST_REQUIRE(refused.metadata());
              // The shard's share of the ring, rounded up, and its catalog.
              BOOST_CHECK(
                refused.metadata()->held
                == metadata::group_machine::at_rest(setup.journal->groups));
              BOOST_CHECK(!refused.metadata()->fits());
              BOOST_CHECK(
                std::string_view{refused.what()}.find("shard=0 reason=budget")
                != std::string_view::npos);
          }
      });
}

// The space sampler composed on the stage: its first sample is taken before
// its start returns, so every shard's devices are sampled at once and a
// creation at the first instant after is placed, never refused for want of a
// sample; it is joined before the engines stop.
SEASTAR_TEST_CASE(storage_stage_samples_space_before_its_step_returns) {
    co_await with_stage(
      [](
        setup_type& setup,
        std::vector<test_context>& contexts) -> seastar::future<> {
          require(
            !setup.pool_paths.empty()
              && setup.pool_paths.size() == setup.pool_filesystems.size(),
            "the stage's devices made no pool");
          std::vector<device_event> events;
          events.reserve(16);
          setup.view = view_of(
            setup,
            [&events](
              std::uint32_t device,
              broker::device_event_state state,
              broker::device_event_reason reason) noexcept {
                if (events.size() != events.capacity())
                    events.emplace_back(device, state, reason);
            });
          const auto ended = co_await run_stage(
            setup,
            contexts,
            [](storage_owner&) { return seastar::make_ready_future<>(); },
            false,
            [shared = static_cast<const setup_type*>(&setup),
             &events](storage_owner& owners) -> seastar::future<> {
                co_await owners.invoke_on_all([](stage_type& shard) {
                    require(
                      shard.engine()->placement()->state(
                        device(data_device), test_context::clock_type::now())
                        == storage::device_state::stale,
                      "a shard's devices were sampled before the sampler");
                });
                broker::storage_sampling<test_context> sampling{
                  shared,
                  seastar::current_scheduling_group(),
                  seastar::default_smp_service_group(),
                  broker::storage_space_sampler};
                std::exception_ptr failed;
                try {
                    co_await sampling.start();
                    require(
                      sampling.sampler()->samples() >= 1
                        && sampling.sampler()->sample_failures() == 0,
                      "the sampler's start returned before its first pass");
                    // Shard 0 shows each configured device's sampled
                    // filesystem; an index no device has shows nothing.
                    for (int index = 0; index != 8; ++index) {
                        const auto value = storage_gauge(
                          "device_state", std::to_string(index));
                        const auto available = storage_gauge(
                          "device_available_bytes", std::to_string(index));
                        require(
                          index < 3
                            ? (value == 0.0 || value == 1.0) && available > 0
                            : value == -100 && available == -100,
                          "a device's gauges were wrong after the first "
                          "sample");
                    }
                    require(
                      storage_gauge("device_capacity_bytes", "0") > 0
                        && storage_gauge("device_available_bytes", "2") > 0
                        && storage_gauge("space_sample_failures_total") == 0.0
                        && storage_gauge("start_remaining_entries") == 0.0
                        && storage_gauge("space_shortfall_bytes") == 0.0
                        && storage_gauge("wal_renames_refused_total") == 0.0,
                      "the space gauges did not show the first sample");
                    // The storage group within its budget on the shard that
                    // registers most, and every shard within the scrape caps.
                    std::size_t families = 0;
                    std::size_t series = 0;
                    for (const auto& [name, family] :
                         seastar::metrics::impl::get_value_map()) {
                        if (!name.starts_with("storage_")) continue;
                        ++families;
                        series += family.size();
                    }
                    constexpr auto budget = storage::storage_metric_budget();
                    require(
                      families != 0 && families <= budget.families
                        && series <= budget.series,
                      "the storage group passed its budget");
                    const auto widest = co_await seastar::map_reduce(
                      seastar::this_smp_all_shards(),
                      [](unsigned shard) {
                          return seastar::smp::submit_to(shard, [] {
                              std::size_t count = 0;
                              std::size_t enabled = 0;
                              for (const auto& [name, family] :
                                   seastar::metrics::impl::get_value_map()) {
                                  ++count;
                                  for (const auto& [labels, metric] : family)
                                      if (metric && metric->is_enabled())
                                          ++enabled;
                              }
                              return std::pair{count, enabled};
                          });
                      },
                      std::pair<std::size_t, std::size_t>{},
                      [](auto left, auto right) {
                          return std::pair{
                            std::max(left.first, right.first),
                            std::max(left.second, right.second)};
                      });
                    require(
                      widest.first <= metric_shard_families_cap
                        && widest.second <= metric_shard_series_cap,
                      "a shard passed the scrape caps");
                    // Every shard's scrape is taken within the admin's
                    // bounds: a refused snapshot ends the response.
                    co_await seastar::smp::invoke_on_all(
                      []() -> seastar::future<> {
                          namespace mi = seastar::metrics::impl;
                          mi::snapshot_limits limits;
                          limits.families = admin::metrics_snapshot_families;
                          limits.series = admin::metrics_snapshot_series;
                          limits.metadata_bytes
                            = admin::metrics_snapshot_metadata_bytes;
                          limits.value_bytes = admin::metrics_snapshot_bytes;
                          auto taken = mi::get_values(
                            mi::default_handle(), limits);
                          co_await taken.destroy();
                      });
                    co_await owners.invoke_on_all([](stage_type& shard) {
                        auto& placement = *shard.engine()->placement();
                        const auto now = test_context::clock_type::now();
                        require(
                          placement.state(device(data_device), now)
                              == storage::device_state::healthy
                            && placement.state(device(spare_device), now)
                                 == storage::device_state::healthy
                            && placement.choose(byte_count{1_MiB}, now)
                                 .has_value(),
                          "a creation at the first instant after the "
                          "sampler's start was refused");
                    });
                    // A write one shard's quota refused reaches shard 0
                    // through the sampler's own passes: one full event.
                    co_await seastar::smp::submit_to(1, [shared] {
                        shared->stages[1]->engine()->placement()->failed(
                          device(data_device),
                          runtime::make_file_error(
                            runtime::file_failure_code(
                              runtime::file_failure_detail::quota),
                            runtime::file_failure_detail::quota));
                    });
                    for (int waited = 0; waited != 500 && events.empty();
                         ++waited)
                        co_await seastar::sleep(std::chrono::milliseconds{10});
                    const device_event full{
                      1,
                      broker::device_event_state::full,
                      broker::device_event_reason::quota};
                    require(
                      events == told{full},
                      "a full device was not told through the sampler's "
                      "passes");
                } catch (...) {
                    failed = std::current_exception();
                }
                co_await sampling.stop();
                if (failed) std::rethrow_exception(failed);
            });
          if (ended) std::rethrow_exception(ended);
      });
}
