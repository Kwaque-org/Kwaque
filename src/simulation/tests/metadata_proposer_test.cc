#include "src/base/error.h"
#include "src/base/units.h"
#include "src/bytes/fragmented_buffer.h"
#include "src/metadata/apply.h"
#include "src/metadata/commands.h"
#include "src/metadata/group_machine.h"
#include "src/metadata/objects_held.h"
#include "src/metadata/proposer.h"
#include "src/metadata/service.h"
#include "src/metadata/tests/group_fixture.h"
#include "src/metadata/tests/range_fixture.h"
#include "src/model/epoch.h"
#include "src/model/identity.h"
#include "src/model/outcome.h"
#include "src/model/topic_state.h"
#include "src/raft/group_log.h"
#include "src/raft/journal_recovery.h"
#include "src/raft/journal_types.h"
#include "src/raft/single_voter.h"
#include "src/raft/snapshot_pages.h"
#include "src/raft/snapshot_source.h"
#include "src/raft/tests/journal_contract.h"
#include "src/runtime/error.h"
#include "src/runtime/testing/allocation_failures.h"
#include "src/runtime/time.h"
#include "src/simulation/tests/journal_simulation.h"
#include "src/simulation/tests/local_store_fixture.h"
#include "src/simulation/tests/shard_metadata_store.h"
#include "src/storage/format_context.h"
#include "src/storage/local_paths.h"

#include <seastar/core/abort_source.hh>
#include <seastar/core/coroutine.hh>
#include <seastar/core/future.hh>
#include <seastar/testing/test_case.hh>
#include <seastar/testing/thread_test_case.hh>

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <cstdlib>
#include <deque>
#include <map>
#include <memory>
#include <new>
#include <optional>
#include <string>
#include <utility>
#include <vector>

namespace {
using namespace kwaque;
using metadata::command_outcome;
using metadata::testing::epoch;
using metadata::testing::held_group;
using model::metadata_result;
using model::proposer_outcome;
using raft::testing::must;
namespace journal_simulation = raft::testing::journal_simulation;
namespace fixture = simulation::testing::local_store_fixture;
using raft::testing::journal_simulation::device_changes;
using raft::testing::journal_simulation::simulate;
using raft::testing::journal_simulation::simulated;
using simulation::testing::metadata_store;

constexpr std::uint32_t ring = 8;
constexpr raft::group_id vnode(std::uint32_t number) {
    return {raft::group_kind::vnode, number};
}
metadata::command_answer answer_of(const command_outcome& of) {
    BOOST_REQUIRE(of.has_value());
    return *of;
}
// One shard that has every vnode of the ring, and what is proposed to them.
struct plane final {
    explicit plane(const simulated& with)
      : store(with, 1, ring) {
        store.state_bytes = byte_count{2_MiB};
        store.lay_out(1, ring);
        store.make();
        store.serve();
        for (std::uint32_t i = 0; i != ring; ++i)
            clients.emplace_back(i, ring, 300 + i);
    }
    ~plane() { store.end(); }

    [[nodiscard]] metadata::create_topic
    topic(std::uint32_t group, const std::string& name) {
        return clients[group].topic_of(clients[group].name(name));
    }
    seastar::future<command_outcome> commit(
      std::uint32_t group,
      metadata::command_body body,
      std::optional<model::command_id> id = std::nullopt,
      metadata::proposal_terms terms = {}) {
        return store.at(0).proposes()->commit(
          vnode(group), std::move(body), id, terms);
    }
    metadata::command_answer run(
      std::uint32_t group,
      metadata::command_body body,
      std::optional<model::command_id> id = std::nullopt) {
        return answer_of(store.done(commit(group, std::move(body), id)));
    }
    // What takes one of the places that what grows has in the journal.
    seastar::future<metadata::proposer::driver::answer> takes_a_place() {
        return store.at(0).groups()->propose(
          {must(store.at(0).log()->group(vnode(3))),
           metadata::encode_command(clients[3].made(metadata::tick{})).value()},
          raft::journal_lane::ordinary);
    }
    [[nodiscard]] model::command_id id() {
        return metadata::testing::identity<model::command_id>(clients[0].ids);
    }
    [[nodiscard]] const metadata::group_machine& machine() {
        return store.at(0).machine();
    }
    [[nodiscard]] std::uint64_t last(std::uint32_t group) {
        return must(store.at(0).log()->group(vnode(group)))
          ->accepted_index()
          .value();
    }
    [[nodiscard]] std::uint64_t writes() {
        return store.at(0).log()->statistics().writes;
    }
    // What was promised is given back, and the state's sum is what is there.
    void sound() {
        BOOST_CHECK(machine().state().promised() == byte_count{});
        std::uint64_t held = metadata::group_machine::at_rest(ring + 1).value();
        for (std::uint32_t i = 0; i != ring; ++i)
            held += machine().objects(vnode(i))->held();
        BOOST_CHECK_EQUAL(machine().state().held().value(), held);
    }

    metadata_store store;
    std::deque<held_group> clients;
};
} // namespace

// Commands of every group that are proposed in one turn share one write, and
// one that comes a turn later takes its own.
SEASTAR_TEST_CASE(proposer_one_turn_one_write) {
    return simulate([](const simulated& with) {
        plane on{with};
        for (const bool apart : {false, true}) {
            const auto before = on.writes();
            std::vector<seastar::future<command_outcome>> asked;
            for (std::uint32_t i = 0; i != ring; ++i) {
                asked.push_back(
                  on.commit(i, on.topic(i, apart ? "late" : "early")));
                if (apart) journal_simulation::settle();
            }
            for (auto& one : asked) {
                const auto told = answer_of(on.store.done(std::move(one)));
                BOOST_CHECK(told.result == metadata_result::applied);
            }
            BOOST_CHECK_EQUAL(on.writes() - before, apart ? 2U : 1U);
        }
        on.sound();
    });
}

// What the applied state refuses is answered with nothing written and nothing
// kept for it.
SEASTAR_TEST_CASE(proposer_refuses_before_the_log) {
    return simulate([](const simulated& with) {
        plane on{with};
        const auto id = on.id();
        const auto body = on.topic(1, "orders");
        BOOST_CHECK(on.run(1, body, id).result == metadata_result::applied);
        const auto topic = body.topic;
        const auto writes = device_changes(with.files);
        const auto accepted = on.last(1);
        const auto nobody = on.clients[1].here<model::topic_id>();
        const auto refused = [&](metadata::command_body what) {
            return on.run(1, std::move(what)).result;
        };
        auto other = on.topic(1, "elsewhere");
        other.name = body.name;
        BOOST_CHECK(refused(other) == metadata_result::name_taken);
        BOOST_CHECK(
          on.run(1, other, id).result == metadata_result::same_request);
        BOOST_CHECK(
          refused(metadata::seal_topic{topic, epoch(2), {}})
          == metadata_result::stale_epoch);
        BOOST_CHECK(
          refused(metadata::topic_sealed{topic})
          == metadata_result::illegal_transition);
        BOOST_CHECK(
          refused(metadata::delete_topic{nobody, epoch(1), {}})
          == metadata_result::not_found);
        BOOST_CHECK_EQUAL(device_changes(with.files), writes);
        BOOST_CHECK_EQUAL(on.last(1), accepted);
        on.sound();
    });
}

// Whatever ends a proposal before it is accepted, a refused allocation, its
// deadline, its caller or the stop: there is no entry, and what was promised is
// given back.
SEASTAR_TEST_CASE(proposer_commits_or_does_nothing) {
    return seastar::async([] {
#if defined(SEASTAR_ENABLE_ALLOC_FAILURE_INJECTION)
        using runtime::testing::allocation_window;
        const auto sample = std::getenv("KWAQUE_FULL_SWEEPS") != nullptr ? 0U
                                                                         : 60U;
        std::uint64_t refusals = 0;
        const auto swept = runtime::testing::sweep_allocation_failures(
          sample, [&refusals](allocation_window& window) {
              simulate([&window, &refusals](const simulated& with) {
                  plane on{with};
                  const auto body = on.topic(2, "orders");
                  const auto accepted = on.last(2);
                  std::optional<seastar::future<command_outcome>> asked;
                  // All that comes before its acceptance is done in the call.
                  window.open();
                  try {
                      asked.emplace(on.commit(2, body));
                  } catch (const std::bad_alloc&) {
                      // The body's copy.
                  }
                  window.close();
                  std::optional<command_outcome> told;
                  if (asked) told = on.store.done(std::move(*asked));
                  const bool applied = told && *told
                                       && (*told)->result
                                            == metadata_result::applied;
                  BOOST_CHECK_EQUAL(on.last(2) - accepted, applied ? 1U : 0U);
                  if (told && !applied) {
                      ++refusals;
                      BOOST_CHECK(
                        answer_of(*told).result
                        == metadata_result::metadata_exhausted);
                  }
                  on.sound();
                  BOOST_CHECK(
                    on.run(2, body).result
                    == (applied ? metadata_result::name_taken : metadata_result::applied));
              }).get();
          });
        runtime::testing::print_sweep("a proposal", swept);
        BOOST_CHECK_GT(refusals, 0U);
        BOOST_CHECK_EQUAL(swept.leaks, 0U);
#endif
        for (const int how : {0, 1, 2})
            simulate([how](const simulated& with) {
                plane on{with};
                seastar::abort_source leaves;
                metadata::proposal_terms terms;
                if (how == 0) {
                    terms.abort = &leaves;
                    leaves.request_abort();
                } else if (how == 1) {
                    terms.deadline = with.deadlines.now();
                }
                const auto accepted = on.last(2);
                if (how == 2) {
                    // More than the journal takes at once: the last of them
                    // waits as the stop comes.
                    std::vector<
                      seastar::future<metadata::proposer::driver::answer>>
                      before;
                    for (std::uint32_t i = 0;
                         i != on.store.config.pending_proposals;
                         ++i)
                        before.push_back(on.takes_a_place());
                    const auto body = on.topic(2, "orders");
                    auto asked = on.commit(2, body);
                    must(on.store.close(0));
                    for (auto& one : before)
                        static_cast<void>(on.store.done(std::move(one)));
                    const auto told = on.store.done(std::move(asked));
                    BOOST_REQUIRE(!told);
                    BOOST_CHECK(
                      told.error()
                      == proposer_outcome::closed_before_acceptance);
                    on.store.end();
                    on.store.serve();
                    BOOST_CHECK_EQUAL(on.last(2), accepted);
                    on.sound();
                    BOOST_CHECK(
                      on.run(2, body).result == metadata_result::applied);
                    return;
                }
                const auto told = on.store.done(
                  on.commit(2, on.topic(2, "orders"), std::nullopt, terms));
                BOOST_REQUIRE(!told);
                BOOST_CHECK(
                  told.error()
                  == (how == 0 ? proposer_outcome::aborted_before_acceptance : proposer_outcome::timed_out_before_acceptance));
                BOOST_CHECK_EQUAL(on.last(2), accepted);
                on.sound();
            }).get();
    });
}

// Whoever leaves after its command was accepted is told that it may happen, and
// it does: what it adds is in the sum, and what was promised is not.
SEASTAR_TEST_CASE(proposer_left_keeps_its_growth) {
    fixture::environment_options options{.long_run = true};
    // Of each write.
    const auto took = runtime::duration_of(std::chrono::milliseconds{1});
    options.write_latency = {took, took};
    return simulate(
      [](const simulated& with) {
          plane on{with};
          for (const bool by_deadline : {false, true}) {
              seastar::abort_source leaves;
              metadata::proposal_terms terms;
              if (by_deadline)
                  terms.deadline = with.deadlines.now()
                                     .checked_add(
                                       runtime::duration_of(
                                         std::chrono::microseconds{1'500}))
                                     .value();
              else
                  terms.abort = &leaves;
              const auto body = on.topic(3, by_deadline ? "second" : "first");
              const auto before = on.machine().state().held();
              const auto accepted = on.last(3);
              // Another's write is on its way, so that this one is accepted and
              // not yet written as its caller leaves.
              auto other = on.commit(4, on.topic(4, by_deadline ? "d" : "c"));
              journal_simulation::settle();
              auto asked = on.commit(3, body, std::nullopt, terms);
              journal_simulation::settle();
              BOOST_CHECK_EQUAL(on.last(3), accepted + 1);
              if (!by_deadline) leaves.request_abort();
              const auto told = on.store.done(std::move(asked));
              BOOST_REQUIRE(!told);
              BOOST_CHECK(
                told.error()
                == (by_deadline ? proposer_outcome::timed_out_after_acceptance : proposer_outcome::aborted_after_acceptance));
              static_cast<void>(on.store.done(std::move(other)));
              BOOST_CHECK(
                on.run(3, body).result == metadata_result::name_taken);
              BOOST_CHECK(on.machine().state().held() > before);
              on.sound();
          }
      },
      std::move(options));
}

// Two copies of a request that are accepted beside each other change once, and
// each is answered as if it were alone.
SEASTAR_TEST_CASE(proposer_retry_beside_its_first_copy) {
    return simulate([](const simulated& with) {
        plane on{with};
        const auto body = on.topic(5, "orders");
        BOOST_CHECK(on.run(5, body).result == metadata_result::applied);
        const auto id = on.id();
        const metadata::seal_topic seal{body.topic, epoch(1), {}};
        const auto accepted = on.last(5);
        auto one = on.commit(5, seal, id);
        auto other = on.commit(5, seal, id);
        auto third = on.commit(5, seal);
        const auto first = answer_of(on.store.done(std::move(one)));
        BOOST_CHECK(first.result == metadata_result::applied);
        const auto second = answer_of(on.store.done(std::move(other)));
        BOOST_CHECK(first == second);
        // Another request finds its work done.
        const auto last = answer_of(on.store.done(std::move(third)));
        BOOST_CHECK(first == last);
        BOOST_CHECK_EQUAL(on.last(5), accepted + 3);
        const auto* topic = on.machine().objects(vnode(5))->topics.find(
          body.topic);
        BOOST_REQUIRE(topic != nullptr);
        BOOST_CHECK(topic->epoch == epoch(2));
        BOOST_CHECK_EQUAL(topic->answers.size(), 1U);
        // Once it was applied, a copy is told of it with nothing written.
        const auto writes = device_changes(with.files);
        BOOST_CHECK(on.run(5, seal, id) == first);
        BOOST_CHECK(on.run(5, seal) == first);
        BOOST_CHECK_EQUAL(on.last(5), accepted + 3);
        BOOST_CHECK_EQUAL(device_changes(with.files), writes);
        on.sound();
    });
}

// A creation that was answered, or was not, is found by its request ID after
// the power went: there is one topic, and it is told of it.
SEASTAR_TEST_CASE(service_retry_after_a_crash) {
    unsigned found = 0, made = 0;
    for (std::uint64_t cut = 0; cut != 12; ++cut)
        co_await simulate(
          [&](const simulated& with) {
              plane on{with};
              const metadata::topic_creation what{
                .request = on.id(), .name = metadata::testing::named("orders")};
              const auto create = [&] {
                  return on.store.done(on.store.at(0).requests()->create(what));
              };
              std::optional<seastar::future<command_outcome>> before;
              if (cut % 3 == 0) {
                  // The creation's write begins as the power goes.
                  before = on.commit(0, metadata::tick{});
                  journal_simulation::settle();
              }
              auto asked = on.store.at(0).requests()->create(what);
              if (before) {
                  journal_simulation::settle();
                  with.drive.supply->cut = device_changes(with.files);
                  static_cast<void>(on.store.done(std::move(*before)));
              } else if (cut % 3 == 1) {
                  with.drive.supply->events = 0;
              }
              const auto first = on.store.done(std::move(asked));
              if (with.drive.supply->down)
                  on.store.power_back();
              else
                  on.store.lose_power();
              on.store.serve();
              const auto again = answer_of(create());
              if (first) BOOST_CHECK(again.topic() == first->topic());
              const bool kept = again.result == metadata_result::same_request;
              BOOST_CHECK(kept || again.result == metadata_result::applied);
              BOOST_CHECK(kept || !first);
              ++(kept ? found : made);
              BOOST_CHECK(answer_of(create()).topic() == again.topic());
              std::size_t topics = 0;
              for (std::uint32_t i = 0; i != ring; ++i)
                  topics += on.machine().objects(vnode(i))->topics.size();
              BOOST_CHECK_EQUAL(topics, 1U);
              // The ledger's sum was made again of what the log had kept.
              BOOST_CHECK(
                on.store.at(0).requests()->ledger()->planned()
                == on.machine().planned());
              on.sound();
          },
          {.long_run = true, .seed = cut + 1});
    BOOST_CHECK_GT(found, 0U);
    BOOST_CHECK_GT(made, 0U);
    BOOST_TEST_MESSAGE(found << " found, " << made << " made again");
}

// With a journal and a device that are full, what makes more waits, and what
// ends a topic runs to its last step: nothing else would give the room back.
SEASTAR_TEST_CASE(proposer_lanes_by_kind) {
    fixture::environment_options options{.long_run = true};
    options.capacity = byte_count{9_MiB};
    return simulate(
      [](const simulated& with) {
          plane on{with};
          const auto body = on.topic(2, "orders");
          BOOST_CHECK(on.run(2, body).result == metadata_result::applied);
          const auto range = [&]() -> const metadata::range& {
              return *on.machine()
                        .objects({raft::group_kind::vnode, 2})
                        ->ranges.find(body.first_range);
          };
          metadata::testing::draws ids{3};
          BOOST_CHECK(
            on.run(
                2,
                metadata::testing::opening(
                  range(), metadata::testing::identity<model::segment_id>(ids)))
              .result
            == metadata_result::applied);
          journal_simulation::ballast other{with, journal_simulation::unit};
          std::deque<seastar::future<metadata::proposer::driver::answer>>
            filling;
          while (on.store.ceilings.empty()) {
              while (filling.size() != on.store.config.pending_proposals)
                  filling.push_back(on.takes_a_place());
              BOOST_REQUIRE(with.drive.step().get());
              while (!filling.empty() && filling.front().available()) {
                  BOOST_REQUIRE(filling.front().get());
                  filling.pop_front();
              }
          }
          auto waits = on.commit(4, on.topic(4, "more"));
          auto rolls = on.commit(
            2,
            metadata::testing::rolling(
              range(), 5, metadata::testing::identity<model::segment_id>(ids)));
          const auto topic = body.topic;
          for (const auto& step : std::vector<metadata::command_body>{
                 metadata::seal_topic{topic, epoch(1), {}},
                 metadata::seal_range{body.first_range},
                 metadata::testing::sealing_active(range(), 0),
                 metadata::topic_sealed{topic},
                 metadata::delete_topic{topic, epoch(3), {}},
                 metadata::delete_range{body.first_range},
                 metadata::purge_topic{topic}})
              BOOST_CHECK(on.run(2, step).result == metadata_result::applied);
          journal_simulation::pass(with, std::chrono::seconds{3});
          BOOST_CHECK(!waits.available());
          BOOST_CHECK(!rolls.available());
          other.drop();
          const auto told = answer_of(on.store.done(std::move(waits)));
          BOOST_CHECK(told.result == metadata_result::applied);
          // What it waited to roll is gone by now.
          const auto rolled = answer_of(on.store.done(std::move(rolls)));
          BOOST_CHECK(rolled.result == metadata_result::not_found);
          for (auto& one : filling)
              static_cast<void>(on.store.done(std::move(one)));
          on.sound();
      },
      std::move(options));
}

namespace {
// Every command of a journal, as it lies there.
class recording_machine final {
public:
    using result_type = metadata::group_machine::result_type;
    struct grant_type final {};
    void stamp(const raft::log_command&) noexcept {}
    result_type apply(const raft::log_command& of) noexcept {
        found.push_back(
          {of.group, of.at.index, raft::testing::text_of(of.data)});
        return {};
    }
    std::unique_ptr<raft::snapshot_source> walk(raft::group_id) {
        return nullptr;
    }
    byte_count state_bytes(raft::group_id) const noexcept { return {}; }
    seastar::future<runtime::result<void>>
    restore(raft::group_id, raft::snapshot_pages&) {
        return seastar::make_ready_future<runtime::result<void>>(
          raft::refused(errc::unsupported_format));
    }
    struct one final {
        raft::group_id group;
        raft::log_index at;
        std::string wire;
    };
    std::vector<one> found;
};
std::vector<metadata::testing::page> state_of(plane& on, std::uint32_t number) {
    seastar::abort_source never;
    const auto log = must(on.store.at(0).log()->group(vnode(number)));
    const auto now = must(on.store.done(on.store.at(0).groups()->take(
      log, raft::log_index{log->applied().value() - 1}, never)));
    return metadata::testing::pages_of(*now.state);
}
} // namespace

// The log of one store, read from another whose device has blocks of another
// size, makes the same state: nothing that is local is in it.
SEASTAR_TEST_CASE(proposer_state_is_the_logs_alone) {
    std::vector<recording_machine::one> commands;
    std::vector<std::vector<metadata::testing::page>> states;
    for (const std::uint32_t alignment : {4'096U, 16'384U})
        co_await simulate([&](const simulated& with) {
            plane on{with};
            on.store.config.alignment
              = storage::storage_alignment::make(byte_count{alignment}).value();
            on.store.end();
            for (const auto& name : on.store.names(0))
                must(on.store.done(with.files.remove_file(
                  storage::local_child_path(
                    on.store.directory(0), must(runtime::file_name::make(name)))
                    .value())));
            on.store.parts[0].started = false;
            on.store.lay_out(1, ring);
            on.store.make();
            on.store.serve();
            if (states.empty()) {
                for (std::uint32_t i = 0; i != 64; ++i) {
                    const auto body = on.topic(
                      i % ring, "t" + std::to_string(i) + "-");
                    BOOST_REQUIRE(
                      on.run(i % ring, body).result
                      == metadata_result::applied);
                    if (i % 3 == 0)
                        on.run(
                          i % ring,
                          metadata::delete_topic{body.topic, epoch(1), {}});
                }
                for (std::uint32_t i = 0; i != ring; ++i)
                    states.push_back(state_of(on, i));
                recording_machine all;
                static_cast<void>(on.store.read_into(0, all));
                commands = std::move(all.found);
                return;
            }
            // Each after what its group begins with, which is the store's own.
            for (const auto& one : commands) {
                if (one.group.kind != raft::group_kind::vnode) continue;
                auto& log = *on.store.at(0).log();
                const auto group = must(log.group(one.group));
                if (one.at <= group->accepted_index()) continue;
                raft::testing::staged_batch batch;
                batch.append(
                  group,
                  std::nullopt,
                  {{log.start_number(), raft::entry_kind::command, one.wire}});
                auto reported = batch.batch.reported();
                must(on.store.done(log.write(batch.batch)));
                must(on.store.done(std::move(reported)));
            }
            on.store.serve();
            for (std::uint32_t i = 0; i != ring; ++i) {
                auto now = state_of(on, i);
                // The first page is the group's own state, of its own store.
                BOOST_REQUIRE_EQUAL(now.size(), states[i].size());
                for (std::size_t page = 1; page < now.size(); ++page)
                    BOOST_CHECK(now[page] == states[i][page]);
            }
        });
    BOOST_CHECK_GT(commands.size(), 80U);
}
