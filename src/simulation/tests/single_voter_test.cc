#include "src/base/units.h"
#include "src/model/outcome.h"
#include "src/raft/group_log.h"
#include "src/raft/journal.h"
#include "src/raft/journal_recovery.h"
#include "src/raft/journal_types.h"
#include "src/raft/single_voter.h"
#include "src/raft/tests/journal_harness.h"
#include "src/raft/tests/log_model.h"
#include "src/runtime/error.h"
#include "src/runtime/testing/allocation_failures.h"
#include "src/simulation/fake_file.h"
#include "src/simulation/tests/journal_simulation.h"

#include <seastar/core/abort_source.hh>
#include <seastar/core/future.hh>
#include <seastar/testing/thread_test_case.hh>
#include <seastar/util/critical_alloc_section.hh>

#include <boost/test/unit_test.hpp>

#include <algorithm>
#include <array>
#include <cstdint>
#include <map>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

// The driver of a shard's groups of one voter, over a machine that remembers
// what it applied, on a simulated device.
namespace {
using namespace kwaque;
using namespace kwaque::raft;
using namespace kwaque::raft::testing;
using namespace kwaque::raft::testing::journal_simulation;
using model::proposer_outcome;

struct applied_command final {
    std::uint32_t group;
    std::uint64_t index, term, stamp;
    // What its proposer calls it.
    std::uint64_t name;
    bool operator==(const applied_command&) const = default;
};

// Numbers in a command's bytes, the low one first.
void put_number(std::span<char> into, std::uint64_t value) {
    for (std::size_t i = 0; i != 8; ++i)
        into[i] = static_cast<char>(value >> (8 * i));
}
std::uint64_t number_of(std::string_view from) {
    std::uint64_t value = 0;
    for (std::size_t i = 8; i-- != 0;)
        value = value << 8U | static_cast<unsigned char>(from[i]);
    return value;
}

// What each command is given, counted for as long as anybody holds it.
class counted_grant final {
public:
    counted_grant() noexcept = default;
    explicit counted_grant(std::uint64_t& held) noexcept
      : held_(&held) {
        ++held;
    }
    counted_grant(counted_grant&& other) noexcept
      : held_(std::exchange(other.held_, nullptr)) {}
    counted_grant& operator=(counted_grant&&) = delete;
    counted_grant(const counted_grant&) = delete;
    counted_grant& operator=(const counted_grant&) = delete;
    ~counted_grant() {
        if (held_) --*held_;
    }

private:
    std::uint64_t* held_{nullptr};
};

class machine final {
public:
    using result_type = applied_command;
    using grant_type = counted_grant;
    static constexpr std::size_t stamp_at = 24;

    void stamp(const log_command& of) noexcept {
        auto& last = stamps_[of.group.number];
        last = std::max(last + 1, now);
        std::array<char, 8> raw;
        put_number(raw, last);
        BOOST_REQUIRE(of.data.overwrite(byte_count{stamp_at}, raw));
        ++accepted;
        // What the case writes down is no part of the driver's acceptance.
        seastar::memory::scoped_critical_alloc_section aside;
        placed.push_back(
          {of.group.number,
           of.at.index.value(),
           of.at.term.value(),
           last,
           number_of(text_of(of.data))});
    }
    result_type apply(const log_command& of) noexcept {
        const auto text = text_of(of.data);
        const applied_command done{
          of.group.number,
          of.at.index.value(),
          of.at.term.value(),
          number_of(std::string_view{text}.substr(stamp_at)),
          number_of(text)};
        auto& last = stamps_[of.group.number];
        last = std::max(last, done.stamp);
        applied.push_back(done);
        texts.push_back(text);
        return done;
    }

    std::unique_ptr<snapshot_source> walk(group_id) {
        throw std::logic_error("no case here takes a snapshot");
    }
    [[nodiscard]] byte_count state_bytes(group_id) const noexcept { return {}; }
    // What one holds is not looked at.
    seastar::future<runtime::result<void>>
    restore(group_id, snapshot_pages& pages) {
        for (;;) {
            const auto page = co_await pages.next();
            if (!page) co_return runtime::failure(page.error());
            if (!*page) co_return runtime::result<void>{};
        }
    }

    std::uint64_t now{1000}, accepted{0};
    // What was accepted, whatever became of it, and what was applied.
    std::vector<applied_command> placed, applied;
    std::vector<std::string> texts;

private:
    std::array<std::uint64_t, 8> stamps_{};
};
using driver = single_voter<machine>;

// One life after another of a journal, its machine and their driver.
class stage final {
public:
    explicit stage(
      const simulated& on,
      const journal_config& config = short_files(),
      std::uint32_t groups = 2)
      : with(on)
      , shard(
          on.journal(config, {.free_files = 3, .terms_are_numbers = true})) {
        create(*shard, groups);
        // What each begins with is applied by a start.
        must(shard->close());
        start();
    }
    ~stage() {
        if (now) static_cast<void>(close());
        // Whatever became of a command, what it was given went with it.
        BOOST_CHECK_EQUAL(granted, 0U);
    }

    void drive() {
        now.emplace(
          state,
          *shard->log,
          voter(7).broker,
          seastar::current_scheduling_group());
        must(now->start());
    }
    runtime::result<void> close() {
        auto ended = shard->closed_by(now->close());
        now.reset();
        return ended;
    }
    // The machine of a new life has what its start applied.
    void start() {
        state = machine{};
        auto replay = driver::replaying(state, shard->opener());
        shard->log.reset();
        shard->open(&replay);
        drive();
    }
    void restart() {
        must(close());
        start();
    }
    void lose_power() {
        with.drive.supply->down = true;
        must(with.drive.drive.lifecycle(with.files.crash()).get());
        crashed();
    }
    // After one, whoever armed it.
    void crashed() {
        static_cast<void>(close());
        power_back(with, *shard);
        start();
    }

    [[nodiscard]] driver::command
    command_to(std::uint32_t group, std::uint64_t name, std::size_t size = 40) {
        std::string text(size, 'x');
        put_number(text, name);
        return {
          must(shard->log->group(vnode(group))),
          bytes_of(text),
          counted_grant{granted}};
    }
    // One that must end with no result, and so.
    void
    ends(seastar::future<driver::answer> asked, proposer_outcome as) const {
        const auto told = shard->done(std::move(asked));
        BOOST_REQUIRE(!told);
        BOOST_CHECK(outcome_of(told.error()) == as);
    }
    // One that must have a result.
    void applied(seastar::future<driver::answer> asked) const {
        const auto told = shard->done(std::move(asked));
        BOOST_REQUIRE(told);
    }
    seastar::future<driver::answer> propose(
      std::uint32_t group,
      std::uint64_t name,
      std::size_t size = 40,
      seastar::abort_source* abort = nullptr,
      std::optional<runtime::monotonic_time> deadline = std::nullopt) {
        return now->propose(
          command_to(group, name, size),
          journal_lane::ordinary,
          abort,
          deadline);
    }

    const simulated& with;
    std::unique_ptr<fake_shard> shard;
    std::uint64_t granted{0};
    machine state;
    std::optional<driver> now;
};

std::optional<proposer_outcome> outcome(const driver::answer& of) {
    return of ? std::nullopt : outcome_of(of.error());
}
std::vector<std::uint64_t> names(const machine& of, std::uint32_t group) {
    std::vector<std::uint64_t> found;
    for (const auto& one : of.applied)
        if (one.group == group) found.push_back(one.name);
    return found;
}
// Each command of a group once, in the order of its log and of its stamps.
void sound(const machine& of) {
    std::map<std::uint32_t, applied_command> last;
    for (const auto& one : of.applied) {
        if (const auto at = last.find(one.group); at != last.end()) {
            BOOST_CHECK_GT(one.index, at->second.index);
            BOOST_CHECK_GE(one.term, at->second.term);
            BOOST_CHECK_GT(one.stamp, at->second.stamp);
        }
        last.insert_or_assign(one.group, one);
    }
}
} // namespace

SEASTAR_THREAD_TEST_CASE(a_command_is_stamped_applied_and_answered) {
    simulate([](const simulated& with) {
        stage on{with};
        const auto one = on.shard->done(on.propose(0, 11));
        BOOST_REQUIRE(one);
        BOOST_CHECK_EQUAL(one->name, 11U);
        BOOST_CHECK_EQUAL(one->index, 2U);
        BOOST_CHECK_EQUAL(one->stamp, 1000U);
        // The clock stands still, and the stamps of a group do not.
        const auto next = on.shard->done(on.propose(0, 12));
        BOOST_REQUIRE(next);
        BOOST_CHECK_EQUAL(next->stamp, 1001U);
        const auto other = on.shard->done(on.propose(1, 12));
        BOOST_REQUIRE(other);
        BOOST_CHECK_EQUAL(other->group, 1U);
        BOOST_CHECK_EQUAL(other->stamp, 1000U);
        const auto before = on.state.applied;
        on.restart();
        BOOST_CHECK(on.state.applied == before);
        sound(on.state);
    }).get();
}

// A journal whose commands its machine was not given has none that it may go on
// from.
SEASTAR_THREAD_TEST_CASE(a_machine_without_its_groups_is_refused) {
    simulate([](const simulated& with) {
        auto shard = with.journal(short_files(), all_files());
        shard->create(0);
        machine state;
        driver now{
          state,
          *shard->log,
          voter(7).broker,
          seastar::current_scheduling_group()};
        const auto started = now.start();
        BOOST_REQUIRE(!started);
        BOOST_CHECK(started.error().code() == errc::invalid_argument);
        must(shard->close());
    }).get();
}

// One on another broker, and this one beside another or beside a learner.
SEASTAR_THREAD_TEST_CASE(a_group_with_another_voter_is_refused) {
    const auto with_learner = group_configuration::make(
                                {.voters = {voter(7)}, .learners = {voter(9)}})
                                .value();
    for (const auto& members : {voters({9}), voters({7, 9}), with_learner})
        simulate([&members](const simulated& with) {
            auto shard = with.journal(short_files(), all_files());
            shard->create(0);
            const auto group = must(shard->log->group(vnode(1)));
            staged_batch first;
            first.batch.put_hard_state(
              group, {log_term{1}, voter(7), log_index{}, voter(7).replica});
            first.append(group, log_index{1}, {configured(1, members)});
            must(shard->write(first));
            machine state;
            driver now{
              state,
              *shard->log,
              voter(7).broker,
              seastar::current_scheduling_group()};
            const auto started = now.start();
            BOOST_REQUIRE(!started);
            BOOST_CHECK(started.error().code() == errc::unsupported_format);
            must(shard->close());
        }).get();
}

// A deadline or an abort ends a proposal that waits, and only the wait of one
// that is accepted.
SEASTAR_THREAD_TEST_CASE(deadline_each_side) {
    fixture::environment_options options{.long_run = true};
    constexpr runtime::monotonic_duration held{10'000'000};
    options.write_latency = {held, held};
    simulate(
      [](const simulated& with) {
          auto config = short_files();
          config.pending_proposal_bytes = config.cohort_bytes;
          config.pending_proposals = 4;
          stage on{with, config};
          // It is being written until long after the deadline.
          auto writing = on.propose(0, 1);
          settle();
          seastar::abort_source leaves;
          const auto soon = *with.deadlines.now().checked_add(
            runtime::monotonic_duration{2'000'000});
          auto left = on.propose(0, 2, 40, &leaves);
          auto late = on.propose(1, 3, 40, nullptr, soon);
          auto more = on.propose(0, 4);
          settle();
          BOOST_CHECK_EQUAL(on.state.accepted, 4U);
          // Every unit is taken: these wait.
          seastar::abort_source gives_up;
          auto gone = on.propose(0, 5, 40, &gives_up);
          auto expires = on.propose(1, 6, 40, nullptr, soon);
          settle();
          BOOST_CHECK_EQUAL(on.state.accepted, 4U);
          BOOST_CHECK_EQUAL(on.granted, 6U);
          BOOST_CHECK(!gone.available() && !expires.available());
          gives_up.request_abort();
          leaves.request_abort();
          settle();
          BOOST_REQUIRE(gone.available() && left.available());
          BOOST_CHECK(
            outcome(gone.get()) == proposer_outcome::aborted_before_acceptance);
          BOOST_CHECK(
            outcome(left.get()) == proposer_outcome::aborted_after_acceptance);
          // One that left after it was accepted still has to be applied.
          BOOST_CHECK_EQUAL(on.granted, 5U);
          on.ends(
            std::move(expires), proposer_outcome::timed_out_before_acceptance);
          const auto told = on.shard->done(std::move(late));
          BOOST_CHECK(
            outcome(told) == proposer_outcome::timed_out_after_acceptance);
          BOOST_CHECK(on.state.applied.empty());
          BOOST_CHECK_EQUAL(on.granted, 4U);
          on.applied(std::move(writing));
          on.applied(std::move(more));
          must(on.close());
          // Whoever left, what was accepted is applied, and nothing else.
          BOOST_CHECK(
            (names(on.state, 0) == std::vector<std::uint64_t>{1, 2, 4}));
          BOOST_CHECK((names(on.state, 1) == std::vector<std::uint64_t>{3}));
          sound(on.state);
      },
      std::move(options))
      .get();
}

// Every allocation of a proposal's comes before it is accepted: one that fails
// leaves nothing behind, and the next proposal is as if it had never been.
SEASTAR_THREAD_TEST_CASE(accept_or_nothing) {
    simulate([](const simulated& with) {
        if (!runtime::testing::allocation_failures_available) return;
        // One proposal takes every unit: one that is refused and keeps any
        // leaves the next one waiting for ever.
        auto config = short_files();
        config.pending_proposal_bytes = config.cohort_bytes;
        config.pending_proposals = 1;
        stage on{with, config};
        std::uint64_t name = 100, refused = 0;
        for (std::uint64_t point = 0;; ++point) {
            auto one = on.command_to(0, name);
            const auto index = one.group->accepted_index();
            const auto held = on.shard->log->history_held();
            const auto accepted = on.state.accepted;
            std::optional<seastar::future<driver::answer>> asked;
            bool failed = false;
            {
                runtime::testing::allocation_window window{point};
                window.open();
                try {
                    asked.emplace(
                      on.now->propose(std::move(one), journal_lane::ordinary));
                } catch (const std::bad_alloc&) {
                }
                window.close();
                failed = window.points() > point;
            }
            if (!failed) {
                on.applied(std::move(*asked));
                break;
            }
            ++refused;
            if (on.state.accepted == accepted && !asked)
                BOOST_CHECK_EQUAL(on.granted, 0U);
            if (on.state.accepted != accepted) {
                // It failed past acceptance, where only the answer is left.
                BOOST_CHECK_EQUAL(on.state.accepted, accepted + 1);
                static_cast<void>(on.shard->done(std::move(*asked)));
            } else {
                if (asked) {
                    try {
                        const auto told = on.shard->done(std::move(*asked));
                        BOOST_REQUIRE(!told);
                        BOOST_CHECK(
                          !(told.error().end != proposal_end::refused));
                        BOOST_CHECK(
                          told.error().cause.code()
                          == errc::resource_exhausted);
                    } catch (const std::bad_alloc&) {
                    }
                }
                const auto group = must(on.shard->log->group(vnode(0)));
                BOOST_CHECK(group->accepted_index() == index);
                BOOST_CHECK(on.shard->log->history_held() == held);
                BOOST_CHECK_EQUAL(on.granted, 0U);
            }
            const auto next = on.shard->done(on.propose(0, ++name));
            BOOST_REQUIRE(next);
            BOOST_CHECK_EQUAL(next->name, name);
            ++name;
        }
        BOOST_CHECK_GT(refused, 5U);
        sound(on.state);
    }).get();
}

SEASTAR_THREAD_TEST_CASE(stop_in_the_middle) {
    simulate([](const simulated& with) {
        auto config = short_files();
        config.pending_proposal_bytes = config.cohort_bytes;
        config.pending_proposals = 4;
        stage on{with, config};
        std::vector<seastar::future<driver::answer>> asked;
        for (std::uint64_t name = 1; name != 8; ++name) {
            asked.push_back(on.propose(name % 2, name));
            settle();
        }
        const auto accepted = on.state.accepted;
        BOOST_CHECK_GT(accepted, 1U);
        BOOST_CHECK_LT(accepted, 7U);
        BOOST_CHECK(on.state.applied.empty());
        must(on.close());
        for (std::uint64_t i = 0; i != asked.size(); ++i) {
            const auto told = asked[i].get();
            if (i < accepted) {
                BOOST_REQUIRE(told);
                BOOST_CHECK_EQUAL(told->name, i + 1);
            } else {
                BOOST_CHECK(
                  outcome(told) == proposer_outcome::closed_before_acceptance);
            }
        }
        BOOST_CHECK_EQUAL(on.state.applied.size(), accepted);
    }).get();
}

// The write that fails, and whatever of it reached the device, answers nobody:
// what was accepted has no result, and what waited was never accepted.
SEASTAR_THREAD_TEST_CASE(failed_write_answers_no_result) {
    using runtime::builtin_fault_point;
    using runtime::fault_action;
    auto config = short_files();
    config.pending_proposal_bytes = config.cohort_bytes;
    config.pending_proposals = 4;
    std::uint64_t before = 0;
    simulate([&](const simulated& with) {
        stage on{with, config};
        BOOST_REQUIRE(on.shard->done(on.propose(0, 1)));
        before = with.occurrences(
          builtin_fault_point::file_write, on.shard->path());
    }).get();
    // The write in flight, the one that forms behind it, and none: the device
    // then fails under another owner of its.
    for (const std::uint64_t nth : {1U, 2U, 0U})
        for (const auto action :
             {fault_action::file_failure_before_effect,
              fault_action::file_failure_after_prefix}) {
            fixture::environment_options options{.long_run = true};
            if (nth != 0)
                options.faults.push_back(
                  fixture::fault_at(
                    1,
                    builtin_fault_point::file_write,
                    std::nullopt,
                    before + nth,
                    action));
            simulate(
              [&](const simulated& with) {
                  stage on{with, config};
                  BOOST_REQUIRE(on.shard->done(on.propose(0, 1)));
                  std::vector<seastar::future<driver::answer>> asked;
                  for (std::uint64_t name = 2; name != 9; ++name) {
                      asked.push_back(on.propose(name % 2, name));
                      settle();
                  }
                  const auto accepted = on.state.accepted - 1;
                  BOOST_CHECK_GT(accepted, 1U);
                  BOOST_CHECK_LT(accepted, asked.size());
                  if (nth == 0)
                      on.shard->latch->observe(
                        runtime::make_file_error(
                          errc::io_failure,
                          runtime::file_failure_detail::device_io));
                  std::uint64_t answered = 1;
                  for (std::uint64_t i = 0; i != asked.size(); ++i) {
                      const auto told = on.shard->done(std::move(asked[i]));
                      if (told) {
                          // The write before the one that failed.
                          BOOST_CHECK(nth == 2 && i == 0);
                          ++answered;
                          continue;
                      }
                      BOOST_CHECK(
                        outcome(told)
                        == ((told.error().end != proposal_end::refused) ? proposer_outcome::closed_after_acceptance : proposer_outcome::closed_before_acceptance));
                      if (i >= accepted + (nth == 2 ? 1 : 0))
                          BOOST_CHECK(
                            !(told.error().end != proposal_end::refused));
                      if (i < accepted)
                          BOOST_CHECK(
                            (told.error().end != proposal_end::refused));
                  }
                  BOOST_CHECK_EQUAL(answered, nth == 2 ? 2U : 1U);
                  BOOST_CHECK_EQUAL(on.state.applied.size(), answered);
                  const auto writes = with.submitted(
                    fake_submission_kind::write);
                  BOOST_CHECK(
                    outcome(on.shard->done(on.propose(0, 9)))
                    == proposer_outcome::closed_before_acceptance);
                  BOOST_CHECK(!on.close());
                  BOOST_CHECK_EQUAL(
                    with.submitted(fake_submission_kind::write), writes);
                  on.shard->end();
                  on.start();
                  BOOST_CHECK_GE(on.state.applied.size(), answered);
                  BOOST_CHECK_LE(on.state.applied.size(), accepted + 2);
                  sound(on.state);
              },
              std::move(options))
              .get();
        }
}

namespace {
// What a power loss leaves of a write that had not ended: nothing, half of its
// sectors, all of it.
fixture::environment_options keeping(std::uint8_t percent) {
    fixture::environment_options options{.long_run = true};
    options.crash = simulation::fake_crash_policy{.data_percent = percent};
    return options;
}
constexpr std::array<std::uint8_t, 3> kept_percents{0, 50, 100};
// The power goes as the write in flight ends: what its end lets begin is lost,
// or left as the case's crash leaves it.
void lose_the_next_write(const simulated& with) {
    with.drive.supply->cut = device_changes(with.files);
}
} // namespace

// Commands of many groups that are proposed in one turn share a write; one that
// is proposed once another's write is under way takes the next.
SEASTAR_THREAD_TEST_CASE(one_turn_one_write) {
    simulate([](const simulated& with) {
        stage on{with, short_files(), 4};
        const auto writes = [&on] {
            return on.shard->log->statistics().writes;
        };
        for (const bool apart : {false, true}) {
            const auto before = writes();
            std::vector<seastar::future<driver::answer>> asked;
            for (std::uint32_t group = 0; group != 4; ++group) {
                asked.push_back(on.propose(group, 1));
                if (apart) journal_simulation::settle();
            }
            for (auto& one : asked)
                on.applied(std::move(one));
            BOOST_CHECK_EQUAL(writes() - before, apart ? 2U : 1U);
        }
    }).get();
}

// Whatever the crash, a group finds the first of its commands, those answered
// among them, and nothing is promised of two groups together.
SEASTAR_THREAD_TEST_CASE(a_crash_keeps_what_was_answered) {
    std::uint64_t lost = 0, cuts = 0;
    // Sizes that leave the forming write, or the file, a record short of room.
    for (const std::size_t size : {40UL, 31'000UL, 60'000UL})
        for (const auto percent : kept_percents)
            // At every change that they make to the device, and once uncut.
            for (std::uint64_t cut = 0, went = 1; went != 0; ++cut)
                simulate(
                  [&](const simulated& with) {
                      stage on{with, short_files(), 3};
                      // The head is left while they are written.
                      if (size == 60'000UL)
                          for (std::uint64_t name = 100; name != 112; ++name)
                              on.applied(on.propose(2, name, size));
                      std::vector<seastar::future<driver::answer>> asked;
                      with.drive.supply->cut = device_changes(with.files) + cut;
                      for (std::uint64_t name = 1; name != 5; ++name)
                          for (const std::uint32_t group : {0U, 1U})
                              asked.push_back(on.propose(group, name, size));
                      std::array<std::uint64_t, 2> answered{};
                      for (auto& one : asked)
                          if (const auto told = on.shard->done(std::move(one)))
                              answered.at(told->group) = told->name;
                      went = with.drive.supply->down ? 1 : 0;
                      cuts += went;
                      on.crashed();
                      for (const std::uint32_t group : {0U, 1U}) {
                          const auto held = names(on.state, group);
                          for (std::size_t i = 0; i != held.size(); ++i)
                              BOOST_CHECK_EQUAL(held[i], i + 1);
                          BOOST_CHECK_GE(held.size(), answered.at(group));

                          lost += held.size() != 4 ? 1 : 0;
                      }

                      sound(on.state);
                  },
                  keeping(percent))
                  .get();
    BOOST_TEST_MESSAGE(cuts << " cuts, " << lost << " lost a command");
    BOOST_CHECK_GT(cuts, 30U);
    BOOST_CHECK_GT(lost, 10U);
}

// No two entries share an index and a term, whatever was lost between them: one
// that was accepted and lost is followed by another at its index.
SEASTAR_THREAD_TEST_CASE(new_term_after_a_start) {
    for (const auto percent : kept_percents)
        simulate(
          [percent](const simulated& with) {
              stage on{with};
              std::uint64_t name = 0, lost = 0;
              std::map<std::pair<std::uint64_t, std::uint64_t>, std::uint64_t>
                seen;
              for (unsigned life = 0; life != 6; ++life) {
                  const auto term = on.now->term().value();
                  auto first = on.propose(0, ++name);
                  settle();
                  auto behind = on.propose(0, ++name);
                  settle();
                  lose_the_next_write(with);
                  on.applied(std::move(first));
                  on.ends(
                    std::move(behind),
                    proposer_outcome::closed_after_acceptance);
                  for (const auto& one : on.state.placed) {
                      const auto [at, fresh] = seen.try_emplace(
                        {one.index, one.term}, one.name);
                      BOOST_CHECK_EQUAL(at->second, one.name);
                  }
                  on.crashed();
                  BOOST_CHECK_GT(on.now->term().value(), term);
                  if (names(on.state, 0).back() != name) ++lost;
              }
              BOOST_CHECK_EQUAL(lost != 0, percent != 100);
              sound(on.state);
          },
          keeping(percent))
          .get();
}

SEASTAR_THREAD_TEST_CASE(a_quiet_start_writes_its_footers_alone) {
    simulate([](const simulated& with) {
        stage on{with};
        BOOST_REQUIRE(on.shard->done(on.propose(0, 1)));
        must(on.close());
        const auto writes = with.submitted(fake_submission_kind::write);
        on.start();
        settle();
        BOOST_CHECK_EQUAL(
          with.submitted(fake_submission_kind::write), writes + 3);
        must(on.close());
        BOOST_CHECK_EQUAL(
          with.submitted(fake_submission_kind::write), writes + 3);
    }).get();
}

// A command is applied with the write it joined, however many another group
// offers.
SEASTAR_THREAD_TEST_CASE(busy_group_does_not_starve) {
    simulate([](const simulated& with) {
        stage on{with};
        const auto before = on.shard->log->statistics().writes;
        std::vector<seastar::future<driver::answer>> busy;
        for (std::uint64_t name = 1; name != 1001; ++name)
            busy.push_back(on.propose(0, name));
        auto one = on.propose(1, 5000);
        on.applied(std::move(one));
        // The write in flight, the one it joined, and one begun since.
        BOOST_CHECK_LE(on.shard->log->statistics().writes, before + 3);
        for (auto& each : busy)
            on.applied(std::move(each));
        BOOST_CHECK_EQUAL(on.state.applied.size(), 1001U);
        sound(on.state);
    }).get();
}

// Durable and not answered when the power goes: the next life applies it.
SEASTAR_THREAD_TEST_CASE(a_durable_command_is_applied_again) {
    simulate(
      [](const simulated& with) {
          stage on{with};
          for (std::uint64_t name = 1; name != 9; name += 2) {
              auto first = on.propose(0, name);
              settle();
              auto behind = on.propose(0, name + 1);
              settle();
              lose_the_next_write(with);
              on.applied(std::move(first));
              on.ends(
                std::move(behind), proposer_outcome::closed_after_acceptance);
              BOOST_CHECK_EQUAL(names(on.state, 0).back(), name);
              on.crashed();
              BOOST_CHECK_EQUAL(names(on.state, 0).back(), name + 1);
          }
          sound(on.state);
      },
      keeping(100))
      .get();
}

// Every allocation from a proposal's acceptance out of the queue to its answer:
// one that fails ends the journal, and every caller is told so, one that has
// not begun to wait for its answer too.
SEASTAR_THREAD_TEST_CASE(every_caller_is_told_of_a_failure) {
    if (!runtime::testing::allocation_failures_available) return;
    auto config = short_files();
    config.pending_proposal_bytes = config.cohort_bytes;
    config.pending_proposals = 4;
    std::uint64_t failed = 0;
    for (std::uint64_t point = 0, points = 1; point < points; ++point)
        simulate([&](const simulated& with) {
            stage on{with, config};
            std::vector<seastar::future<driver::answer>> asked;
            for (std::uint64_t name = 1; name != 9; ++name)
                asked.push_back(on.propose(name % 2, name));
            settle();
            runtime::testing::allocation_window window{point};
            window.open();
            while (with.drive.step().get()) {
            }
            window.close();
            points = std::max(points, window.points());
            std::uint64_t answered = 0;
            for (auto& one : asked) {
                BOOST_REQUIRE(one.available());
                const auto told = one.get();
                if (told)
                    ++answered;
                else
                    BOOST_CHECK(
                      outcome(told)
                      == ((told.error().end != proposal_end::refused) ? proposer_outcome::closed_after_acceptance : proposer_outcome::closed_before_acceptance));
            }
            BOOST_CHECK_EQUAL(on.state.applied.size(), answered);
            failed += answered != asked.size() ? 1 : 0;
            static_cast<void>(on.close());
        }).get();
    BOOST_TEST_MESSAGE(failed << " journals ended");
    BOOST_CHECK_GT(failed, 0U);
}

// A log that a snapshot cut inside a record is applied from there on.
SEASTAR_THREAD_TEST_CASE(a_compacted_log_is_applied_from_its_first_entry) {
    simulate([](const simulated& with) {
        stage on{with};
        std::vector<seastar::future<driver::answer>> asked;
        for (std::uint64_t name = 1; name != 9; ++name)
            asked.push_back(on.propose(0, name));
        for (auto& one : asked)
            on.applied(std::move(one));
        const auto group = must(on.shard->log->group(vnode(0)));
        log_model model{vnode(0)};
        model.append(1, {configured(1, voters({7}))});
        for (std::size_t i = 0; i != on.state.texts.size(); ++i)
            model.append(
              i + 2,
              {{on.now->term().value(),
                entry_kind::command,
                on.state.texts[i]}});
        const auto marker = on.shard->laid(
          model.taken(6), std::string(64, 's'));
        staged_batch taken;
        taken.mark(group, marker);
        taken.batch.compact(group, marker.snapshot.last_index);
        must(on.shard->write(taken));
        on.restart();
        BOOST_CHECK(
          (names(on.state, 0) == std::vector<std::uint64_t>{6, 7, 8}));
    }).get();
}
