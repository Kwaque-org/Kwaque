#include "src/base/units.h"
#include "src/bytes/test_allocation_profile.h"
#include "src/codec/cooperative.h"
#include "src/codec/limits.h"
#include "src/resource/resource_config.h"
#include "src/resource/resource_manager.h"
#include "src/resource/resource_registry.h"
#include "src/resource/workload_class.h"
#include "src/runtime/error.h"
#include "src/runtime/file_error.h"
#include "src/storage/recovery_inventory.h"
#include "src/storage/workload_budget.h"

#include <seastar/core/abort_source.hh>
#include <seastar/core/coroutine.hh>
#include <seastar/core/future.hh>
#include <seastar/core/memory.hh>
#include <seastar/coroutine/as_future.hh>
#include <seastar/testing/test_case.hh>
#include <seastar/util/later.hh>

#include <boost/test/unit_test.hpp>

#include <array>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <exception>
#include <functional>
#include <optional>
#include <stdexcept>
#include <string>
#include <vector>

// The restart's job pool (storage::detail::run_recovery_jobs) on a real budget.
// Each attempt reserves a set size of it at once and, when admitted, holds that
// until a controller lets it go, as a restart job holds its reservations
// while it reads and writes.
namespace {
using namespace kwaque;
using namespace kwaque::storage;

constexpr std::uint64_t slot_bytes = 64_KiB;
// Yields a controller waits for a second holder before it lets one go.
constexpr std::size_t patience = 1000;

template<typename Func>
seastar::future<> with_budget(std::uint32_t slots, Func body) {
    auto config = resource::resource_config::from_total_memory(
      byte_count{seastar::memory::stats().total_memory()});
    BOOST_REQUIRE(config.has_value());
    resource::resource_registry registry;
    co_await registry.start(*config);
    resource::resource_manager manager{registry.handles()};
    std::exception_ptr failure;
    try {
        co_await manager.start();
        // What one slot's reservation costs, its control allocation
        // included: the budget admits `slots` of them at once.
        std::uint64_t cost = 0;
        {
            workload_budget probe{
              manager.acquire_workload(resource::workload_class::metadata),
              {.tasks = 1, .bytes = byte_count{1_MiB}, .handles = 1},
              bytes::testing::charge};
            cost = probe.reservation_charge(byte_count{slot_bytes})
                     .value()
                     .value();
        }
        workload_budget budget{
          manager.acquire_workload(resource::workload_class::metadata),
          {.tasks = 64, .bytes = byte_count{slots * cost}, .handles = 1},
          bytes::testing::charge};
        co_await seastar::futurize_invoke(body, budget);
        BOOST_CHECK_EQUAL(budget.snapshot().bytes, 0U);
        BOOST_CHECK_EQUAL(budget.snapshot().tasks, 0U);
    } catch (...) {
        failure = std::current_exception();
    }
    co_await manager.stop();
    co_await registry.stop();
    if (failure) std::rethrow_exception(failure);
}

struct pool final {
    struct job final {
        std::uint32_t slots{1};
        // Fails for good when attempted, before it reserves anything.
        bool fails_at_once{false};
        // Fails for good with this once it was admitted and let go.
        std::optional<errc> fails_when_done;
        // Throws once it was admitted and let go.
        bool throws_when_done{false};
        std::size_t attempts{0}, refusals{0}, admitted{0};
        // An attempt ended it, done or failed for good, as the test sees it.
        bool ended{false};
        // Its last attempt overlapped no other attempt.
        bool last_alone{false};
        std::optional<runtime::operation_error> outcome;
    };
    struct holder final {
        std::size_t job;
        // The worker whose attempt holds, by its cooperative work.
        const codec::cooperative_work* worker;
        seastar::promise<> released;
    };

    explicit pool(workload_budget& from, std::size_t count)
      : budget(from)
      , jobs(count) {}

    // One attempt of `index`, as storage::detail::run_recovery_jobs calls it.
    seastar::future<runtime::result<void>>
    attempt(std::size_t index, codec::cooperative_work& work) {
        auto& one = jobs[index];
        // The worker of the holder let go last has gone on.
        if (releasing == &work) releasing = nullptr;
        ++attempts;
        ++one.attempts;
        const auto before = started++;
        const bool beside = in_flight != 0;
        ++in_flight;
        runtime::result<void> answer{};
        if (one.fails_at_once) {
            answer = runtime::failure(
              storage::detail::path_error(errc::corrupt_data));
            if (on_failure) on_failure(index);
        } else {
            auto reserved = budget.try_reserve(
              byte_count{one.slots * slot_bytes});
            if (!reserved) {
                ++one.refusals;
                answer = runtime::failure(reserved.error());
            } else {
                ++one.admitted;
                slots_used += one.slots;
                holder mine{index, &work, {}};
                holding.push_back(&mine);
                {
                    auto kept = std::move(*reserved);
                    co_await mine.released.get_future();
                }
                slots_used -= one.slots;
                if (one.throws_when_done) {
                    --in_flight;
                    one.ended = true;
                    ++ended;
                    throw std::runtime_error{"an attempt threw"};
                }
                if (one.fails_when_done)
                    answer = runtime::failure(
                      storage::detail::path_error(*one.fails_when_done));
            }
        }
        --in_flight;
        one.last_alone = !beside && started == before + 1;
        one.outcome.reset();
        if (!answer) one.outcome = answer.error();
        if (
          answer
          || !storage::detail::recovery_admission_refused(answer.error())) {
            one.ended = true;
            ++ended;
        }
        co_return answer;
    }
    [[nodiscard]] auto attempts_of() {
        return [this](std::size_t index, codec::cooperative_work& work) {
            return attempt(index, work);
        };
    }
    // Jobs not yet ended that fit in `full` slots.
    [[nodiscard]] std::size_t remaining(std::uint32_t full) const {
        std::size_t count = 0;
        for (const auto& one : jobs)
            if (!one.ended && !one.fails_at_once && one.slots <= full) ++count;
        return count;
    }
    // Lets the oldest holder go.
    void release() {
        auto* next = holding.front();
        holding.pop_front();
        releasing = next->worker;
        next->released.set_value();
    }
    // Lets holders go one at a time once `full` slots are held, or after
    // `patience` yields without that, until `finished`. A holder is let go
    // only once the worker of the one let go before it has made its next
    // attempt, or after `patience` yields without one, when it has no job
    // left: so two jobs never end together and two workers never take fresh
    // jobs together, in whatever order the reactor runs what a release
    // wakes. A release with fewer than `full` slots held while two or more
    // jobs that fit remain is lonely: the pool ran fewer jobs than its
    // budget admits.
    seastar::future<> control(std::uint32_t full) {
        std::size_t waited = 0;
        while (!finished) {
            const bool settled = !releasing || waited >= patience;
            if (
              !paused && settled && !holding.empty()
              && (slots_used >= full || waited >= patience)) {
                if (!attempts_at_first_release)
                    attempts_at_first_release = attempts;
                if (slots_used < full && remaining(full) >= 2) ++lonely;
                release();
                waited = 0;
            } else {
                ++waited;
            }
            co_await seastar::yield();
        }
    }

    workload_budget& budget;
    std::vector<job> jobs;
    std::deque<holder*> holding;
    std::uint32_t slots_used{0};
    std::size_t attempts{0}, in_flight{0}, started{0}, ended{0}, lonely{0};
    std::optional<std::size_t> attempts_at_first_release;
    // The worker of the holder let go last, until it makes its next attempt.
    const codec::cooperative_work* releasing{nullptr};
    // Lets the controller end once the call has answered.
    bool paused{false}, finished{false};
    std::function<void(std::size_t)> on_failure;
};

// Runs the pool's call beside its controller and answers the call.
seastar::future<runtime::result<storage::detail::recovery_jobs_run>>
run_with_control(
  pool& jobs,
  std::uint32_t workers,
  std::uint32_t full,
  storage::detail::recovery_jobs_order order) {
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    auto controlled = jobs.control(full);
    auto ran = co_await seastar::coroutine::as_future(
      storage::detail::run_recovery_jobs(
        jobs.jobs.size(), workers, work, order, jobs.attempts_of()));
    jobs.finished = true;
    co_await std::move(controlled);
    co_return ran.get();
}
} // namespace

// Sixteen jobs on eight workers under a budget that admits two. A job
// refused beside another waits for a job to end and is tried again, so two
// run at once until fewer than two remain; a pool that tried every refused
// job again only once all workers ended would run them one at a time.
SEASTAR_TEST_CASE(recovery_jobs_refused_job_waits_for_a_job) {
    co_await with_budget(2, [](workload_budget& budget) -> seastar::future<> {
        pool jobs{budget, 16};
        const auto ran = co_await run_with_control(
          jobs, 8, 2, storage::detail::recovery_jobs_order::every_job);
        BOOST_REQUIRE(ran.has_value());
        for (const auto& one : jobs.jobs) {
            BOOST_CHECK(one.ended && !one.outcome);
            BOOST_CHECK_EQUAL(one.admitted, 1U);
        }
        BOOST_CHECK_EQUAL(jobs.ended, 16U);
        // Two held at every release until fewer than two jobs remained.
        BOOST_CHECK_EQUAL(jobs.lonely, 0U);
        BOOST_CHECK_LE(jobs.attempts, 3U * 16U);
        BOOST_CHECK_EQUAL(ran->attempts, jobs.attempts);
        BOOST_CHECK_EQUAL(ran->retried, jobs.attempts - 16U);
    });
}

// Twelve jobs on eight workers; a holder outside the call keeps one of the
// budget's three slots, so the call's jobs run two at once, and job 5 needs
// all three. It ends refused, tried last alone, and every other job is done.
// Before the first job ends, each worker tries at most its first job: one
// refused beside another waits rather than moving to the next job.
SEASTAR_TEST_CASE(recovery_jobs_job_too_large_alone_ends_refused) {
    co_await with_budget(3, [](workload_budget& budget) -> seastar::future<> {
        auto outside = budget.try_reserve(byte_count{slot_bytes});
        BOOST_REQUIRE(outside.has_value());
        pool jobs{budget, 12};
        jobs.jobs[5].slots = 3;
        const auto ran = co_await run_with_control(
          jobs, 8, 2, storage::detail::recovery_jobs_order::every_job);
        BOOST_REQUIRE(ran.has_value());
        for (std::size_t i = 0; i < jobs.jobs.size(); ++i) {
            const auto& one = jobs.jobs[i];
            if (i == 5) continue;
            BOOST_CHECK(one.ended && !one.outcome);
        }
        const auto& large = jobs.jobs[5];
        BOOST_CHECK_EQUAL(large.admitted, 0U);
        BOOST_CHECK(
          large.outcome && large.outcome->code() == errc::queue_full
          && large.outcome->operation() == runtime::operation_kind::resource);
        BOOST_CHECK(large.last_alone);
        BOOST_REQUIRE(jobs.attempts_at_first_release.has_value());
        BOOST_CHECK_LE(*jobs.attempts_at_first_release, 8U);
        BOOST_CHECK_LE(jobs.attempts, 3U * 12U);
    });
}

// Sixteen jobs on eight workers under a budget that admits two; while two
// hold and the others wait, the caller aborts. No attempt starts after it,
// and the call fails with the abort once the holders end.
SEASTAR_TEST_CASE(recovery_jobs_abort_while_jobs_wait) {
    co_await with_budget(2, [](workload_budget& budget) -> seastar::future<> {
        pool jobs{budget, 16};
        seastar::abort_source abort;
        codec::cooperative_work work{codec::limits::defaults(), abort};
        auto call = storage::detail::run_recovery_jobs(
          jobs.jobs.size(),
          8,
          work,
          storage::detail::recovery_jobs_order::every_job,
          jobs.attempts_of());
        // Until two hold and every worker has tried, then a while longer:
        // a worker refused beside the holders waits, so no more attempts
        // come while nothing ends.
        std::size_t yields = 0;
        while ((jobs.slots_used < 2 || jobs.attempts < 8) && yields < 10000) {
            co_await seastar::yield();
            ++yields;
        }
        for (std::size_t i = 0; i < patience; ++i)
            co_await seastar::yield();
        const auto before = jobs.attempts;
        BOOST_CHECK_EQUAL(jobs.slots_used, 2U);
        BOOST_CHECK_EQUAL(jobs.holding.size(), 2U);
        BOOST_CHECK_LE(before, 8U);
        BOOST_CHECK_EQUAL(jobs.ended, 0U);
        abort.request_abort();
        while (!jobs.holding.empty())
            jobs.release();
        const auto ran = co_await std::move(call);
        BOOST_CHECK(!ran && ran.error().code() == errc::aborted);
        BOOST_CHECK_EQUAL(jobs.attempts, before);
        BOOST_CHECK_EQUAL(jobs.ended, 2U);
    });
}

// Sixteen jobs on eight workers, taken in job order, under a budget that
// admits two: jobs 0 and 1 hold, and jobs 2 to 7 are refused beside them
// and wait. Job 0 throws once it is let go. The call answers that
// exception, and only once every worker is joined: not while job 1 still
// holds. Once job 1 is let go, failing for good, no job is tried again or
// started: the throw stops them, and so does the first failure in job order,
// whichever the pool takes in first.
SEASTAR_TEST_CASE(recovery_jobs_exception_answers_once_every_worker_joined) {
    co_await with_budget(2, [](workload_budget& budget) -> seastar::future<> {
        pool jobs{budget, 16};
        jobs.jobs[0].throws_when_done = true;
        jobs.jobs[1].fails_when_done = errc::not_found;
        seastar::abort_source abort;
        codec::cooperative_work work{codec::limits::defaults(), abort};
        auto call = storage::detail::run_recovery_jobs(
          jobs.jobs.size(),
          8,
          work,
          storage::detail::recovery_jobs_order::first_failure,
          jobs.attempts_of());
        // Every worker tried its first job: two hold, six were refused.
        for (std::size_t i = 0; jobs.attempts < 8 && i < patience; ++i)
            co_await seastar::yield();
        BOOST_REQUIRE_EQUAL(jobs.attempts, 8U);
        BOOST_REQUIRE_EQUAL(jobs.holding.size(), 2U);
        BOOST_REQUIRE_EQUAL(jobs.holding.front()->job, 0U);
        jobs.release();
        for (std::size_t i = 0; i < patience; ++i)
            co_await seastar::yield();
        BOOST_REQUIRE_MESSAGE(
          !call.available(),
          "the call answered while an attempt still held its reservation");
        BOOST_REQUIRE_EQUAL(jobs.holding.size(), 1U);
        jobs.release();
        for (std::size_t i = 0; !call.available() && i < 100 * patience; ++i)
            co_await seastar::yield();
        BOOST_REQUIRE_MESSAGE(
          call.available(), "the call did not answer once every job ended");
        BOOST_CHECK_EQUAL(jobs.in_flight, 0U);
        auto ran = co_await seastar::coroutine::as_future(std::move(call));
        BOOST_REQUIRE(ran.failed());
        try {
            std::rethrow_exception(ran.get_exception());
        } catch (const std::runtime_error& thrown) {
            BOOST_CHECK_EQUAL(std::string{thrown.what()}, "an attempt threw");
        } catch (...) {
            BOOST_FAIL("the call answered another exception");
        }
        BOOST_CHECK_EQUAL(jobs.attempts, 8U);
        for (std::size_t i = 2; i < 8; ++i) {
            BOOST_CHECK_EQUAL(jobs.jobs[i].attempts, 1U);
            BOOST_CHECK_EQUAL(jobs.jobs[i].refusals, 1U);
        }
        for (std::size_t i = 8; i < jobs.jobs.size(); ++i)
            BOOST_CHECK_EQUAL(jobs.jobs[i].attempts, 0U);
    });
}

namespace {
// The inventory's first failure in catalog order: twelve jobs on four
// workers under a budget that admits two, job 6 failing for good when it is
// tried. When it fails a job before it is waiting, refused beside others.
// With `later`, that waiting job then fails for good too, after job 6 in
// time but before it in order. The answer, read in job order as the
// inventory reads it, is the first failure in that order; jobs before it
// are done, and no job after job 6 starts once it failed.
seastar::future<> first_failure_with_a_wait(bool later) {
    co_await with_budget(
      2, [later](workload_budget& budget) -> seastar::future<> {
          pool jobs{budget, 12};
          jobs.jobs[6].fails_at_once = true;
          std::optional<std::size_t> waiting;
          std::size_t attempts_at_failure = 0;
          jobs.on_failure = [&](std::size_t index) {
              if (index != 6) return;
              attempts_at_failure = jobs.attempts;
              for (std::size_t i = 0; i < 6 && !waiting; ++i)
                  if (jobs.jobs[i].refusals != 0 && !jobs.jobs[i].ended)
                      waiting = i;
              if (later && waiting)
                  jobs.jobs[*waiting].fails_when_done = errc::not_found;
              // Nothing is let go until the pool has taken the failure in.
              jobs.paused = true;
          };
          seastar::abort_source abort;
          codec::cooperative_work work{codec::limits::defaults(), abort};
          auto controlled = jobs.control(2);
          auto call = storage::detail::run_recovery_jobs(
            jobs.jobs.size(),
            4,
            work,
            storage::detail::recovery_jobs_order::first_failure,
            jobs.attempts_of());
          while (!call.available()) {
              if (jobs.paused) {
                  for (std::size_t i = 0; i < patience; ++i)
                      co_await seastar::yield();
                  jobs.paused = false;
              }
              co_await seastar::yield();
          }
          const auto ran = co_await std::move(call);
          jobs.finished = true;
          co_await std::move(controlled);
          BOOST_REQUIRE(ran.has_value());
          BOOST_REQUIRE(waiting.has_value());
          // Read in job order, as the inventory reads its finds.
          std::optional<std::size_t> first;
          for (std::size_t i = 0; i < jobs.jobs.size() && !first; ++i) {
              const auto& one = jobs.jobs[i];
              if (one.attempts == 0) break;
              if (one.outcome) first = i;
          }
          BOOST_REQUIRE(first.has_value());
          const auto expected = later ? *waiting : std::size_t{6};
          BOOST_CHECK_EQUAL(*first, expected);
          const auto& failed = jobs.jobs[expected];
          BOOST_CHECK(
            failed.ended && failed.outcome
            && failed.outcome->code()
                 == (later ? errc::not_found : errc::corrupt_data));
          for (std::size_t i = 0; i < expected; ++i)
              BOOST_CHECK(jobs.jobs[i].ended && !jobs.jobs[i].outcome);
          // The waiting job was tried again after job 6 failed.
          BOOST_CHECK_EQUAL(jobs.jobs[*waiting].admitted, 1U);
          BOOST_CHECK(jobs.jobs[*waiting].ended);
          // No job after job 6 starts once it failed: those taken before
          // it, at most one a worker, are all that ran.
          for (std::size_t i = 7; i < jobs.jobs.size(); ++i)
              BOOST_CHECK_EQUAL(jobs.jobs[i].attempts, 0U);
          BOOST_CHECK_GT(attempts_at_failure, 0U);
          BOOST_REQUIRE(jobs.attempts_at_first_release.has_value());
          BOOST_CHECK_LE(*jobs.attempts_at_first_release, 4U);
          BOOST_CHECK_LE(jobs.attempts, 3U * 12U);
      });
}
} // namespace

SEASTAR_TEST_CASE(recovery_jobs_first_failure_in_job_order_with_a_wait) {
    co_await first_failure_with_a_wait(false);
    co_await first_failure_with_a_wait(true);
}

// Two jobs on two workers under a budget of three slots, each reserving one
// slot and then two more. Each first attempt asks for the two while the
// other holds its one, so both are refused beside the other and wait, and
// then nothing runs: the first waiting job is woken and tried alone, and
// its end wakes the other.
SEASTAR_TEST_CASE(recovery_jobs_refused_together_tried_when_nothing_runs) {
    co_await with_budget(3, [](workload_budget& budget) -> seastar::future<> {
        std::array<std::size_t, 2> attempts{}, done{};
        std::size_t holding = 0, asked = 0;
        auto attempt = [&](std::size_t index, codec::cooperative_work&)
          -> seastar::future<runtime::result<void>> {
            const bool first = attempts[index]++ == 0;
            auto part = budget.try_reserve(byte_count{slot_bytes});
            if (!part) co_return runtime::failure(part.error());
            ++holding;
            for (std::size_t i = 0; first && holding < 2 && i < patience; ++i)
                co_await seastar::yield();
            auto rest = budget.try_reserve(byte_count{2 * slot_bytes});
            ++asked;
            if (!rest) {
                for (std::size_t i = 0; first && asked < 2 && i < patience; ++i)
                    co_await seastar::yield();
                --holding;
                co_return runtime::failure(rest.error());
            }
            co_await seastar::yield();
            --holding;
            ++done[index];
            co_return runtime::result<void>{};
        };
        seastar::abort_source abort;
        codec::cooperative_work work{codec::limits::defaults(), abort};
        auto call = storage::detail::run_recovery_jobs(
          2, 2, work, storage::detail::recovery_jobs_order::every_job, attempt);
        for (std::size_t i = 0; !call.available() && i < 100 * patience; ++i)
            co_await seastar::yield();
        BOOST_REQUIRE_MESSAGE(
          call.available(), "two refused jobs waited with nothing running");
        const auto ran = co_await std::move(call);
        BOOST_REQUIRE(ran.has_value());
        BOOST_CHECK_EQUAL(done[0], 1U);
        BOOST_CHECK_EQUAL(done[1], 1U);
        BOOST_CHECK_EQUAL(attempts[0], 2U);
        BOOST_CHECK_EQUAL(attempts[1], 2U);
        BOOST_CHECK_EQUAL(ran->retried, 2U);
        BOOST_CHECK_LE(ran->attempts, 3U * 2U);
    });
}

// What the pool waits for: the budget's refusal, a file's own admission,
// descriptors and a limit met for room. A file system out of space or quota
// is not admission: a job that met it fails for good.
SEASTAR_TEST_CASE(recovery_jobs_space_is_not_admission) {
    using runtime::file_failure_detail;
    const auto file = [](errc code, file_failure_detail detail) {
        return runtime::make_file_error(code, detail);
    };
    const auto refused = [](const runtime::operation_error& error) {
        return storage::detail::recovery_admission_refused(error);
    };
    BOOST_CHECK(refused(
      runtime::operation_error{
        errc::queue_full, runtime::operation_kind::resource}));
    BOOST_CHECK(refused(
      file(errc::queue_full, file_failure_detail::admission_not_dispatched)));
    BOOST_CHECK(refused(
      file(errc::resource_exhausted, file_failure_detail::descriptor_limit)));
    BOOST_CHECK(refused(storage::detail::path_error(errc::resource_exhausted)));
    BOOST_CHECK(
      !refused(file(errc::resource_exhausted, file_failure_detail::no_space)));
    BOOST_CHECK(
      !refused(file(errc::resource_exhausted, file_failure_detail::quota)));
    BOOST_CHECK(
      !refused(file(errc::io_failure, file_failure_detail::device_io)));
    BOOST_CHECK(!refused(storage::detail::path_error(errc::corrupt_data)));
    co_return;
}
