#include "src/broker/off_shard_call.h"

#include <seastar/core/abort_source.hh>
#include <seastar/core/coroutine.hh>
#include <seastar/core/sleep.hh>
#include <seastar/core/thread.hh>
#include <seastar/testing/test_case.hh>
#include <seastar/util/later.hh>

#include <boost/test/unit_test.hpp>

#include <atomic>
#include <chrono>
#include <optional>
#include <pthread.h>
#include <thread>

namespace {

struct record final {
    std::atomic<bool> entered{false}, release{false}, destroyed{false};
    std::atomic<::pthread_t> ran_on{};
};
// Runs until it is released, as a call on a root that does not answer.
struct held_call final {
    explicit held_call(record& told) noexcept
      : told(&told) {}
    ~held_call() { told->destroyed.store(true); }
    void run() noexcept {
        told->ran_on.store(::pthread_self());
        told->entered.store(true);
        while (!told->release.load())
            std::this_thread::sleep_for(std::chrono::milliseconds{1});
        answer = 7;
    }

    record* told;
    int answer{0};
};
seastar::future<bool> becomes(const std::atomic<bool>& flag) {
    for (int waited = 0; waited != 5000 && !flag.load(); ++waited)
        co_await seastar::sleep(std::chrono::milliseconds{1});
    co_return flag.load();
}

} // namespace

// The shard goes on while the call waits, on a thread of its own, and reads
// what it answered once it ended.
SEASTAR_TEST_CASE(off_shard_call_leaves_the_shard_free) {
    record told;
    {
        kwaque::broker::off_shard_call<held_call> call{told};
        auto running = call.run(nullptr);
        BOOST_CHECK(co_await becomes(told.entered));
        BOOST_CHECK(!::pthread_equal(told.ran_on.load(), ::pthread_self()));
        BOOST_CHECK(!running.available());
        told.release.store(true);
        co_await std::move(running);
        BOOST_CHECK_EQUAL(call->answer, 7);
        BOOST_CHECK(!told.destroyed.load());
    }
    BOOST_CHECK(co_await becomes(told.destroyed));
}

// A request ends the wait at once; the thread keeps what it needs until its
// call ends, and then lets go of it.
SEASTAR_TEST_CASE(off_shard_call_ended_early_outlives_its_caller) {
    record told;
    seastar::abort_source abort;
    bool interrupted = false;
    {
        kwaque::broker::off_shard_call<held_call> call{told};
        auto running = call.run(&abort);
        BOOST_CHECK(co_await becomes(told.entered));
        abort.request_abort();
        try {
            co_await std::move(running);
        } catch (const seastar::abort_requested_exception&) {
            interrupted = true;
        }
    }
    BOOST_CHECK(interrupted);
    BOOST_CHECK(!told.destroyed.load());
    told.release.store(true);
    BOOST_CHECK(co_await becomes(told.destroyed));
}
