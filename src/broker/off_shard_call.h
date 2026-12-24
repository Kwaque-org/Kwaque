#pragma once

#include <seastar/core/abort_source.hh>
#include <seastar/core/coroutine.hh>
#include <seastar/core/future.hh>
#include <seastar/core/sleep.hh>

#include <sys/mman.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <exception>
#include <memory>
#include <new>
#include <pthread.h>
#include <signal.h>
#include <utility>

namespace kwaque::broker {

// Blocking system calls that Seastar does not offer, run on a thread of their
// own: they ask a device's file system, which may stop answering (a hung
// network or FUSE root), and would hold the shard as long as it does. `Call`
// is what they need and what they answer; its run() allocates nothing and
// throws nothing, and its destructor gives back what run() took and nobody
// took over. It is mapped outside every allocator and destroyed by the last of
// the shard and the thread to let go, so a wait that ended early leaves the
// thread to finish with it.
template<typename Call>
class off_shard_call final {
    struct shared final {
        template<typename... Args>
        explicit shared(Args&&... args)
          : call(std::forward<Args>(args)...) {}

        Call call;
        std::atomic<bool> done{false};
        std::atomic<int> holders{1};
    };

public:
    template<typename... Args>
    explicit off_shard_call(Args&&... args) {
        void* mapped = ::mmap(
          nullptr,
          sizeof(shared),
          PROT_READ | PROT_WRITE,
          MAP_PRIVATE | MAP_ANONYMOUS,
          -1,
          0);
        if (mapped == MAP_FAILED) {
            throw std::bad_alloc{};
        }
        shared_ = new (mapped) shared(std::forward<Args>(args)...);
    }
    ~off_shard_call() { let_go(shared_); }
    off_shard_call(const off_shard_call&) = delete;
    off_shard_call& operator=(const off_shard_call&) = delete;
    off_shard_call(off_shard_call&&) = delete;
    off_shard_call& operator=(off_shard_call&&) = delete;

    [[nodiscard]] Call& operator*() const noexcept { return shared_->call; }
    [[nodiscard]] Call* operator->() const noexcept { return &shared_->call; }

    // Runs the call, once, and returns when it ended; a request on `abort`
    // ends the wait and throws instead. When no thread can be made it runs on
    // the shard.
    [[nodiscard]] seastar::future<> run(seastar::abort_source* abort) {
        shared_->holders.store(2, std::memory_order_relaxed);
        // The new thread inherits this mask, so no signal is delivered to it:
        // the reactor's handlers run only on a reactor thread.
        sigset_t all;
        sigset_t before;
        sigfillset(&all);
        ::pthread_t thread{};
        bool started = false;
        if (::pthread_sigmask(SIG_BLOCK, &all, &before) == 0) {
            started = ::pthread_create(&thread, nullptr, &on_thread, shared_)
                      == 0;
            ::pthread_sigmask(SIG_SETMASK, &before, nullptr);
        }
        if (!started) {
            static_cast<void>(on_thread(shared_));
            co_return;
        }
        ::pthread_detach(thread);
        std::chrono::milliseconds wait{1};
        while (!shared_->done.load(std::memory_order_acquire)) {
            if (abort != nullptr) {
                co_await seastar::sleep_abortable(wait, *abort);
            } else {
                co_await seastar::sleep(wait);
            }
            wait = std::min(wait * 2, std::chrono::milliseconds{50});
        }
    }

private:
    static void* on_thread(void* argument) noexcept {
        auto* held = static_cast<shared*>(argument);
        held->call.run();
        held->done.store(true, std::memory_order_release);
        let_go(held);
        return nullptr;
    }
    static void let_go(shared* held) noexcept {
        if (held->holders.fetch_sub(1, std::memory_order_acq_rel) == 1) {
            std::destroy_at(held);
            ::munmap(held, sizeof(shared));
        }
    }

    shared* shared_;
};

} // namespace kwaque::broker
