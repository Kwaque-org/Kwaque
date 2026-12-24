#include "src/runtime/production/stall_judge.h"

#include <chrono>
#include <csignal>
#include <cstdint>
#include <memory>
#include <new>
#include <system_error>
#include <utility>

namespace kwaque::runtime::production {

namespace {
// The clock every stamp is taken on: the shards' monotonic clock has its epoch.
std::uint64_t now_nanoseconds() noexcept {
    return static_cast<std::uint64_t>(
      std::chrono::duration_cast<std::chrono::nanoseconds>(
        std::chrono::steady_clock::now().time_since_epoch())
        .count());
}
} // namespace

stall_judge::stall_judge(
  stall_stamps& stamps,
  stall_judge_config config,
  stalled_fn stalled,
  void* context) noexcept
  : stamps_(stamps)
  , config_(config)
  , stalled_(stalled)
  , context_(context) {}

stall_judge::~stall_judge() { stop(); }

result<void> stall_judge::start() {
    if (
      stalled_ == nullptr || config_.threshold.count() <= 0
      || config_.period.count() <= 0)
        return failure(
          operation_error{errc::invalid_argument, operation_kind::file});
    if (thread_.joinable())
        return failure(operation_error{errc::closed, operation_kind::file});
    try {
        reading_ = std::make_unique<stall_reading>(
          stamps_,
          static_cast<std::uint64_t>(config_.threshold.count()),
          static_cast<std::uint64_t>(
            std::chrono::duration_cast<std::chrono::nanoseconds>(config_.period)
              .count()),
          now_nanoseconds());
    } catch (const std::bad_alloc&) {
        return failure(
          operation_error{errc::resource_exhausted, operation_kind::file});
    }
    {
        const std::scoped_lock lock{mutex_};
        stopping_ = false;
    }
    // The new thread inherits this mask, so no signal is delivered to it.
    sigset_t all;
    sigset_t before;
    sigfillset(&all);
    if (pthread_sigmask(SIG_BLOCK, &all, &before) != 0)
        return failure(
          operation_error{errc::unavailable, operation_kind::file});
    result<void> started{};
    try {
        thread_ = std::thread{[this]() noexcept { run(); }};
    } catch (const std::system_error&) {
        started = failure(
          operation_error{errc::resource_exhausted, operation_kind::file});
    } catch (...) {
        // The calling thread is a reactor's: its signals are its own again
        // whatever the start failed with.
        pthread_sigmask(SIG_SETMASK, &before, nullptr);
        throw;
    }
    pthread_sigmask(SIG_SETMASK, &before, nullptr);
    return started;
}

void stall_judge::stop() noexcept {
    {
        const std::scoped_lock lock{mutex_};
        stopping_ = true;
    }
    wake_.notify_all();
    if (thread_.joinable()) thread_.join();
}

void stall_judge::run() noexcept {
    std::unique_lock lock{mutex_};
    while (!stopping_) {
        wake_.wait_for(lock, config_.period, [this] { return stopping_; });
        if (stopping_) return;
        const auto found = reading_->read(now_nanoseconds());
        if (!found) continue;
        lock.unlock();
        stalled_(context_, *found);
        lock.lock();
    }
}

} // namespace kwaque::runtime::production
