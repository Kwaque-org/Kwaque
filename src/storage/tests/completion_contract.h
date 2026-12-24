#pragma once

#include "src/base/units.h"
#include "src/bytes/allocation_profile.h"
#include "src/bytes/fragmented_buffer_builder.h"
#include "src/runtime/abort_subscription.h"
#include "src/runtime/environment.h"
#include "src/runtime/first_failure.h"
#include "src/runtime/timer.h"
#include "src/storage/completion_resources.h"
#include "src/storage/workload_budget.h"

#include <seastar/core/abort_source.hh>
#include <seastar/core/chunked_vector.hh>
#include <seastar/core/coroutine.hh>
#include <seastar/core/future.hh>
#include <seastar/core/semaphore.hh>
#include <seastar/coroutine/as_future.hh>

#include <cstddef>
#include <exception>
#include <optional>
#include <stdexcept>
#include <string_view>
#include <system_error>
#include <type_traits>
#include <utility>

namespace kwaque::storage::testing {

inline void require(bool condition, const char* message) {
    if (!condition) throw std::runtime_error(message);
}

template<typename T>
T take(runtime::result<T> value) {
    if (!value) throw std::runtime_error(value.error().render());
    return std::move(*value);
}
inline void take(runtime::result<void> value) {
    if (!value) throw std::runtime_error(value.error().render());
}
template<typename T>
T take(kwaque::result<T> value) {
    if (!value) throw std::system_error(value.error());
    if constexpr (!std::is_void_v<T>) return std::move(*value);
}

struct direct_driver final {
    template<typename T>
    seastar::future<T> operation(seastar::future<T> operation) const {
        return operation;
    }
    template<typename T>
    seastar::future<T> lifecycle(seastar::future<T> operation) const {
        return operation;
    }
};

// A consumer of an environment's completion work: one accepted write that the
// environment's early stop notification wakes, finished under every ordinary
// unit held, and a barrier made through its completion reserve once the write
// is joined.
template<runtime::runtime_backend Backend>
class completion_contract final {
    using view_type = runtime::basic_runtime_view<
      Backend,
      runtime::runtime_capability::file_system,
      runtime::runtime_capability::timer>;

    static view_type acquire(Backend& backend) {
        runtime::basic_runtime<Backend> root{backend};
        return take(root.template view<
                    runtime::runtime_capability::file_system,
                    runtime::runtime_capability::timer>());
    }

public:
    static constexpr std::size_t start_boundaries = 5;
    completion_contract(Backend& backend, runtime::file_path path)
      : view_(acquire(backend))
      , path_(std::move(path))
      , observer_(backend.resource_manager().acquire_workload(
          resource::workload_class::metadata))
      , budget_(
          backend.resource_manager().acquire_workload(
            resource::workload_class::metadata),
          {.tasks = 4, .bytes = byte_count{256_KiB}, .handles = 2},
          bytes::charge) {}

    template<typename Driver>
    seastar::future<> start(
      Backend& backend,
      Driver drive,
      std::optional<std::size_t> fail_at = std::nullopt) {
        const auto checkpoint = [fail_at](std::size_t current) {
            if (fail_at == current)
                throw std::runtime_error("injected storage startup failure");
        };
        checkpoint(0);
        file_.emplace(take(
          co_await drive.operation(view_.file_system().open(
            path_,
            {.access = runtime::file_access::read_write,
             .create = true,
             .exclusive = true}))));
        if (backend.abort_requested())
            throw seastar::abort_requested_exception{};
        checkpoint(1);
        const auto before = budget_.snapshot().bytes;
        completion_.emplace(take(completion_resources::make(budget_, *file_)));
        // It reserves at most its largest charge, and exactly that for a
        // file of the largest memory alignment.
        const auto reserved = budget_.snapshot().bytes - before;
        const auto largest
          = take(completion_resources::largest_charge(budget_, {})).value();
        const bool widest = take(budget_.allocation_charge(
                              take(file_->geometry()).memory_alignment()))
                            == runtime::file_geometry::allocation_limit();
        require(
          reserved == completion_->charged_bytes().value()
            && (widest ? reserved == largest : reserved < largest),
          "a completion reserve reserved more than its largest charge, or "
          "less at the largest alignment");
        bytes::fragmented_buffer_builder builder;
        take(builder.append(std::string_view{"accepted-before-shutdown"}));
        payload_ = take(builder.finish());
        checkpoint(2);
        auto& early = backend.tasks().abort_source();
        early_ = runtime::subscribe(
          early, [this](const std::optional<std::exception_ptr>&) noexcept {
              wake();
          });
        if (!early_ && early.abort_requested()) wake();
        worker_.emplace(work(take(budget_.try_reserve(byte_count{4_KiB}))));
        worker_started_ = true;
        checkpoint(3);

        // Occupy every ordinary metadata unit; the completion unit stays owned.
        metadata_pressure_.reserve(file_->limits().pending_metadata_operations);
        while (auto slot = file_->try_reserve_metadata()) {
            metadata_pressure_.push_back(std::move(*slot));
        }
        const auto ordinary = co_await drive.operation(file_->size());
        require(
          !ordinary && ordinary.error().code() == errc::queue_full,
          "ordinary metadata admission was not saturated");
        if (woken_) throw seastar::abort_requested_exception{};

        // Keep ordinary task/handle credits and remaining workload bytes held
        // until after the protected barrier has completed.
        while (auto reservation = budget_.try_reserve(byte_count{512})) {
            if (task_pressure_.empty())
                take(reservation->try_acquire_handles(1));
            task_pressure_.push_back(std::move(*reservation));
        }
        memory_pressure_ = seastar::try_get_units(
          observer_.memory_admission(), observer_.memory_admission().current());
        require(
          memory_pressure_.has_value(),
          "failed to occupy ordinary workload bytes");
        require(
          budget_.snapshot().tasks == 4 && budget_.snapshot().handles == 2,
          "ordinary task or handle capacity was not saturated");
        pressure_ready_ = true;
        batch_timer_.emplace(
          runtime::sleep_for<typename Backend::monotonic_clock>(
            view_.timer(),
            runtime::monotonic_duration{86'400'000'000'000},
            batch_abort_));
        checkpoint(4);
    }

    void check_early_abort(Backend& backend) {
        require(
          backend.abort_requested(), "storage stop preceded environment abort");
        require(woken_, "early abort did not wake the storage work");
        require(
          !backend.lifetime().acquire(),
          "early abort admitted a runtime lease");
        if (file_)
            require(
              !file_->abort_requested(),
              "early abort cancelled the file intent");
    }

    // Wakes the work if no notification did, joins it, then makes the barrier
    // and closes the file; the first failure is answered, by this stop and
    // every later one. A stop while one runs is refused.
    seastar::future<runtime::result<void>> stop() {
        if (stopping_ && !stopped_)
            co_return runtime::failure(
              runtime::operation_error{
                errc::queue_full, runtime::operation_kind::resource});
        if (!stopping_) {
            stopping_ = true;
            wake();
            if (worker_) {
                auto worked = co_await seastar::coroutine::as_future(
                  std::move(*worker_));
                worker_.reset();
                if (worked.failed())
                    ended_.observe(worked.get_exception());
                else
                    ended_.observe(worked.get());
            }
            try {
                ended_.observe(co_await finish());
            } catch (...) {
                ended_.observe(std::current_exception());
            }
            early_ = std::nullopt;
            stopped_ = true;
        }
        co_return ended_.outcome();
    }

    template<typename Driver>
    seastar::future<> verify_contents(Driver drive) {
        // Native file continuations can remain queued after the final fake I/O
        // event. Use the lifecycle driver to join the complete verification.
        auto file = take(
          co_await drive.lifecycle(view_.file_system().open(
            path_, {.access = runtime::file_access::read_only})));
        runtime::first_failure first;
        try {
            const auto read = take(
              co_await drive.lifecycle(
                file.read(runtime::file_position{}, byte_count{64})));
            require(
              read.eof()
                && read.data().content_equals("accepted-before-shutdown"),
              "completion changed the accepted file payload");
        } catch (...) {
            first.observe(std::current_exception());
        }
        try {
            first.observe(co_await drive.lifecycle(file.close()));
        } catch (...) {
            first.observe(std::current_exception());
        }
        take(first.outcome());
    }

    void
    check_stopped(bool complete_start, bool barrier_expected = true) const {
        require(
          !file_ && !completion_, "storage cleanup retained file resources");
        require(
          budget_.snapshot().tasks == 0 && budget_.snapshot().bytes == 0
            && budget_.snapshot().handles == 0,
          "storage cleanup retained workload capacity");
        if (complete_start) {
            require(
              worker_finished_ && timer_cancelled_
                && barrier_completed_ == barrier_expected && pressure_observed_
                && wakes_ == 1,
              "protected completion did not finish under shutdown pressure");
        }
    }

private:
    void wake() noexcept {
        if (std::exchange(woken_, true)) return;
        batch_abort_.request_abort();
        wake_.set_value();
        ++wakes_;
    }
    // The accepted write, which holds `held` of the budget until it ends: it
    // waits for the wake, the batch timer the wake cancelled, and writes.
    seastar::future<runtime::result<void>> work(workload_reservation held) {
        static_cast<void>(held);
        co_await wake_.get_future();
        if (batch_timer_) {
            auto waiting = std::move(*batch_timer_);
            batch_timer_.reset();
            const auto tick = co_await std::move(waiting);
            timer_cancelled_ = !tick && tick.error().code() == errc::aborted;
            if (!tick && !timer_cancelled_)
                co_return runtime::failure(tick.error());
        }
        completion_->scratch().front() = 'k';
        const auto written = co_await file_->write(
          runtime::file_position{}, std::move(payload_));
        if (!written) co_return runtime::failure(written.error());
        worker_finished_ = true;
        co_return runtime::result<void>{};
    }
    seastar::future<runtime::result<void>> finish() {
        runtime::first_failure first;
        if (file_ && completion_) {
            pressure_observed_
              = pressure_ready_ && budget_.snapshot().tasks == 3
                && budget_.snapshot().handles == 2
                && file_->pending_metadata_operations()
                     == file_->limits().pending_metadata_operations;
            try {
                if (worker_started_)
                    require(
                      worker_finished_ && completion_->scratch().front() == 'k',
                      "cleanup overtook the accepted worker");
                const auto flushed = co_await file_->flush(
                  completion_->metadata());
                first.observe(flushed);
                barrier_completed_ = flushed.has_value();
            } catch (...) {
                first.observe(std::current_exception());
            }
            completion_->release_metadata();
        }
        metadata_pressure_.clear();
        if (file_) {
            try {
                first.observe(co_await file_->close());
            } catch (...) {
                first.observe(std::current_exception());
            }
            file_.reset();
        }
        payload_ = bytes::fragmented_buffer{};
        completion_.reset();
        task_pressure_.clear();
        memory_pressure_.reset();
        co_return first.outcome();
    }

    view_type view_;
    runtime::file_path path_;
    resource::workload_handle observer_;
    workload_budget budget_;
    std::optional<runtime::file> file_;
    std::optional<completion_resources> completion_;
    bytes::fragmented_buffer payload_;
    seastar::chunked_vector<runtime::file::metadata_reservation>
      metadata_pressure_;
    seastar::chunked_vector<workload_reservation> task_pressure_;
    std::optional<seastar::semaphore_units<>> memory_pressure_;
    seastar::promise<> wake_;
    seastar::abort_source batch_abort_;
    std::optional<seastar::future<runtime::result<void>>> batch_timer_;
    bool timer_cancelled_{false};
    bool worker_started_{false}, worker_finished_{false};
    bool pressure_ready_{false}, pressure_observed_{false},
      barrier_completed_{false};
    unsigned wakes_{0};
    bool woken_{false}, stopping_{false}, stopped_{false};
    runtime::first_failure ended_;
    std::optional<seastar::future<runtime::result<void>>> worker_;
    seastar::optimized_optional<seastar::abort_source::subscription> early_;
};

} // namespace kwaque::storage::testing
