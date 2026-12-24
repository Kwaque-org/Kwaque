#include "src/broker/application_internal.h"
#include "src/broker/application_storage.h"
#include "src/broker/shutdown_watchdog.h"

#include <seastar/core/coroutine.hh>
#include <seastar/core/seastar.hh>
#include <seastar/core/smp.hh>

#include <exception>
#include <memory>
#include <ranges>
#include <stdexcept>
#include <string_view>
#include <utility>

namespace kwaque::broker::detail {

namespace {

template<typename Function>
seastar::future<> preserve_shutdown_failure(
  std::exception_ptr& first_failure, std::string_view name, Function function) {
    shutdown_watchdog<> watchdog{shutdown_stage_name{name}};
    try {
        co_await function();
        watchdog.finish();
    } catch (...) {
        watchdog.fail();
        if (!first_failure) {
            first_failure = std::current_exception();
        }
    }
}

} // namespace

void application_state::capture_or_assert_owner() {
    if (!owner_) {
        owner_.emplace();
    }
    owner_->assert_current();
}

void application_state::assert_owner() const {
    if (!owner_) {
        throw std::logic_error("application reactor owner is not captured");
    }
    owner_->assert_current();
}

void application_state::initialize_stop_signal(bool install_signal_handlers) {
    capture_or_assert_owner();
    if (stop_signal_ != nullptr) {
        throw std::logic_error(
          "application stop signal is already initialized");
    }
    install_signal_handlers_ = install_signal_handlers;
    stop_signal_ = std::make_unique<runtime::stop_signal>(
      install_signal_handlers);
}

void application_state::construct_services(bool install_signal_handlers) {
    capture_or_assert_owner();
    if (services_constructed()) {
        throw std::logic_error("application services are already constructed");
    }
    if (stop_signal_ == nullptr) {
        initialize_stop_signal(install_signal_handlers);
    }
    stop_signal_->abort_source().check();
    lifecycle_ = std::make_unique<service_lifecycle>(
      stop_signal_->abort_source());
    admin_server_ = std::make_unique<admin::admin_server>();
    resource_registry_ = std::make_unique<resource::resource_registry>();
    environments_ = std::make_unique<runtime::production::environment_owner>(
      seastar::default_smp_service_group());
}

seastar::future<> application_state::request_service_abort() {
    assert_owner();
    if (!environments_) {
        co_return;
    }
    co_await environments_->request_abort();
}

seastar::future<> application_state::shutdown() {
    return shutdown_with([this] {
        return admin_server_ ? admin_server_->begin_shutdown()
                             : seastar::make_ready_future<>();
    });
}

seastar::future<> application_state::shutdown_after_start(
  service_lifecycle::action readiness_notification) {
    stop_signal_->request_stop();
    co_await start_finished_.get_shared_future();
    co_await shutdown_with(std::move(readiness_notification));
}

seastar::future<> application_state::shutdown_with(
  service_lifecycle::action readiness_notification) {
    assert_owner();
    if (start_active_) {
        return shutdown_after_start(std::move(readiness_notification));
    }
    if (shutdown_started_) {
        return shutdown_finished_.get_shared_future();
    }
    shutdown_started_ = true;
    auto completion
      = shutdown_once(std::move(readiness_notification))
          .then_wrapped([this](seastar::future<> stopped) noexcept {
              try {
                  stopped.get();
                  shutdown_finished_.set_value();
              } catch (...) {
                  shutdown_failed_ = true;
                  shutdown_finished_.set_exception(std::current_exception());
              }
          });
    static_cast<void>(completion);
    return shutdown_finished_.get_shared_future();
}

seastar::future<> application_state::shutdown_once(
  service_lifecycle::action readiness_notification) {
    std::exception_ptr first_failure;
    // The early notification, before any step: the service manager told the
    // stop began (nothing is extended after it), readiness down, each
    // environment's early abort, and admission closed at every shard's
    // outermost request owner, which fails nothing it accepted. Each is
    // issued before any is awaited; their owners and diagnostics stay alive
    // until every future settles.
    if (start_report_) {
        start_report_->stopping();
    }
    auto readiness = preserve_shutdown_failure(
      first_failure, "readiness", std::move(readiness_notification));
    auto abort = preserve_shutdown_failure(
      first_failure, "runtime_abort", [this] {
          return request_service_abort();
      });
    auto admission = preserve_shutdown_failure(
      first_failure, "admission", [this] {
          return storage_ && storage_->owners
                   ? storage_->owners->request_abort()
                   : seastar::make_ready_future<>();
      });
    co_await std::move(readiness);
    co_await std::move(abort);
    co_await std::move(admission);
    if (stop_signal_) {
        stop_signal_->request_stop();
    }
    // Its periods count over the environments, which stop with the steps.
    if (start_report_) {
        co_await preserve_shutdown_failure(
          first_failure, "start_report", [this] {
              return start_report_->stop();
          });
        stop_reported_ = {};
        start_report_.reset();
    }
    if (lifecycle_) {
        co_await preserve_shutdown_failure(
          first_failure, "services", [this] { return lifecycle_->stop(); });
    }

    // HTTP callbacks go before the metrics and targets they reach.
    admin_server_.reset();
    // The judge was stopped by its step's rollback; the stamps outlive the
    // file systems that store to them, and the fatal action its callers.
    stall_judge_.reset();
    environments_.reset();
    // The fatal action holds the ending stamp, so it goes first.
    fatal_action_.reset();
    stall_stamps_.reset();
    resource_registry_.reset();
    lifecycle_.reset();
    if (crash_recorder_) {
        co_await preserve_shutdown_failure(
          first_failure, "crash_recorder", [this] {
              return crash_recorder_->stop();
          });
        crash_recorder_.reset();
    }
    if (crash_limiter_ && fully_started_ && !first_failure) {
        co_await preserve_shutdown_failure(
          first_failure, "restart_tracker", [this] {
              return crash_limiter_->record_clean_shutdown();
          });
    } else if (crash_limiter_ && start_uncounted_ && !first_failure) {
        // A start refused for what an operator must change, or ended by a
        // stop request, is no unclean exit; a stop that failed leaves it
        // counted. The refusal or the stop and its status stand, counted or
        // not.
        std::exception_ptr uncounted;
        co_await preserve_shutdown_failure(
          uncounted, "restart_tracker", [this] {
              return crash_limiter_->withdraw_start();
          });
    }
    crash_limiter_.reset();
    pid_file_.reset();
    // Last, since the lock was in one of them. One that holds anything stays.
    if (!fully_started_) {
        for (const auto& made : std::views::reverse(made_directories_)) {
            try {
                co_await seastar::remove_file(made.native());
            } catch (...) {
            }
        }
    }
    made_directories_.clear();
    stop_signal_.reset();

    if (first_failure) {
        std::rethrow_exception(first_failure);
    }
}

bool application_state::services_constructed() const noexcept {
    return stop_signal_ != nullptr && lifecycle_ != nullptr
           && admin_server_ != nullptr && resource_registry_ != nullptr
           && environments_ != nullptr;
}

bool application_state::runtime_started() const {
    assert_owner();
    return environments_ != nullptr
           && environments_->state() == runtime::sharded_service_state::started;
}

const service_lifecycle* application_state::lifecycle() const noexcept {
    return lifecycle_.get();
}

} // namespace kwaque::broker::detail
