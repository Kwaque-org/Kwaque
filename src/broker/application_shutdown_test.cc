#include "src/admin/admin_server_test_support.h"
#include "src/base/units.h"
#include "src/broker/application_internal.h"
#include "src/broker/application_test_support.h"
#include "src/broker/damage_marker.h"
#include "src/broker/pid_file.h"
#include "src/broker/startup_policy.h"
#include "src/runtime/production/environment.h"

#include <seastar/core/coroutine.hh>
#include <seastar/core/future.hh>
#include <seastar/core/metrics_api.hh>
#include <seastar/core/seastar.hh>
#include <seastar/core/smp.hh>
#include <seastar/core/sstring.hh>
#include <seastar/net/api.hh>
#include <seastar/testing/test_case.hh>
#include <seastar/util/later.hh>
#include <seastar/util/tmp_file.hh>

#include <boost/test/unit_test.hpp>

#include <cstdint>
#include <exception>
#include <filesystem>
#include <fstream>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>

namespace {
using kwaque::literals::operator""_MiB;

using kwaque::broker::detail::application_state;
using access = kwaque::broker::detail::application_test_access;
using kwaque::admin::detail::lease_loopback_endpoint;
using kwaque::admin::detail::leased_endpoint;

kwaque::config::bootstrap_config configuration(
  const std::filesystem::path& directory, const leased_endpoint& endpoint) {
    // A start opens a data directory an initialization or the operator made.
    std::filesystem::create_directories(directory);
    kwaque::config::bootstrap_config result;
    result.data_directory = directory;
    result.admin_address = endpoint.address;
    result.admin_port = endpoint.port;
    result.diagnostic_memory_per_shard_bytes = 192_MiB;
    return result;
}

// The starts the crash-loop tracker in `directory` counts, or none where
// there is no tracker.
std::optional<std::uint64_t> tracked(const std::filesystem::path& directory) {
    std::ifstream tracker{directory / ".kwaque-crash-loop"};
    if (!tracker) return std::nullopt;
    std::string header, count;
    std::getline(tracker, header);
    std::getline(tracker, count);
    return std::stoull(count);
}

void require_aborted(kwaque::runtime::production::environment& environment) {
    if (
      !environment.abort_requested() || !environment.tasks().admission_closed()
      || !environment.tasks().abort_requested()
      || environment.lifetime().acquire()) {
        throw std::runtime_error(
          "runtime admission must close before cancellation");
    }
}

seastar::future<std::string>
health_response(const leased_endpoint& endpoint, std::string path) {
    auto connection = co_await seastar::connect(endpoint.socket());
    auto input = connection.input();
    auto output = connection.output();
    const auto request
      = "GET " + path
        + " HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n";
    co_await output.write(request);
    co_await output.flush();
    std::string response;
    while (auto bytes = co_await input.read_up_to(4096)) {
        response.append(bytes.get(), bytes.size());
        if (response.size() > 16384) {
            throw std::runtime_error("health response exceeded test bound");
        }
    }
    co_await output.close();
    co_await input.close();
    co_return response;
}

} // namespace

namespace {

// A start that fails with `failure` once its crash report is prepared, whether
// it failed with that, and what it left in `directory`: the starts the crash
// limiter's file counts, and how many crash reports. Starts that are to count
// on one another take one endpoint, so their configuration is the same.
struct failed_start final {
    bool raised{false};
    std::optional<std::uint64_t> counted;
    std::size_t reports{0};
};
template<typename Failure>
seastar::future<failed_start> fail_start(
  std::filesystem::path directory,
  const leased_endpoint& endpoint,
  Failure failure) {
    failed_start answer;
    application_state app;
    access::configure(app, configuration(directory, endpoint));
    app.construct_services(false);
    try {
        co_await access::fail_at_start_boundary_with(app, 8, failure);
    } catch (const Failure& raised) {
        answer.raised = std::string_view{raised.what()} == failure.what();
    } catch (...) {
    }
    BOOST_CHECK(access::services_released(app));
    answer.counted = tracked(directory);
    for (const auto& entry :
         std::filesystem::directory_iterator{directory / "crash_reports"})
        answer.reports += std::filesystem::file_size(entry.path()) != 0;
    co_return answer;
}

} // namespace

// A stop requested while a start runs ends it with status 0, no unclean exit:
// at whichever step it came, the crash counted before it is counted still and
// the start itself is not. Both of one configuration, so the count goes on.
SEASTAR_TEST_CASE(application_stopped_start_is_not_counted_at_each_boundary) {
    seastar::tmp_dir root;
    co_await root.create(
      std::filesystem::temp_directory_path() / "kwaque-stop-boundaries-XXXXXX");
    for (std::size_t point = 0; point < access::start_boundary_count; ++point) {
        const auto path = root.get_path() / std::to_string(point);
        const auto endpoint = lease_loopback_endpoint();
        const auto crashed = co_await fail_start(
          path, endpoint, std::runtime_error{"a failed start"});
        BOOST_REQUIRE(crashed.counted == std::uint64_t{1});
        application_state app;
        access::configure(app, configuration(path, endpoint));
        app.construct_services(false);
        bool cancelled = false;
        try {
            co_await access::stop_at_start_boundary(app, point);
        } catch (const seastar::abort_requested_exception&) {
            cancelled = true;
        }
        BOOST_CHECK(cancelled);
        BOOST_CHECK(access::services_released(app));
        BOOST_CHECK(!access::shutdown_failed(app));
        // A start that opens no store removes the lock file it made.
        BOOST_CHECK(!std::filesystem::exists(path / "kwaque.pid"));
        BOOST_CHECK_MESSAGE(
          tracked(path) == std::uint64_t{1},
          "a start stopped at checkpoint " << point << " was counted");
    }
    co_await root.remove();
}

// What an operator must change, a configuration or a damaged store, is no
// crash: each try says it again, past the crash-loop limit of five, and leaves
// no report. The crashes counted before it are counted still.
SEASTAR_TEST_CASE(application_refused_start_is_no_crash) {
    seastar::tmp_dir root;
    co_await root.create(
      std::filesystem::temp_directory_path() / "kwaque-refused-start-XXXXXX");
    const auto path = root.get_path() / "data";
    const auto endpoint = lease_loopback_endpoint();
    const kwaque::broker::detail::configuration_error unmounted{"unmounted"};
    const kwaque::broker::store_damaged damaged{"damaged"};
    for (int tries = 0; tries != 7; ++tries)
        for (const auto& refused :
             {co_await fail_start(path, endpoint, unmounted),
              co_await fail_start(path, endpoint, damaged)}) {
            BOOST_CHECK(refused.raised);
            BOOST_CHECK(refused.counted == std::uint64_t{0});
            BOOST_CHECK_EQUAL(refused.reports, 0U);
        }
    const auto crashed = co_await fail_start(
      path, endpoint, std::runtime_error{"a failed start"});
    BOOST_CHECK(crashed.raised);
    BOOST_CHECK(crashed.counted == std::uint64_t{1});
    BOOST_CHECK_EQUAL(crashed.reports, 1U);
    const auto after = co_await fail_start(path, endpoint, unmounted);
    BOOST_CHECK(after.raised);
    BOOST_CHECK(after.counted == std::uint64_t{1});
    BOOST_CHECK_EQUAL(after.reports, 1U);
    co_await root.remove();
}

SEASTAR_TEST_CASE(
  application_abort_does_not_wait_for_readiness_acknowledgements) {
    seastar::tmp_dir root;
    co_await root.create(
      std::filesystem::temp_directory_path() / "kwaque-readiness-drain-XXXXXX");
    const auto endpoint = lease_loopback_endpoint();
    application_state app;
    access::configure(app, configuration(root.get_path(), endpoint));
    app.construct_services(false);
    co_await app.start_services();
    seastar::promise<> release;
    seastar::promise<> entered;
    auto stopping = access::shutdown_with_readiness(
      app, [&] -> seastar::future<> {
          co_await access::begin_admin_shutdown(app);
          entered.set_value();
          co_await release.get_future();
      });
    co_await entered.get_future();
    co_await access::on_environments(app, require_aborted);
    BOOST_CHECK(!stopping.available());
    BOOST_CHECK_THROW(
      kwaque::broker::pid_file{root.get_path() / "kwaque.pid"},
      kwaque::broker::pid_file_locked);
    // A draining broker is not ready but stays live.
    const auto ready = co_await health_response(endpoint, "/v1/health/ready");
    BOOST_CHECK(ready.starts_with("HTTP/1.1 503"));
    const auto live = co_await health_response(endpoint, "/v1/health/live");
    BOOST_CHECK(live.starts_with("HTTP/1.1 200"));
    BOOST_CHECK(
      seastar::metrics::impl::get_value_map().contains(
        seastar::sstring{"runtime_task_active"}));
    auto also_stopping = app.shutdown();
    BOOST_CHECK(!also_stopping.available());
    release.set_value();
    co_await std::move(stopping);
    co_await std::move(also_stopping);
    BOOST_CHECK(access::services_released(app));
    // A clean stop keeps the tracker, with no count.
    BOOST_CHECK(tracked(root.get_path()) == std::uint64_t{0});
    BOOST_CHECK(!seastar::metrics::impl::get_value_map().contains(
      seastar::sstring{"runtime_task_active"}));
    co_await root.remove();
}

// A stop whose step fails on one shard runs every later step and raises the
// failure, so the process exits 1, and records no clean stop: the crash
// limiter's file still counts the start, where a clean stop leaves no count.
SEASTAR_TEST_CASE(application_failed_stop_records_no_clean_stop) {
    seastar::tmp_dir root;
    co_await root.create(
      std::filesystem::temp_directory_path() / "kwaque-failed-stop-XXXXXX");
    application_state app;
    access::configure(
      app, configuration(root.get_path(), lease_loopback_endpoint()));
    app.construct_services(false);
    co_await app.start_services();
    BOOST_REQUIRE(tracked(root.get_path()) == std::uint64_t{1});
    co_await access::add_cleanup(app, [&app] {
        return access::on_environments(
          app,
          [](kwaque::runtime::production::environment&) -> seastar::future<> {
              if (
                seastar::this_shard_id() + 1 == seastar::this_smp_shard_count())
                  throw std::runtime_error("injected stop failure");
              co_return;
          });
    });
    bool raised = false;
    try {
        co_await app.shutdown();
    } catch (const std::runtime_error&) {
        raised = true;
    }
    BOOST_CHECK(raised);
    BOOST_CHECK(access::shutdown_failed(app));
    BOOST_CHECK(access::services_released(app));
    BOOST_CHECK(tracked(root.get_path()) == std::uint64_t{1});
    co_await root.remove();
}

SEASTAR_TEST_CASE(application_abort_precedes_parked_dependent_cleanup) {
    seastar::tmp_dir root;
    co_await root.create(
      std::filesystem::temp_directory_path() / "kwaque-parked-drain-XXXXXX");
    application_state app;
    access::configure(
      app, configuration(root.get_path(), lease_loopback_endpoint()));
    app.construct_services(false);
    co_await app.start_services();
    seastar::promise<> release;
    seastar::promise<> entered;
    co_await access::add_cleanup(app, [&] -> seastar::future<> {
        entered.set_value();
        co_await release.get_future();
    });
    auto stopping = app.shutdown();
    co_await entered.get_future();
    co_await access::on_environments(app, require_aborted);
    BOOST_CHECK(tracked(root.get_path()) == std::uint64_t{1});
    release.set_value();
    co_await std::move(stopping);
    BOOST_CHECK(tracked(root.get_path()) == std::uint64_t{0});
    co_await root.remove();
}

SEASTAR_TEST_CASE(
  application_failed_readiness_and_cleanup_keep_first_failure_and_restart_evidence) {
    seastar::tmp_dir root;
    co_await root.create(
      std::filesystem::temp_directory_path() / "kwaque-failed-drain-XXXXXX");
    application_state app;
    access::configure(
      app, configuration(root.get_path(), lease_loopback_endpoint()));
    app.construct_services(false);
    co_await app.start_services();
    bool cleaned = false;
    co_await access::add_cleanup(app, [&] -> seastar::future<> {
        co_await access::on_environments(app, require_aborted);
        cleaned = true;
        throw std::runtime_error("later cleanup failure");
    });
    const auto expected = std::make_exception_ptr(
      std::runtime_error("first readiness failure"));
    for (unsigned attempt = 0; attempt < 2; ++attempt) {
        auto stopping = attempt == 0
                          ? access::shutdown_with_readiness(
                              app,
                              [&] -> seastar::future<> {
                                  co_await access::begin_admin_shutdown(app);
                                  std::rethrow_exception(expected);
                              })
                          : app.shutdown();
        try {
            co_await std::move(stopping);
            BOOST_FAIL("shutdown must report the first failure");
        } catch (...) {
            BOOST_CHECK(std::current_exception() == expected);
        }
    }
    BOOST_CHECK(cleaned);
    BOOST_CHECK(access::shutdown_failed(app));
    BOOST_CHECK(access::services_released(app));
    BOOST_CHECK(tracked(root.get_path()) == std::uint64_t{1});
    // No storage device, so no store was opened: the lock file it made goes.
    BOOST_CHECK(!std::filesystem::exists(root.get_path() / "kwaque.pid"));
    co_await root.remove();
}

SEASTAR_TEST_CASE(application_concurrent_stop_waits_for_startup_rollback) {
    seastar::tmp_dir root;
    co_await root.create(
      std::filesystem::temp_directory_path() / "kwaque-start-stop-XXXXXX");
    application_state app;
    access::configure(
      app, configuration(root.get_path(), lease_loopback_endpoint()));
    app.construct_services(false);
    auto starting = app.start_services();
    BOOST_CHECK(!starting.available());
    auto stopping = app.shutdown();
    auto also_stopping = app.shutdown();
    bool cancelled = false;
    try {
        co_await std::move(starting);
    } catch (const seastar::abort_requested_exception&) {
        cancelled = true;
    }
    co_await std::move(stopping);
    co_await std::move(also_stopping);
    BOOST_CHECK(cancelled);
    BOOST_CHECK(access::services_released(app));
    BOOST_CHECK(!access::shutdown_failed(app));
    co_await root.remove();
}

SEASTAR_TEST_CASE(
  application_startup_cancellation_does_not_hide_cleanup_failure) {
    seastar::tmp_dir root;
    co_await root.create(
      std::filesystem::temp_directory_path()
      / "kwaque-cancel-cleanup-failure-XXXXXX");
    application_state app;
    access::configure(
      app, configuration(root.get_path(), lease_loopback_endpoint()));
    app.construct_services(false);
    const auto expected = std::make_exception_ptr(
      std::runtime_error("mandatory cleanup failed"));
    co_await access::add_cleanup(
      app, [expected] { return seastar::make_exception_future<>(expected); });
    bool cancelled = false;
    try {
        co_await access::stop_at_start_boundary(
          app, access::start_boundary_count - 1);
    } catch (const seastar::abort_requested_exception&) {
        cancelled = true;
    }
    BOOST_CHECK(cancelled);
    BOOST_CHECK(access::shutdown_failed(app));
    BOOST_CHECK(access::services_released(app));
    try {
        co_await app.shutdown();
        BOOST_FAIL(
          "cleanup failure must remain visible after startup cancellation");
    } catch (...) {
        BOOST_CHECK(std::current_exception() == expected);
    }
    // A start a stop ended whose stop failed is counted.
    BOOST_CHECK(tracked(root.get_path()) == std::uint64_t{1});
    co_await root.remove();
}
