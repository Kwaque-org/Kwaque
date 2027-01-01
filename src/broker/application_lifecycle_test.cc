#include "src/admin/admin_limits.h"
#include "src/admin/admin_server_test_support.h"
#include "src/base/units.h"
#include "src/broker/application_internal.h"
#include "src/broker/application_test_support.h"
#include "src/broker/reactor_headroom.h"
#include "src/broker/service_lifecycle.h"
#include "src/broker/storage_directories.h"
#include "src/broker/storage_plan.h"
#include "src/resource/resource_config.h"
#include "src/resource/resource_manager.h"
#include "src/resource/resource_registry.h"
#include "src/runtime/production/clocks.h"
#include "src/runtime/production/file.h"
#include "src/storage/local_engine_fitting.h"
#include "src/storage/tests/engine_budgets.h"
#include "src/storage/workload_budget.h"

#include <seastar/core/abort_source.hh>
#include <seastar/core/coroutine.hh>
#include <seastar/core/future.hh>
#include <seastar/core/memory.hh>
#include <seastar/core/metrics_api.hh>
#include <seastar/core/seastar.hh>
#include <seastar/core/sstring.hh>
#include <seastar/net/api.hh>
#include <seastar/testing/test_case.hh>
#include <seastar/util/later.hh>
#include <seastar/util/tmp_file.hh>

#include <boost/test/unit_test.hpp>
#include <sys/resource.h>
#include <sys/stat.h>
#include <sys/sysinfo.h>

#include <array>
#include <charconv>
#include <cstdint>
#include <exception>
#include <filesystem>
#include <limits>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <system_error>
#include <utility>
#include <vector>

namespace {
using kwaque::admin::detail::lease_loopback_endpoint;
using kwaque::admin::detail::leased_endpoint;
using kwaque::literals::operator""_GiB;
using kwaque::literals::operator""_MiB;

seastar::future<> ready() { return seastar::make_ready_future<>(); }

void require_endpoint_available(const leased_endpoint& endpoint) {
    seastar::listen_options options;
    options.reuse_address = false;
    auto listener = seastar::listen(endpoint.socket(), options);
    listener.abort_accept();
}

bool metric_registered(const char* name) {
    return seastar::metrics::impl::get_value_map().contains(
      seastar::sstring{name});
}

void require_no_application_metrics() {
    for (const auto name : {
           "broker_process_readiness",
           "broker_http_requests_total",
           "runtime_task_active",
           "runtime_timer_active",
           "resource_manager_memory_configured_bytes",
         }) {
        BOOST_CHECK(!metric_registered(name));
    }
}

kwaque::config::bootstrap_config application_config(
  std::filesystem::path data_directory, const leased_endpoint& endpoint) {
    // A start opens a data directory an initialization or the operator made.
    std::filesystem::create_directories(data_directory);
    auto result = kwaque::config::bootstrap_config{};
    result.data_directory = std::move(data_directory);
    result.admin_address = endpoint.address;
    result.admin_port = endpoint.port;
    result.developer_mode = true;
    result.diagnostic_memory_per_shard_bytes = 128_MiB;
    return result;
}

// The fitting of the engine a production shard runs.
using production_fitting = kwaque::storage::local_engine_fitting<
  kwaque::runtime::production::file_system,
  kwaque::broker::storage_directories,
  kwaque::runtime::production::monotonic_clock>;

// A start with one device whose plan cannot give one seal of a failed
// segment: the largest batches there are need more of the appends than a shard
// of 384 MiB has.
kwaque::config::bootstrap_config
refused_configuration(const std::filesystem::path& data_directory) {
    auto configuration = application_config(
      data_directory, lease_loopback_endpoint());
    configuration.diagnostic_memory_per_shard_bytes = 384_MiB;
    configuration.storage.maximum_batch_bytes = kwaque::config::batch_bytes_max;
    configuration.storage.devices = {
      {.path = data_directory, .role = kwaque::config::device_role::all}};
    return configuration;
}

// The shard's memory a refusal names, and the least whose plan holds.
struct named_memory final {
    std::uint64_t shard{0}, required{0};
};
std::optional<named_memory> named_memory_of(std::string_view text) {
    constexpr std::string_view shard = "shard memory ";
    constexpr std::string_view below = " bytes below required ";
    const auto number = [](std::string_view& rest, std::uint64_t& value) {
        const auto [end, parsed] = std::from_chars(
          rest.data(), rest.data() + rest.size(), value);
        if (parsed != std::errc{}) return false;
        rest.remove_prefix(static_cast<std::size_t>(end - rest.data()));
        return true;
    };
    const auto at = text.find(shard);
    if (at == std::string_view::npos) return std::nullopt;
    auto rest = text.substr(at + shard.size());
    named_memory named;
    if (!number(rest, named.shard) || !rest.starts_with(below))
        return std::nullopt;
    rest.remove_prefix(below.size());
    if (!number(rest, named.required)) return std::nullopt;
    return named;
}

// The memory this shard's start observes: the reactor's under the native
// allocator, the diagnostic figure under the system allocator.
std::uint64_t observed_shard_memory(std::uint64_t diagnostic) {
#if defined(SEASTAR_DEFAULT_ALLOCATOR)
    return diagnostic;
#else
    static_cast<void>(diagnostic);
    return seastar::memory::stats().total_memory();
#endif
}

// Runs `body` with budgets cut from a resource registry and manager of the
// test's own, whose classes hold any shard of up to `memory` bytes. Only one
// registry runs in a process and one manager on a shard, so they start only
// once every other has stopped.
template<typename Body>
seastar::future<> with_pricing(std::uint64_t memory, Body body) {
    auto classes = kwaque::resource::resource_config::from_total_memory(
      kwaque::byte_count{memory});
    BOOST_REQUIRE(classes.has_value());
    kwaque::resource::resource_registry registry;
    co_await registry.start(*classes);
    std::exception_ptr failure;
    {
        kwaque::resource::resource_manager manager{registry.handles()};
        try {
            co_await manager.start();
            const kwaque::broker::budget_cut cut
              = kwaque::storage::testing::manager_cut(manager);
            co_await body(cut);
        } catch (...) {
            failure = std::current_exception();
        }
        co_await manager.stop();
    }
    co_await registry.stop();
    if (failure) std::rethrow_exception(failure);
}

// The descriptors a shard of a one-shard start plans with.
std::uint64_t start_descriptors() {
    struct ::rlimit limit{};
    BOOST_REQUIRE_EQUAL(::getrlimit(RLIMIT_NOFILE, &limit), 0);
    const auto soft = limit.rlim_cur == RLIM_INFINITY
                        ? std::numeric_limits<std::uint64_t>::max()
                        : static_cast<std::uint64_t>(limit.rlim_cur);
    return kwaque::broker::shard_descriptors(
      soft, kwaque::broker::reserved_descriptors(1, 1).value(), 1);
}

} // namespace

SEASTAR_TEST_CASE(resource_configuration_uses_smallest_shard_allocator) {
    constexpr std::uint64_t mebibyte{1'024U * 1'024U};
    const std::array observed{
      kwaque::byte_count{96U * mebibyte},
      kwaque::byte_count{64U * mebibyte},
      kwaque::byte_count{80U * mebibyte},
    };
    auto minimum = kwaque::byte_count{
      std::numeric_limits<std::uint64_t>::max()};
    for (const auto shard_memory : observed) {
        minimum = kwaque::broker::detail::reduce_minimum_shard_memory(
          minimum, shard_memory);
    }

    const auto configured = kwaque::broker::detail::broker_resource_config(
      minimum);
    BOOST_CHECK_EQUAL(configured.total_memory().value(), 64U * mebibyte);
    BOOST_CHECK_EQUAL(
      configured.reactor_headroom().value(),
      kwaque::broker::reactor_headroom(minimum).value());
    co_return;
}

// The reactor's headroom, the allocator's page array with it, and the admin's
// memory are kept out of the classes; the least memory a shard is supported
// with is the storage plan's, not a fixed floor.
SEASTAR_TEST_CASE(broker_memory_reservations_leave_the_classes_the_rest) {
    constexpr std::uint64_t mebibyte{1_MiB};
    for (const auto memory : {132U * mebibyte, 64U * mebibyte}) {
        const auto total = kwaque::byte_count{memory};
        const auto headroom = kwaque::broker::reactor_headroom(total);
        const auto configured = kwaque::broker::detail::broker_resource_config(
          total);
        BOOST_CHECK_EQUAL(
          configured.admin_memory_reservation().value(),
          kwaque::admin::admin_reservation_bytes);
        BOOST_CHECK_EQUAL(
          configured.reactor_headroom().value(), headroom.value());
        std::uint64_t shares = 0;
        for (const auto budget : configured.budgets()) {
            shares += budget.value();
        }
        BOOST_CHECK_EQUAL(
          shares,
          memory - headroom.value() - kwaque::admin::admin_reservation_bytes);
    }
#if !defined(SEASTAR_DEFAULT_ALLOCATOR)
    BOOST_CHECK_EQUAL(
      kwaque::broker::reactor_headroom(kwaque::byte_count{132U * mebibyte})
        .value(),
      18U * mebibyte);
#endif
    BOOST_CHECK_THROW(
      static_cast<void>(kwaque::broker::detail::broker_resource_config(
        kwaque::byte_count{64U * mebibyte - 1U})),
      std::system_error);
    co_return;
}

SEASTAR_TEST_CASE(application_rolls_back_every_global_start_boundary) {
    seastar::tmp_dir root;
    co_await root.create(
      std::filesystem::temp_directory_path()
      / "kwaque-application-checkpoints-XXXXXX");

    for (std::size_t point = 0; point < kwaque::broker::detail::
                                  application_test_access::start_boundary_count;
         ++point) {
        const auto endpoint = lease_loopback_endpoint();
        const auto data_directory = root.get_path()
                                    / ("boundary-" + std::to_string(point));
        kwaque::broker::detail::application_state target;
        kwaque::broker::detail::application_test_access::configure(
          target, application_config(data_directory, endpoint));
        target.construct_services(false);

        bool injected = false;
        try {
            co_await kwaque::broker::detail::application_test_access::
              fail_at_start_boundary(target, point);
        } catch (
          const kwaque::broker::detail::application_start_checkpoint_failure&) {
            injected = true;
        }
        BOOST_REQUIRE(injected);
        BOOST_CHECK(
          kwaque::broker::detail::application_test_access::services_released(
            target));
        BOOST_CHECK(!target.services_constructed());
        // A start that opens no store removes the lock file it made.
        BOOST_CHECK(!std::filesystem::exists(data_directory / "kwaque.pid"));
        require_endpoint_available(endpoint);
        require_no_application_metrics();
    }

    const auto endpoint = lease_loopback_endpoint();
    const auto data_directory = root.get_path() / "successful-replacement";
    kwaque::broker::detail::application_state replacement;
    kwaque::broker::detail::application_test_access::configure(
      replacement, application_config(data_directory, endpoint));
    replacement.construct_services(false);
    co_await replacement.start_services();
    BOOST_CHECK(replacement.runtime_started());
    co_await replacement.shutdown();
    BOOST_CHECK(
      kwaque::broker::detail::application_test_access::services_released(
        replacement));
    // No storage device: the store is never opened, so the lock file this
    // start made goes at its stop.
    BOOST_CHECK(!std::filesystem::exists(data_directory / "kwaque.pid"));
    require_endpoint_available(endpoint);
    require_no_application_metrics();

    co_await root.remove();
}

SEASTAR_TEST_CASE(start_records_each_configured_device_root_for_the_store) {
    using kwaque::broker::detail::application_test_access;
    using kwaque::config::device_role;
    seastar::tmp_dir root;
    co_await root.create(
      std::filesystem::temp_directory_path()
      / "kwaque-application-devices-XXXXXX");
    const auto data_directory = root.get_path() / "data";
    const auto present = root.get_path() / "device-present";
    const auto missing = root.get_path() / "device-missing";
    std::filesystem::create_directories(present);
    const auto identity_of = [](const std::filesystem::path& path) {
        struct stat status{};
        BOOST_REQUIRE_EQUAL(::stat(path.c_str(), &status), 0);
        return kwaque::broker::device_root_identity{
          .device = static_cast<std::uint64_t>(status.st_dev),
          .inode = static_cast<std::uint64_t>(status.st_ino)};
    };

    for (const bool configured : {false, true}) {
        auto configuration = application_config(
          data_directory, lease_loopback_endpoint());
        if (configured) {
            // A shard with storage devices has the memory its budget plan
            // needs.
            configuration.diagnostic_memory_per_shard_bytes = 512_MiB;
            configuration.storage.devices = {
              {.path = data_directory, .role = device_role::all},
              {.path = present, .role = device_role::data},
              {.path = missing, .role = device_role::data},
            };
        }
        kwaque::broker::detail::application_state target;
        application_test_access::configure(target, std::move(configuration));
        target.construct_services(false);
        // Host checks report and never refuse: the start passes them with a
        // root missing, and stops after them, before the store step would
        // refuse that root.
        bool stopped = false;
        try {
            co_await application_test_access::stop_at_start_boundary(target, 4);
        } catch (const seastar::abort_requested_exception&) {
            stopped = true;
        }
        BOOST_CHECK(stopped);
        const auto& roots = application_test_access::device_roots(target);
        if (!configured) {
            BOOST_CHECK(roots.empty());
        } else {
            BOOST_REQUIRE_EQUAL(roots.size(), 3U);
            BOOST_REQUIRE(roots[0].has_value() && roots[1].has_value());
            BOOST_CHECK(*roots[0] == identity_of(data_directory));
            BOOST_CHECK(*roots[1] == identity_of(present));
            BOOST_REQUIRE(!roots[2].has_value());
            BOOST_CHECK(
              roots[2].error() == std::errc::no_such_file_or_directory);
        }
        co_await target.shutdown();
    }
    co_await root.remove();
}

// A start with storage devices makes each shard's budget plan before admin:
// its record names every budget, W, C and the lease, and the startup policy
// record every value the engine's configuration takes.
SEASTAR_TEST_CASE(start_plans_storage_for_its_devices) {
    using kwaque::broker::detail::application_test_access;
    using kwaque::config::device_role;
    seastar::tmp_dir root;
    co_await root.create(
      std::filesystem::temp_directory_path()
      / "kwaque-application-plan-XXXXXX");
    const auto data_directory = root.get_path() / "data";
    auto configuration = application_config(
      data_directory, lease_loopback_endpoint());
    configuration.diagnostic_memory_per_shard_bytes = 512_MiB;
    configuration.storage.devices = {
      {.path = data_directory, .role = device_role::all}};
    // The first start fills the WAL: no more than it must.
    configuration.storage.wal_file_bytes = 16_MiB;
    configuration.metadata.journal_file_bytes = 5_MiB;
    configuration.metadata.journal_retained_files = 4;
    // A start opens only a store an initialization made.
    {
        kwaque::broker::detail::application_state initialize;
        application_test_access::configure(initialize, configuration);
        application_test_access::select_mode(
          initialize, kwaque::broker::detail::operator_mode{});
        initialize.construct_services(false);
        std::exception_ptr refused;
        try {
            co_await initialize.start_services();
            BOOST_CHECK_EQUAL(
              application_test_access::mode_report(initialize).front(),
              "store initialized");
        } catch (...) {
            refused = std::current_exception();
        }
        co_await initialize.shutdown();
        if (refused) {
            co_await root.remove();
            std::rethrow_exception(refused);
        }
    }
    kwaque::broker::detail::application_state target;
    application_test_access::configure(target, std::move(configuration));
    target.construct_services(false);
    std::exception_ptr failure;
    try {
        // A start whose plan holds never searches for the least memory that
        // would: it does not pass the search's checkpoint, which fails it.
        co_await application_test_access::fail_at_start_boundary(
          target, application_test_access::floor_search_boundary);
        BOOST_CHECK_EQUAL(
          application_test_access::store_devices(target).size(), 1U);
        const auto* plan = application_test_access::storage_plan(target);
        BOOST_REQUIRE(plan != nullptr);
        const auto& fitted = plan->configuration;
        BOOST_CHECK_GE(fitted.table.maximum_writable, 1U);
        BOOST_CHECK_GT(
          fitted.table.maximum_restart_catalog, fitted.table.listed_unsealed());
        BOOST_CHECK_EQUAL(
          plan->owners_appends.value() + plan->owners_readers.value()
            + plan->limits.lease.bytes.value(),
          plan->shared.value());
        const auto& record = application_test_access::storage_plan_record(
          target);
        BOOST_CHECK(record.starts_with("shard_memory_bytes="));
        for (const auto* key : {
               "recommended_shard_memory_bytes",
               "class_foreground_protocol_bytes",
               "class_metadata_bytes",
               "class_maintenance_bytes",
               "appends_bytes",
               "appends_tasks",
               "appends_handles",
               "readers_bytes",
               "metadata_bytes",
               "maintenance_bytes",
               "lease_bytes",
               "lease_tasks",
               "lease_handles",
               "writable",
               "restart_catalog",
               "owners_appends_bytes",
               "owners_readers_bytes",
               "cache_capacity_bytes",
               "start_wal_decode_bytes",
             }) {
            BOOST_CHECK_MESSAGE(
              record.find(std::string{" "} + key + "=") != std::string::npos,
              "the storage plan record does not render " << key);
        }
    } catch (...) {
        failure = std::current_exception();
    }
    co_await target.shutdown();
    co_await root.remove();
    if (failure) std::rethrow_exception(failure);
}

// A start that meets more metadata than its memory has room for names the least
// shard memory whose plan has it, which is more than the next there is.
SEASTAR_TEST_CASE(start_names_the_memory_that_the_metadata_needs) {
    using kwaque::broker::detail::application_state;
    using kwaque::broker::detail::application_test_access;
    using kwaque::config::device_role;
    seastar::tmp_dir root;
    co_await root.create(
      std::filesystem::temp_directory_path()
      / "kwaque-application-state-XXXXXX");
    const auto data_directory = root.get_path() / "data";
    auto configuration = application_config(
      data_directory, lease_loopback_endpoint());
    configuration.diagnostic_memory_per_shard_bytes = 384_MiB;
    configuration.storage.devices = {
      {.path = data_directory, .role = device_role::all}};
    configuration.storage.wal_file_bytes = 16_MiB;
    configuration.metadata.ring_size = 4;
    configuration.metadata.journal_file_bytes = 5_MiB;
    configuration.metadata.journal_retained_files = 4;
    std::exception_ptr failure;
    std::optional<std::string> refusal;
    enum class life { makes, fills, meets };
    for (const auto as : {life::makes, life::fills, life::meets}) {
        application_state target;
        application_test_access::configure(target, configuration);
        if (as == life::makes)
            application_test_access::select_mode(
              target, kwaque::broker::detail::operator_mode{});
        target.construct_services(false);
        try {
            co_await application_test_access::start_with(
              target, [](std::size_t) {});
            BOOST_CHECK(as != life::meets);
            if (as == life::fills)
                co_await application_test_access::outgrow_plan(target);
        } catch (const kwaque::broker::detail::configuration_error& refused) {
            BOOST_CHECK(as == life::meets);
            refusal = refused.what();
        } catch (...) {
            failure = std::current_exception();
        }
        co_await target.shutdown();
        if (failure) break;
    }
    co_await root.remove();
    if (failure) std::rethrow_exception(failure);
    BOOST_REQUIRE(refusal);
    BOOST_TEST_MESSAGE(*refusal);
    BOOST_CHECK(
      refusal->find("cannot give the store's metadata in memory")
      != std::string::npos);
    const auto named = named_memory_of(*refusal);
    BOOST_REQUIRE_MESSAGE(
      named.has_value(), "no memory is named: " << *refusal);
    BOOST_CHECK_GT(named->required, named->shard + 2_MiB);
    BOOST_CHECK_EQUAL(named->required % 2_MiB, 0U);
}

// A plan that cannot give one seal of a failed segment refuses the start as
// a configuration error naming the class, the need and the shortfall, the
// shard's memory and the least whose plan holds: a memory a shard can be
// given, at most the host's physical memory. Priced again here, that memory's
// plan holds and the one 2 MiB below it does not; the test's own registry
// and manager start, so the refused start stopped those it priced with.
SEASTAR_TEST_CASE(start_refuses_a_storage_plan_that_cannot_hold) {
    using kwaque::broker::detail::application_test_access;
    seastar::tmp_dir root;
    co_await root.create(
      std::filesystem::temp_directory_path()
      / "kwaque-application-refused-XXXXXX");
    const auto data_directory = root.get_path() / "data";
    const auto configuration = refused_configuration(data_directory);
    kwaque::broker::detail::application_state target;
    application_test_access::configure(target, configuration);
    target.construct_services(false);
    std::exception_ptr failure;
    try {
        std::string refused;
        try {
            co_await target.start_services();
        } catch (const kwaque::broker::detail::configuration_error& error) {
            refused = error.what();
        }
        BOOST_TEST_MESSAGE("refused: " << refused);
        BOOST_CHECK(refused.find("foreground_protocol") != std::string::npos);
        BOOST_CHECK(
          refused.find("one seal of a failed segment") != std::string::npos);
        BOOST_CHECK(refused.find(" short") != std::string::npos);
        BOOST_CHECK(application_test_access::services_released(target));
        BOOST_CHECK(!target.services_constructed());
        require_no_application_metrics();

        const auto named = named_memory_of(refused);
        BOOST_REQUIRE_MESSAGE(
          named.has_value(), "the refusal names no memory a shard requires");
        BOOST_CHECK_EQUAL(
          named->shard,
          observed_shard_memory(
            *configuration.diagnostic_memory_per_shard_bytes));
        BOOST_CHECK_GT(named->required, named->shard);
        BOOST_CHECK_EQUAL(named->required % 2_MiB, 0U);
        struct ::sysinfo host{};
        BOOST_REQUIRE_EQUAL(::sysinfo(&host), 0);
        BOOST_CHECK_LE(
          named->required, std::uint64_t{host.totalram} * host.mem_unit);
        const auto configured = kwaque::broker::engine_configuration(
          configuration, 1);
        BOOST_REQUIRE(configured.has_value());
        const auto journal = kwaque::broker::journal_configuration(
          configuration, 1);
        BOOST_REQUIRE(journal.has_value());
        const auto descriptors = start_descriptors();
        co_await with_pricing(
          named->required,
          [&](const kwaque::broker::budget_cut& cut) -> seastar::future<> {
              for (const auto memory :
                   {named->required, named->required - 2_MiB}) {
                  const auto classes = kwaque::broker::shard_classes(
                    kwaque::byte_count{memory});
                  BOOST_REQUIRE(classes.has_value());
                  const auto plan
                    = kwaque::broker::plan_shard<production_fitting>(
                      cut, *classes, *configured, *journal, descriptors);
                  BOOST_CHECK_MESSAGE(
                    plan.has_value() == (memory == named->required),
                    memory << " bytes: "
                           << (plan ? std::string{"holds"}
                                    : kwaque::broker::describe_refusal(
                                        plan.error())));
              }
              co_return;
          });
    } catch (...) {
        failure = std::current_exception();
    }
    co_await root.remove();
    if (failure) std::rethrow_exception(failure);
}

// A search that ends in an error still stops the registry and manager it
// priced with before the start's error is thrown, and the error names why it
// did not end.
SEASTAR_TEST_CASE(start_refusal_stops_its_pricing_when_the_search_fails) {
    using kwaque::broker::detail::application_test_access;
    seastar::tmp_dir root;
    co_await root.create(
      std::filesystem::temp_directory_path()
      / "kwaque-application-search-XXXXXX");
    const auto data_directory = root.get_path() / "data";
    const auto configuration = refused_configuration(data_directory);
    kwaque::broker::detail::application_state target;
    application_test_access::configure(target, configuration);
    target.construct_services(false);
    std::exception_ptr failure;
    try {
        std::string refused;
        try {
            co_await application_test_access::fail_at_start_boundary(
              target, application_test_access::floor_search_boundary);
        } catch (const kwaque::broker::detail::configuration_error& error) {
            refused = error.what();
        }
        BOOST_TEST_MESSAGE("refused: " << refused);
        BOOST_CHECK(
          refused.find("one seal of a failed segment") != std::string::npos);
        BOOST_CHECK_MESSAGE(
          refused.find(
            "; shard memory "
            + std::to_string(observed_shard_memory(
              *configuration.diagnostic_memory_per_shard_bytes))
            + " bytes (the least whose plan holds was not found: injected "
              "broker startup checkpoint failure);")
            != std::string::npos,
          "the refusal does not name why its search did not end");
        BOOST_CHECK(application_test_access::services_released(target));
        BOOST_CHECK(!target.services_constructed());
        require_no_application_metrics();
        // The test's own registry and manager start: the search stopped its.
        co_await with_pricing(
          1_GiB, [](const kwaque::broker::budget_cut&) -> seastar::future<> {
              co_return;
          });
    } catch (...) {
        failure = std::current_exception();
    }
    co_await root.remove();
    if (failure) std::rethrow_exception(failure);
}

SEASTAR_TEST_CASE(lifecycle_starts_in_order_and_stops_in_reverse) {
    seastar::abort_source abort_source;
    kwaque::broker::service_lifecycle lifecycle(abort_source);
    std::vector<std::string> events;

    co_await lifecycle.start_step(
      "step",
      [&events] {
          events.emplace_back("start:first");
          return ready();
      },
      [&events] {
          events.emplace_back("stop:first");
          return ready();
      });
    co_await lifecycle.start_step(
      "step",
      [&events] {
          events.emplace_back("start:second");
          return ready();
      },
      [&events] {
          events.emplace_back("stop:second");
          return ready();
      });
    co_await lifecycle.stop();

    const std::vector<std::string> expected{
      "start:first", "start:second", "stop:second", "stop:first"};
    BOOST_CHECK(events == expected);
    BOOST_CHECK_EQUAL(lifecycle.running_steps(), 0U);
}

SEASTAR_TEST_CASE(lifecycle_retains_cleanup_after_start_failure_until_stop) {
    seastar::abort_source abort_source;
    kwaque::broker::service_lifecycle lifecycle(abort_source);
    std::vector<std::string> events;

    co_await lifecycle.start_step(
      "step",
      [&events] {
          events.emplace_back("start:first");
          return ready();
      },
      [&events] {
          events.emplace_back("stop:first");
          return ready();
      });

    bool failed = false;
    try {
        co_await lifecycle.start_step(
          "step",
          [&events] {
              events.emplace_back("start:second");
              return seastar::make_exception_future<>(
                std::runtime_error("injected startup failure"));
          },
          [&events] {
              events.emplace_back("stop:second");
              return ready();
          });
    } catch (const std::runtime_error&) {
        failed = true;
    }

    BOOST_REQUIRE(failed);
    // The failed step's cleanup was registered before it ran.
    BOOST_CHECK_EQUAL(lifecycle.running_steps(), 2U);
    co_await lifecycle.stop();
    const std::vector<std::string> expected{
      "start:first", "start:second", "stop:second", "stop:first"};
    BOOST_CHECK(events == expected);
    BOOST_CHECK_EQUAL(lifecycle.running_steps(), 0U);
}

SEASTAR_TEST_CASE(lifecycle_stop_is_idempotent_while_cleanup_is_pending) {
    seastar::abort_source abort_source;
    kwaque::broker::service_lifecycle lifecycle(abort_source);
    seastar::promise<> release;
    unsigned stops = 0;

    co_await lifecycle.start_step(
      "step",
      [] { return ready(); },
      [&release, &stops] -> seastar::future<> {
          ++stops;
          co_await release.get_future();
      });
    auto first_stop = lifecycle.stop();
    auto second_stop = lifecycle.stop();
    co_await seastar::yield();
    BOOST_CHECK(!first_stop.available());
    BOOST_CHECK(!second_stop.available());
    BOOST_CHECK_EQUAL(stops, 1U);

    release.set_value();
    co_await std::move(first_stop);
    co_await std::move(second_stop);
    BOOST_CHECK(
      lifecycle.state() == kwaque::broker::service_lifecycle_state::stopped);
}

SEASTAR_TEST_CASE(lifecycle_retains_cleanup_when_startup_is_interrupted) {
    seastar::abort_source abort_source;
    kwaque::broker::service_lifecycle lifecycle(abort_source);
    std::vector<std::string> events;

    co_await lifecycle.start_step(
      "step",
      [&events] {
          events.emplace_back("start:first");
          return ready();
      },
      [&events] {
          events.emplace_back("stop:first");
          return ready();
      });
    abort_source.request_abort();

    bool interrupted = false;
    try {
        co_await lifecycle.start_step(
          "step",
          [&events] {
              events.emplace_back("start:second");
              return ready();
          },
          [&events] {
              events.emplace_back("stop:second");
              return ready();
          });
    } catch (const seastar::abort_requested_exception&) {
        interrupted = true;
    }

    BOOST_REQUIRE(interrupted);
    BOOST_CHECK_EQUAL(lifecycle.running_steps(), 1U);
    co_await lifecycle.stop();
    const std::vector<std::string> expected{"start:first", "stop:first"};
    BOOST_CHECK(events == expected);
    BOOST_CHECK_EQUAL(lifecycle.running_steps(), 0U);
}

SEASTAR_TEST_CASE(lifecycle_preserves_first_stop_failure_and_finishes_cleanup) {
    seastar::abort_source abort_source;
    kwaque::broker::service_lifecycle lifecycle(abort_source);
    std::vector<std::string> events;

    co_await lifecycle.start_step(
      "step",
      [] { return ready(); },
      [&events] {
          events.emplace_back("stop:first");
          return ready();
      });
    co_await lifecycle.start_step(
      "step",
      [] { return ready(); },
      [&events] {
          events.emplace_back("stop:second");
          return seastar::make_exception_future<>(
            std::runtime_error("injected stop failure"));
      });

    for (unsigned attempt = 0; attempt < 2; ++attempt) {
        bool failed = false;
        try {
            co_await lifecycle.stop();
        } catch (const std::runtime_error&) {
            failed = true;
        }
        BOOST_REQUIRE(failed);
    }

    const std::vector<std::string> expected{"stop:second", "stop:first"};
    BOOST_CHECK(events == expected);
    BOOST_CHECK_EQUAL(lifecycle.running_steps(), 0U);
}

SEASTAR_TEST_CASE(application_constructs_services_without_starting_them) {
    kwaque::broker::detail::application_state state;
    state.construct_services(false);

    BOOST_CHECK(state.services_constructed());
    BOOST_CHECK(!state.runtime_started());
    BOOST_REQUIRE(state.lifecycle() != nullptr);
    BOOST_CHECK_EQUAL(state.lifecycle()->running_steps(), 0U);

    co_await state.shutdown();
    co_await state.shutdown();
}

SEASTAR_TEST_CASE(broker_event_identity_uses_the_supplied_run_nonce) {
    using kwaque::broker::detail::production_event_identity;
    const auto first = production_event_identity(17);
    const auto second = production_event_identity(29);
    BOOST_REQUIRE(first.has_value());
    BOOST_REQUIRE(second.has_value());
    BOOST_CHECK_EQUAL(first->epoch.value(), 17U);
    BOOST_CHECK_EQUAL(second->epoch.value(), 29U);
    BOOST_CHECK(first->epoch != second->epoch);
    const auto invalid = production_event_identity(0);
    BOOST_REQUIRE(!invalid.has_value());
    BOOST_CHECK(invalid.error().code() == kwaque::errc::invalid_argument);
    co_return;
}
