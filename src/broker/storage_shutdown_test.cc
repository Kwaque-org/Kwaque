#include "src/admin/admin_server_test_support.h"
#include "src/base/units.h"
#include "src/broker/application_internal.h"
#include "src/broker/application_test_support.h"
#include "src/broker/damage_marker.h"
#include "src/broker/log_capture_test_support.h"
#include "src/broker/notify_socket_test_support.h"
#include "src/broker/startup_policy.h"
#include "src/metadata/apply.h"
#include "src/metadata/commands.h"
#include "src/metadata/group_machine.h"
#include "src/raft/journal_types.h"
#include "src/runtime/cross_shard.h"
#include "src/runtime/production/environment.h"
#include "src/runtime/testing/test_directory.h"
#include "src/storage/device_placement.h"
#include "src/storage/local_engine.h"
#include "src/storage/local_paths.h"
#include "src/storage/tests/completion_contract.h"

#include <seastar/core/coroutine.hh>
#include <seastar/core/seastar.hh>
#include <seastar/core/sleep.hh>
#include <seastar/core/smp.hh>
#include <seastar/testing/test_case.hh>
#include <seastar/util/later.hh>
#include <seastar/util/tmp_file.hh>

#include <boost/test/unit_test.hpp>
#include <sys/stat.h>

#include <array>
#include <atomic>
#include <cerrno>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <exception>
#include <fcntl.h>
#include <filesystem>
#include <fstream>
#include <ios>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <system_error>
#include <type_traits>
#include <unistd.h>
#include <utility>
#include <vector>

namespace {
using namespace kwaque;
using app_type = broker::detail::application_state;
using access = broker::detail::application_test_access;
using backend = runtime::production::environment;
using consumer = storage::testing::completion_contract<backend>;
using storage::testing::direct_driver;
using storage::testing::require;
using storage::testing::take;

thread_local std::unique_ptr<consumer> current_storage;
thread_local std::optional<seastar::tmp_dir> current_directory;
thread_local bool directory_created = false;
thread_local bool storage_started = false;

// A consumer of the environments' completion work beside the broker's
// storage, started once the broker is.
seastar::future<> start_storage(backend& environment) {
    current_directory.emplace();
    co_await current_directory->create(
      runtime::testing::test_directory_template());
    directory_created = true;
    current_storage = std::make_unique<consumer>(
      environment,
      take(
        runtime::file_path::make(
          (current_directory->get_path() / "accepted").string())));
    co_await current_storage->start(
      environment, direct_driver{}, std::optional<std::size_t>{});
    storage_started = true;
}

seastar::future<> stop_storage(backend& environment) {
    std::exception_ptr first;
    if (current_storage) {
        try {
            require(
              environment.abort_requested(),
              "broker cleanup preceded runtime abort");
            if (storage_started)
                current_storage->check_early_abort(environment);
        } catch (...) {
            first = std::current_exception();
        }
        try {
            take(co_await current_storage->stop());
            current_storage->check_stopped(storage_started);
            if (storage_started)
                co_await current_storage->verify_contents(direct_driver{});
        } catch (...) {
            if (!first) first = std::current_exception();
        }
        current_storage.reset();
    }
    storage_started = false;
    if (directory_created) {
        try {
            co_await current_directory->remove();
        } catch (...) {
            if (!first) first = std::current_exception();
        }
    }
    current_directory.reset();
    directory_created = false;
    if (first) std::rethrow_exception(first);
}

// The admin listener on a loopback address no other test process uses.
void lease_admin(config::bootstrap_config& config) {
    const auto endpoint = admin::detail::lease_loopback_endpoint();
    config.admin_address = endpoint.address;
    config.admin_port = endpoint.port;
}

// A broker whose data directory is its one storage device, on a store an
// initialization made, so its start runs the real storage step.
config::bootstrap_config stored(const std::filesystem::path& root) {
    config::bootstrap_config config;
    config.data_directory = root / "data";
    std::filesystem::create_directories(config.data_directory);
    lease_admin(config);
    config.developer_mode = true;
    config.diagnostic_memory_per_shard_bytes = 256_MiB;
    config.storage.devices = {
      {.path = config.data_directory, .role = config::device_role::all}};
    config.storage.wal_file_bytes = 16_MiB;
    config.metadata.journal_file_bytes = 5_MiB;
    config.metadata.journal_retained_files = 4;
    return config;
}
seastar::future<> initialize(const config::bootstrap_config& config) {
    app_type made;
    access::configure(made, config);
    access::select_mode(made, broker::detail::operator_mode{});
    made.construct_services(false);
    std::exception_ptr failure;
    try {
        co_await made.start_services();
    } catch (...) {
        failure = std::current_exception();
    }
    co_await made.shutdown();
    if (failure) std::rethrow_exception(failure);
}

// Whether every shard's engine started and is ready.
seastar::future<bool> storage_ready(app_type& app) {
    const auto* shared = access::storage_setup(app);
    if (shared == nullptr) co_return false;
    for (unsigned shard = 0; shard != seastar::this_smp_shard_count();
         ++shard) {
        const bool ready = co_await seastar::smp::submit_to(
          shard, [shared, shard] {
              auto* stage = shared->stages[shard];
              return stage != nullptr && stage->engine() != nullptr
                     && stage->engine()->state()
                          == storage::engine_state::ready;
          });
        if (!ready) co_return false;
    }
    co_return true;
}

seastar::future<> exercise() {
    seastar::tmp_dir root;
    co_await root.create(runtime::testing::test_directory_template());
    const auto config = stored(root.get_path());
    co_await initialize(config);
    app_type app;
    access::configure(app, config);
    app.construct_services(false);
    std::exception_ptr first;
    try {
        co_await app.start_services();
        // Every shard's engine started in the start's storage step.
        BOOST_CHECK(co_await storage_ready(app));
        co_await access::start_dependent_service(
          app,
          [&app] { return access::on_environments(app, start_storage); },
          [&app] { return access::on_environments(app, stop_storage); });
    } catch (...) {
        first = std::current_exception();
    }
    try {
        co_await app.shutdown();
    } catch (...) {
        if (!first) first = std::current_exception();
    }
    BOOST_CHECK(access::services_released(app));
    co_await root.remove();
    if (first) std::rethrow_exception(first);
}
} // namespace

SEASTAR_TEST_CASE(
  broker_storage_completion_drains_under_early_abort_and_pressure) {
    co_await exercise();
}

namespace {
// Whether every shard's append owner refuses an admission as closed.
seastar::future<bool> admission_closed_everywhere(app_type& app) {
    const auto* setup = access::storage_setup(app);
    if (setup == nullptr) co_return false;
    for (unsigned shard = 0; shard < seastar::this_smp_shard_count(); ++shard) {
        const bool closed = co_await seastar::smp::submit_to(
          shard, [setup]() -> seastar::future<bool> {
              auto* stage = setup->stages[seastar::this_shard_id()];
              auto* append = stage ? stage->engine()->append() : nullptr;
              if (append == nullptr) co_return false;
              seastar::abort_source abort;
              const auto units = co_await append->admit(byte_count{1}, abort);
              co_return !units && units.error().code() == errc::closed;
          });
        if (!closed) co_return false;
    }
    co_return true;
}
} // namespace

namespace {
std::atomic<std::uint64_t> events_told{0};
seastar::future<> count_events(backend& here) {
    events_told += here.event_sink().last_sequence();
    return seastar::make_ready_future<>();
}
} // namespace

// What a shard's metadata decided is one event of that shard.
SEASTAR_TEST_CASE(broker_tells_of_decisions_where_they_are_made) {
    seastar::tmp_dir root;
    co_await root.create(runtime::testing::test_directory_template());
    std::exception_ptr failure;
    try {
        const auto config = stored(root.get_path());
        co_await initialize(config);
        app_type app;
        access::configure(app, config);
        app.construct_services(false);
        co_await app.start_services();
        BOOST_REQUIRE(co_await storage_ready(app));
        const auto* setup = access::storage_setup(app);
        BOOST_REQUIRE(setup != nullptr && setup->decisions && setup->commands);
        BOOST_CHECK(
          setup->producer_expiration
          == runtime::duration_of(std::chrono::hours{24}));
        co_await access::on_environments(app, count_events);
        const auto before = events_told.exchange(0);
        co_await seastar::smp::invoke_on_all([setup] {
            setup->decisions(
              {},
              {.kind = metadata::command_kind::expire_producers,
               .reason = metadata::decision_reason::idle,
               .range = {},
               .items = 3,
               .bytes = {},
               .from = {},
               .to = {}});
            // And of a command.
            const metadata::command what{
              .id = {}, .proposed_at = {}, .wall_at = {}, .body = {}};
            setup->commands(
              {.group = {raft::group_kind::vnode, 0},
               .at = raft::log_index{1},
               .what = what,
               .answer = {},
               .topic = {},
               .name = {}});
        });
        co_await access::on_environments(app, count_events);
        BOOST_CHECK_GE(
          events_told.exchange(0),
          before + 2 * seastar::this_smp_shard_count());
        co_await app.shutdown();
    } catch (...) {
        failure = std::current_exception();
    }
    co_await root.remove();
    if (failure) std::rethrow_exception(failure);
}

// The stop's early notification closes admission on every shard before any
// step runs: with readiness held, no step can begin, and every shard's append
// owner already refuses.
SEASTAR_TEST_CASE(broker_early_notification_closes_admission_first) {
    seastar::tmp_dir root;
    co_await root.create(runtime::testing::test_directory_template());
    std::exception_ptr failure;
    try {
        const auto config = stored(root.get_path());
        co_await initialize(config);
        app_type app;
        access::configure(app, config);
        app.construct_services(false);
        co_await app.start_services();
        BOOST_REQUIRE(co_await storage_ready(app));
        BOOST_REQUIRE(!co_await admission_closed_everywhere(app));
        seastar::promise<> entered;
        seastar::promise<> release;
        auto stopping = access::shutdown_with_readiness(
          app, [&entered, &release]() -> seastar::future<> {
              entered.set_value();
              co_await release.get_future();
          });
        co_await entered.get_future();
        bool closed = false;
        for (int waited = 0; waited != 2000 && !closed; ++waited) {
            closed = co_await admission_closed_everywhere(app);
            if (!closed) co_await seastar::sleep(std::chrono::milliseconds{1});
        }
        BOOST_CHECK(closed);
        // No step ran: the storage step's owners are still there.
        BOOST_CHECK(access::storage_setup(app) != nullptr);
        release.set_value();
        co_await std::move(stopping);
        BOOST_CHECK(access::services_released(app));
    } catch (...) {
        failure = std::current_exception();
    }
    co_await root.remove();
    if (failure) std::rethrow_exception(failure);
}

// A stop step that fails on one shard keeps the first failure and every
// later step still runs: the engines stop, the store's locks are released,
// the environments stop. The stop raises it, so the process exits 1 (the
// crash limiter's side: application_failed_stop_records_no_clean_stop).
SEASTAR_TEST_CASE(broker_failed_stop_step_runs_the_rest) {
    seastar::tmp_dir root;
    co_await root.create(runtime::testing::test_directory_template());
    std::exception_ptr failure;
    try {
        const auto config = stored(root.get_path());
        co_await initialize(config);
        app_type app;
        access::configure(app, config);
        app.construct_services(false);
        co_await app.start_services();
        BOOST_REQUIRE(co_await storage_ready(app));
        co_await access::add_cleanup(app, [&app] {
            return access::on_environments(
              app, [](backend&) -> seastar::future<> {
                  if (
                    seastar::this_shard_id() + 1
                    == seastar::this_smp_shard_count())
                      throw std::runtime_error("injected stop failure");
                  co_return;
              });
        });
        bool raised = false;
        try {
            co_await app.shutdown();
        } catch (const std::runtime_error& error) {
            raised = std::string_view{error.what()} == "injected stop failure";
        }
        BOOST_CHECK(raised);
        BOOST_CHECK(access::shutdown_failed(app));
        BOOST_CHECK(access::services_released(app));
        BOOST_CHECK(access::storage_setup(app) == nullptr);
    } catch (...) {
        failure = std::current_exception();
    }
    co_await root.remove();
    if (failure) std::rethrow_exception(failure);
}

// Stop requests and another stop while a step of the stop runs change
// nothing: the stop goes on through every step and ends cleanly.
SEASTAR_TEST_CASE(broker_stop_requests_during_a_step_change_nothing) {
    seastar::tmp_dir root;
    co_await root.create(runtime::testing::test_directory_template());
    std::exception_ptr failure;
    try {
        const auto config = stored(root.get_path());
        co_await initialize(config);
        app_type app;
        access::configure(app, config);
        app.construct_services(false);
        co_await app.start_services();
        BOOST_REQUIRE(co_await storage_ready(app));
        std::optional<seastar::future<>> again;
        co_await access::add_cleanup(app, [&app, &again] {
            access::request_stop(app);
            access::request_stop(app);
            again.emplace(app.shutdown());
            return seastar::make_ready_future<>();
        });
        co_await app.shutdown();
        BOOST_REQUIRE(again.has_value());
        co_await std::move(*again);
        BOOST_CHECK(!access::shutdown_failed(app));
        BOOST_CHECK(access::services_released(app));
    } catch (...) {
        failure = std::current_exception();
    }
    co_await root.remove();
    if (failure) std::rethrow_exception(failure);
}

namespace {

// A broker of three storage devices: its data directory, which holds the
// control record and data, and two data devices beside it.
config::bootstrap_config stored_on_three(const std::filesystem::path& root) {
    auto config = stored(root);
    for (const auto* name : {"first", "second"}) {
        std::filesystem::create_directories(root / name);
        config.storage.devices.push_back(
          {.path = root / name, .role = config::device_role::data});
    }
    return config;
}

// Runs `body` on a store of its own, made for `configured`.
template<typename Configured, typename Body>
seastar::future<> on_a_store(Configured configured, Body body) {
    seastar::tmp_dir root;
    co_await root.create(runtime::testing::test_directory_template());
    std::exception_ptr failure;
    try {
        const config::bootstrap_config config = configured(root.get_path());
        co_await initialize(config);
        co_await body(config);
    } catch (...) {
        failure = std::current_exception();
    }
    co_await root.remove();
    if (failure) std::rethrow_exception(failure);
}

// One start of `config`, which fails or is stopped as `start` makes it, and the
// broker stopped again. What the start threw. `opened` is false for a start
// that ends in the store's step, which keeps no lock file it made.
template<typename Start>
seastar::future<std::exception_ptr>
started(config::bootstrap_config config, Start start, bool opened = true) {
    app_type app;
    lease_admin(config);
    const auto devices = config.storage.devices;
    // The devices whose lock file an earlier start left.
    std::vector<bool> left;
    left.reserve(devices.size());
    for (const auto& device : devices)
        left.push_back(std::filesystem::exists(device.path / "kwaque.pid"));
    access::configure(app, std::move(config));
    app.construct_services(false);
    std::exception_ptr ended;
    try {
        co_await start(app);
    } catch (...) {
        ended = std::current_exception();
    }
    co_await app.shutdown();
    BOOST_CHECK(access::services_released(app));
    for (std::size_t i = 0; i != devices.size(); ++i) {
        BOOST_CHECK(!std::filesystem::exists(
          devices[i].path / storage::local_deployment_probe_name));
        // A lock file stays once the store was opened, for a start with no
        // room to make it again, and one an earlier start left stays whatever
        // this start's end, the data directory's (device 0's) as each
        // device's; one that stays is released.
        const auto file = devices[i].path / "kwaque.pid";
        BOOST_CHECK_MESSAGE(
          std::filesystem::exists(file) == (opened || left[i]),
          "device " << i << "'s lock file was not where the start leaves it");
        if (std::filesystem::exists(file))
            BOOST_CHECK_MESSAGE(
              broker::detail::released_lock_file(file),
              "device " << i << "'s lock file is still locked");
    }
    co_return ended;
}
seastar::future<> serves(app_type& app) {
    co_await app.start_services();
    BOOST_CHECK(co_await storage_ready(app));
}

// Every shard's system calls held behind one that opens a FIFO nobody writes,
// from hold() until release().
class held_system_calls final {
public:
    explicit held_system_calls(const std::filesystem::path& beside)
      : fifo_((beside / "held").string()) {
        BOOST_REQUIRE_EQUAL(::mkfifo(fifo_.c_str(), 0600), 0);
    }
    void hold() {
        for (const auto shard : seastar::this_smp_all_shards())
            hold_on(shard);
    }
    // Only `shard`'s.
    void hold_on(seastar::shard_id shard) {
        opening_.push_back(seastar::smp::submit_to(shard, [path = fifo_] {
            return seastar::open_file_dma(path, seastar::open_flags::ro)
              .then_wrapped([](auto opened) { opened.ignore_ready_future(); });
        }));
    }
    // A writer lets every shard's open return. None opens before a reader is
    // inside open(2) (ENXIO), so it is tried again until one is, as the fatal
    // action's probe releases its marker; it stays open until every shard's
    // open returned, so a reader that comes later finds it.
    seastar::future<> release() {
        int writer = -1;
        while (
          (writer = ::open(fifo_.c_str(), O_WRONLY | O_NONBLOCK | O_CLOEXEC))
          < 0) {
            BOOST_REQUIRE_EQUAL(errno, ENXIO);
            co_await seastar::sleep(std::chrono::milliseconds{1});
        }
        for (auto& each : opening_)
            co_await std::move(each);
        opening_.clear();
        ::close(writer);
    }

private:
    std::string fifo_;
    std::vector<seastar::future<>> opening_;
};

// Shard `shard`'s directory on the device at `root`.
std::filesystem::path
shard_directory(const std::filesystem::path& root, unsigned shard) {
    std::array<char, 9> name{};
    std::snprintf(name.data(), name.size(), "%08x", shard);
    return root / "shards" / name.data();
}
void write_file(const std::filesystem::path& path, std::string_view bytes) {
    std::ofstream{path, std::ios::binary} << bytes;
    BOOST_REQUIRE(std::filesystem::exists(path));
}
// What a refused start threw: a configuration error that says `what` of the
// device at `root`.
void refused_for(
  const std::exception_ptr& ended,
  const std::filesystem::path& root,
  std::string_view what) {
    BOOST_REQUIRE(ended);
    try {
        std::rethrow_exception(ended);
    } catch (const broker::detail::configuration_error& error) {
        const std::string_view said{error.what()};
        BOOST_CHECK_MESSAGE(
          said.find(root.native() + ": " + std::string{what})
            != std::string_view::npos,
          said);
    } catch (...) {
        BOOST_FAIL("the start ended for something else than its store");
    }
}

// The files a first start writes its WAL in, over every shard of `root`.
std::size_t wal_files(const std::filesystem::path& root) {
    std::size_t found = 0;
    for (const auto& entry :
         std::filesystem::recursive_directory_iterator{root / "shards"})
        found += entry.path().extension() == ".wal" ? 1U : 0U;
    return found;
}

} // namespace

// A stop request at each step of a start with storage devices ends it as a stop
// and not a failure, with every owner closed: the judge, the store's locks and
// probe files, the engines, the sampler. The next start serves.
SEASTAR_TEST_CASE(broker_storage_start_stopped_at_each_step) {
    co_await on_a_store(
      stored_on_three,
      [](const config::bootstrap_config& config) -> seastar::future<> {
          for (std::size_t point = 0; point < access::start_boundary_count;
               ++point) {
              const auto ended = co_await started(
                config, [point](app_type& app) {
                    return access::stop_at_start_boundary(app, point);
                });
              BOOST_REQUIRE(ended);
              BOOST_CHECK_THROW(
                std::rethrow_exception(ended),
                seastar::abort_requested_exception);
          }
          BOOST_CHECK(!co_await started(config, serves));
      });
}

// A data device whose root cannot be read leaves the broker to serve on the
// others: every shard's engine is told of it, and the next start tries it
// again.
SEASTAR_TEST_CASE(broker_start_goes_on_without_a_failed_data_device) {
    co_await on_a_store(
      stored_on_three,
      [](const config::bootstrap_config& config) -> seastar::future<> {
          const auto without = [](app_type& app) -> seastar::future<> {
              co_await access::start_with(app, [&app](std::size_t point) {
                  if (point == access::store_boundary)
                      access::fail_device_root(app, 1, std::errc::io_error);
              });
              BOOST_CHECK(co_await storage_ready(app));
              const auto& opened = access::store_devices(app);
              BOOST_REQUIRE_EQUAL(opened.size(), 2U);
              BOOST_CHECK_EQUAL(opened[0].configured, 0U);
              BOOST_CHECK_EQUAL(opened[1].configured, 2U);
              const auto& unread = access::store_unread(app);
              BOOST_REQUIRE_EQUAL(unread.size(), 1U);
              BOOST_CHECK_EQUAL(unread[0].index, 1U);
              BOOST_CHECK(!unread[0].device);
              // What is still held there ends nothing.
              const auto& stamps = access::stall_stamps(app);
              BOOST_CHECK(stamps.aside(1));
              BOOST_CHECK(!stamps.aside(0) && !stamps.aside(2));
              BOOST_CHECK(
                storage::device_verdict_of(unread[0].why).cause
                == storage::device_failure::io_error);
              const auto* setup = access::storage_setup(app);
              BOOST_REQUIRE(setup != nullptr);
              BOOST_CHECK_EQUAL(setup->unread.size(), 1U);
              BOOST_CHECK_EQUAL(setup->configured[1], 2U);
          };
          BOOST_CHECK(!co_await started(config, without));
          BOOST_CHECK(
            !co_await started(config, [](app_type& app) -> seastar::future<> {
                co_await serves(app);
                BOOST_CHECK_EQUAL(access::store_devices(app).size(), 3U);
                BOOST_CHECK(access::store_unread(app).empty());
            }));
      });
}

// Each shard walks its own directory on every device at the store step, all
// at once: what shard 1's directories hold is found by shard 1's walk and
// judged as one walk of the store judged it. A name no store holds refuses the
// start, which removes nothing; once the store is accepted, the temporaries
// shard 1's walk kept are removed before anything is published.
SEASTAR_TEST_CASE(broker_store_step_walks_each_shards_own_directory) {
    BOOST_REQUIRE_GE(seastar::this_smp_shard_count(), 2U);
    std::optional<broker::testing::log_capture> logged;
    co_await on_a_store(
      stored_on_three,
      [&](const config::bootstrap_config& config) -> seastar::future<> {
          const auto& devices = config.storage.devices;
          const auto decision
            = shard_directory(devices[0].path, 1) / "decisions"
              / "0000000000000001.meta.tmp-0000000000000001-00";
          const auto creation = shard_directory(devices[1].path, 1) / "segments"
                                / "ab"
                                / "ab000000000000000000000000000001-"
                                  "0000000000000001";
          const auto descriptor = creation
                                  / "descriptor.tmp-0000000000000001-00";
          const auto unknown = shard_directory(devices[2].path, 1) / "segments"
                               / "zz";
          write_file(decision, "an interrupted decision");
          std::filesystem::create_directories(creation);
          write_file(descriptor, "an interrupted creation");
          std::filesystem::create_directory(unknown);
          refused_for(
            co_await started(config, serves, false),
            devices[2].path,
            "it holds a name or format this build does not know");
          BOOST_CHECK(std::filesystem::exists(decision));
          BOOST_CHECK(std::filesystem::exists(descriptor));
          std::filesystem::remove(unknown);
          logged.emplace();
          BOOST_CHECK(!co_await started(config, serves));
          BOOST_CHECK(!std::filesystem::exists(decision));
          BOOST_CHECK(!std::filesystem::exists(descriptor));
          // The interrupted creation's directory is retained.
          BOOST_CHECK(std::filesystem::exists(creation));
      });
    BOOST_REQUIRE(logged);
    BOOST_CHECK_EQUAL(
      logged->count("store opened temporaries_removed=2 temporaries_left=0"),
      1U);
}

// A failure one shard's walk meets is its device's: a data device whose
// directory of shard 1 cannot be read is set aside, every walk is joined, and
// the broker serves on the others. Where shards' walks fail on one device, the
// lowest shard's failure is the one kept: a name no store holds in shard 0's
// directory refuses the start.
SEASTAR_TEST_CASE(broker_store_step_keeps_the_lowest_shards_failure) {
    BOOST_REQUIRE_GE(seastar::this_smp_shard_count(), 2U);
    if (::geteuid() == 0) {
        BOOST_TEST_MESSAGE("root reads every directory; nothing to refuse");
        co_return;
    }
    co_await on_a_store(
      stored_on_three,
      [](const config::bootstrap_config& config) -> seastar::future<> {
          const auto& devices = config.storage.devices;
          const auto denied = shard_directory(devices[1].path, 1) / "segments";
          const auto unknown = shard_directory(devices[1].path, 0) / "segments"
                               / "zz";
          std::filesystem::permissions(denied, std::filesystem::perms::none);
          std::exception_ptr failure;
          try {
              const auto without = [](app_type& app) -> seastar::future<> {
                  co_await serves(app);
                  const auto& opened = access::store_devices(app);
                  BOOST_REQUIRE_EQUAL(opened.size(), 2U);
                  BOOST_CHECK_EQUAL(opened[0].configured, 0U);
                  BOOST_CHECK_EQUAL(opened[1].configured, 2U);
                  const auto& unread = access::store_unread(app);
                  BOOST_REQUIRE_EQUAL(unread.size(), 1U);
                  BOOST_CHECK_EQUAL(unread[0].index, 1U);
                  BOOST_CHECK(
                    storage::device_verdict_of(unread[0].why).cause
                    == storage::device_failure::permission);
              };
              BOOST_CHECK(!co_await started(config, without));
              std::filesystem::create_directory(unknown);
              refused_for(
                co_await started(config, serves, false),
                devices[1].path,
                "it holds a name or format this build does not know");
          } catch (...) {
              failure = std::current_exception();
          }
          std::filesystem::permissions(
            denied, std::filesystem::perms::owner_all);
          std::filesystem::remove(unknown);
          if (failure) std::rethrow_exception(failure);
          BOOST_CHECK(
            !co_await started(config, [](app_type& app) -> seastar::future<> {
                co_await serves(app);
                BOOST_CHECK_EQUAL(access::store_devices(app).size(), 3U);
            }));
      });
}

// A stop request while another shard walks its directories reaches that
// shard's walk, which ends at its next step: the store step ends as a stop and
// the store is not opened. Shard 1's system calls wait behind one that opens
// a FIFO nobody writes, from the store's step until after the request.
SEASTAR_TEST_CASE(broker_store_step_stop_reaches_every_shards_walk) {
    BOOST_REQUIRE_GE(seastar::this_smp_shard_count(), 2U);
    std::optional<broker::testing::log_capture> logged;
    co_await on_a_store(
      stored_on_three,
      [&](const config::bootstrap_config& config) -> seastar::future<> {
          held_system_calls calls{config.data_directory.parent_path()};
          const auto stopping = [&](app_type& app) -> seastar::future<> {
              std::optional<seastar::future<>> stop;
              auto starting = access::start_with(app, [&](std::size_t point) {
                  if (point != access::store_boundary) return;
                  logged.emplace();
                  calls.hold_on(1);
                  stop.emplace(
                    seastar::sleep(std::chrono::seconds{1})
                      .then([&app] {
                          access::request_stop(app);
                          return seastar::sleep(std::chrono::milliseconds{100});
                      })
                      .then([&calls] { return calls.release(); }));
              });
              std::exception_ptr ended;
              try {
                  co_await std::move(starting);
              } catch (...) {
                  ended = std::current_exception();
              }
              if (stop) co_await std::move(*stop);
              if (ended) std::rethrow_exception(ended);
          };
          const auto ended = co_await started(config, stopping, false);
          BOOST_REQUIRE(ended);
          BOOST_CHECK_THROW(
            std::rethrow_exception(ended), seastar::abort_requested_exception);
      });
    BOOST_REQUIRE(logged);
    BOOST_CHECK_EQUAL(logged->count("store opened"), 0U);
}

// A start refused in the store's step removes only the lock files it made: a
// first start, over devices that hold no store, leaves none; once a store was
// opened there, a start refused for what the store holds leaves each one, the
// data directory's among them, where the opening start left it (started()
// checks each device's file).
SEASTAR_TEST_CASE(broker_refused_start_removes_only_the_lock_files_it_made) {
    seastar::tmp_dir root;
    co_await root.create(runtime::testing::test_directory_template());
    std::exception_ptr failure;
    try {
        const auto config = stored_on_three(root.get_path());
        const auto& devices = config.storage.devices;
        const auto first = co_await started(config, serves, false);
        BOOST_REQUIRE(first);
        try {
            std::rethrow_exception(first);
        } catch (const broker::detail::configuration_error& error) {
            BOOST_CHECK_MESSAGE(
              std::string_view{error.what()}.find("holds no store")
                != std::string_view::npos,
              error.what());
        } catch (...) {
            BOOST_FAIL("a start over no store ended for something else");
        }
        co_await initialize(config);
        for (std::size_t i = 0; i != devices.size(); ++i)
            BOOST_REQUIRE(
              std::filesystem::exists(devices[i].path / "kwaque.pid"));
        const auto unknown = shard_directory(devices[1].path, 0) / "segments"
                             / "zz";
        std::filesystem::create_directory(unknown);
        refused_for(
          co_await started(config, serves, false),
          devices[1].path,
          "it holds a name or format this build does not know");
        std::filesystem::remove(unknown);
        BOOST_CHECK(!co_await started(config, serves));
    } catch (...) {
        failure = std::current_exception();
    }
    co_await root.remove();
    if (failure) std::rethrow_exception(failure);
}

// The broker's own forwarding: a stop request while every shard's start is held
// at its first access to the store reaches each shard before any goes on, and
// each then ends at its next step. Every shard's system calls wait behind one
// that opens a FIFO nobody writes.
SEASTAR_TEST_CASE(broker_stop_reaches_every_shards_held_start) {
    BOOST_REQUIRE_GE(seastar::this_smp_shard_count(), 2U);
    co_await on_a_store(
      stored, [](const config::bootstrap_config& config) -> seastar::future<> {
          held_system_calls calls{config.data_directory.parent_path()};
          const auto held = [&calls](app_type& app) -> seastar::future<> {
              auto starting = access::start_with(
                app, [&calls](std::size_t point) {
                    if (point == access::storage_boundary) calls.hold();
                });
              // Whether `holds` answers true of every shard's stage in time.
              const auto every = [&app](auto holds) -> seastar::future<bool> {
                  for (int waited = 0; waited != 5000; ++waited) {
                      std::size_t shards = 0;
                      if (const auto* setup = access::storage_setup(app))
                          for (const auto shard :
                               seastar::this_smp_all_shards())
                              shards += co_await seastar::smp::submit_to(
                                shard, [setup, shard, holds] {
                                    auto* stage = setup->stages[shard];
                                    return stage != nullptr && holds(*stage)
                                             ? std::size_t{1}
                                             : std::size_t{0};
                                });
                      if (shards == seastar::this_smp_shard_count())
                          co_return true;
                      co_await seastar::sleep(std::chrono::milliseconds{1});
                  }
                  co_return false;
              };
              const bool parked = co_await every([](auto& stage) {
                  return stage.engine() != nullptr
                         && stage.engine()->state()
                              == storage::engine_state::starting;
              });
              access::request_stop(app);
              access::request_stop(app);
              const bool reached = co_await every(
                [](const auto& stage) { return stage.stopping(); });
              const bool waited = !starting.available();
              co_await calls.release();
              std::exception_ptr ended;
              try {
                  co_await std::move(starting);
              } catch (...) {
                  ended = std::current_exception();
              }
              BOOST_CHECK(parked);
              BOOST_CHECK(reached);
              BOOST_CHECK(waited);
              if (ended) std::rethrow_exception(ended);
          };
          const auto ended = co_await started(config, held);
          BOOST_REQUIRE(ended);
          BOOST_CHECK_THROW(
            std::rethrow_exception(ended), seastar::abort_requested_exception);
          // No shard went on to make its WAL.
          BOOST_CHECK_EQUAL(wal_files(config.data_directory), 0U);
          BOOST_CHECK(!co_await started(config, serves));
          BOOST_CHECK_NE(wal_files(config.data_directory), 0U);
      });
}

// A shard's damaged journal ends every other shard's read at its next step,
// however long the device holds that: no journal is gone on from, every one is
// closed, and the store is marked.
SEASTAR_TEST_CASE(broker_damaged_journal_ends_a_held_read) {
    BOOST_REQUIRE_GE(seastar::this_smp_shard_count(), 2U);
    co_await on_a_store(
      stored, [](const config::bootstrap_config& config) -> seastar::future<> {
          BOOST_CHECK(!co_await started(config, serves));
          const auto journal = [&](unsigned shard) {
              return shard_directory(config.data_directory, shard) / "metadata"
                     / "journal-00";
          };
          const auto bytes = [](const std::filesystem::path& path) {
              std::string text(std::filesystem::file_size(path), '\0');
              std::ifstream file{path, std::ios::binary};
              file.read(text.data(), static_cast<std::streamsize>(text.size()));
              BOOST_REQUIRE(file);
              return text;
          };
          {
              std::fstream file{
                journal(0), std::ios::binary | std::ios::in | std::ios::out};
              file.seekp(4096 + 200);
              file.write("x", 1);
          }
          const auto kept = bytes(journal(1));
          held_system_calls calls{config.data_directory.parent_path()};
          std::optional<broker::testing::log_capture> logged;
          const auto held = [&](app_type& app) -> seastar::future<> {
              auto starting = access::start_with(app, [&](std::size_t point) {
                  if (point != access::journal_boundary) return;
                  logged.emplace();
                  calls.hold_on(1);
              });
              bool told = false;
              for (int waited = 0; waited != 5000 && !told; ++waited) {
                  told = logged
                         && logged->count("metadata start refused shard=0")
                              != 0;
                  if (!told)
                      co_await seastar::sleep(std::chrono::milliseconds{1});
              }
              const bool waits = !starting.available();
              co_await calls.release();
              std::exception_ptr ended;
              try {
                  co_await std::move(starting);
              } catch (...) {
                  ended = std::current_exception();
              }
              BOOST_CHECK(told);
              BOOST_CHECK(waits);
              if (ended) std::rethrow_exception(ended);
          };
          const auto ended = co_await started(config, held);
          BOOST_REQUIRE(ended);
          BOOST_CHECK_THROW(
            std::rethrow_exception(ended), broker::store_damaged);
          BOOST_REQUIRE(logged);
          BOOST_CHECK_EQUAL(logged->count("metadata_journal_start"), 0U);
          BOOST_CHECK_EQUAL(
            logged->count("metadata_journal_closed shard=1"), 1U);
          logged.reset();
          BOOST_CHECK(
            std::filesystem::exists(
              config.data_directory / broker::damage_marker_name));
          BOOST_CHECK(bytes(journal(1)) == kept);
      });
}

// A start whose work advanced extends its timeout at the service manager, by
// the operations every shard's file system completed: the store step's, here,
// while the engines' start is held for longer than a report's period, so a
// period whose work advanced comes before the start ends. The first extension
// names the step it was made in, the store step or a later one, however long
// each took.
SEASTAR_TEST_CASE(broker_start_extends_its_timeout_while_work_advances) {
    const auto name = "@kwaque-held-start-" + std::to_string(::getpid());
    const broker::testing::notify_socket manager{name};
    ::setenv("NOTIFY_SOCKET", name.c_str(), 1);
    std::optional<std::string> extended;
    co_await on_a_store(
      stored, [&](const config::bootstrap_config& config) -> seastar::future<> {
          held_system_calls calls{config.data_directory.parent_path()};
          const auto held = [&](app_type& app) -> seastar::future<> {
              auto starting = access::start_with(
                app, [&calls](std::size_t point) {
                    if (point == access::storage_boundary) calls.hold();
                });
              for (int waited = 0; waited != 6000 && !extended; ++waited) {
                  while (const auto state = manager.receive())
                      if (
                        !extended && state->starts_with("EXTEND_TIMEOUT_USEC="))
                          extended = *state;
                  if (!extended)
                      co_await seastar::sleep(std::chrono::milliseconds{10});
              }
              co_await calls.release();
              co_await std::move(starting);
          };
          BOOST_CHECK(!co_await started(config, held));
      });
    ::unsetenv("NOTIFY_SOCKET");
    BOOST_REQUIRE_MESSAGE(extended, "no extension came while the start ran");
    BOOST_CHECK_MESSAGE(
      extended->starts_with("EXTEND_TIMEOUT_USEC=30000000\nSTATUS=store: ")
        || extended->starts_with(
          "EXTEND_TIMEOUT_USEC=30000000\nSTATUS=storage: "),
      *extended);
    BOOST_CHECK(extended->ends_with(" file operations completed"));
}

// A stop asked for while a start fails ends it as a stop, and what it failed
// with is told: nothing after it would say it. Shard 1 fails here, its record
// on no device, held busy until the stop was asked for: every call of the step
// that makes the storage owners reaches shard 1 behind that, so the request
// comes before its refusal whatever the timing.
SEASTAR_TEST_CASE(broker_stop_does_not_hide_what_a_start_failed_with) {
    BOOST_REQUIRE_GE(seastar::this_smp_shard_count(), 2U);
    std::optional<broker::testing::log_capture> logged;
    std::atomic<bool> asked{false};
    co_await on_a_store(
      stored, [&](const config::bootstrap_config& config) -> seastar::future<> {
          const auto failing = [&](app_type& app) -> seastar::future<> {
              std::vector<seastar::future<bool>> beside;
              auto starting = access::start_with(app, [&](std::size_t point) {
                  if (point != access::journal_boundary) return;
                  logged.emplace();
                  access::hold_records_of(app, 1);
                  beside.push_back(seastar::smp::submit_to(1, [&asked] {
                      const auto until = std::chrono::steady_clock::now()
                                         + std::chrono::seconds{30};
                      while (!asked.load()) {
                          if (std::chrono::steady_clock::now() >= until)
                              return false;
                      }
                      return true;
                  }));
                  // Any later task runs after the step checked for a request,
                  // which it does before it first suspends.
                  beside.push_back(seastar::yield().then([&] {
                      access::request_stop(app);
                      asked.store(true);
                      return true;
                  }));
              });
              for (auto& each : beside) {
                  const bool held = co_await std::move(each);
                  BOOST_CHECK(held);
              }
              co_await std::move(starting);
          };
          const auto ended = co_await started(config, failing);
          BOOST_REQUIRE(ended);
          BOOST_CHECK_THROW(
            std::rethrow_exception(ended), seastar::abort_requested_exception);
      });
    BOOST_REQUIRE(logged);
    BOOST_CHECK_EQUAL(
      logged->count(
        "storage start failed before the stop: no configured device holds "
        "shard 1's control record"),
      1U);
}

// A start that fails at each of its steps, the storage step among them,
// releases every service it made in reverse: the engines, the store's locks
// and its probe files, the environments.
SEASTAR_TEST_CASE(
  broker_storage_partial_start_uses_registered_reverse_cleanup) {
    seastar::tmp_dir root;
    co_await root.create(runtime::testing::test_directory_template());
    std::exception_ptr failure;
    try {
        const auto config = stored(root.get_path());
        co_await initialize(config);
        for (std::size_t point = 0; point < access::start_boundary_count;
             ++point) {
            app_type app;
            auto again = config;
            lease_admin(again);
            access::configure(app, std::move(again));
            app.construct_services(false);
            bool injected = false;
            try {
                co_await access::fail_at_start_boundary(app, point);
            } catch (
              const broker::detail::application_start_checkpoint_failure&) {
                injected = true;
            }
            BOOST_CHECK(injected);
            BOOST_CHECK(access::services_released(app));
            BOOST_CHECK(!std::filesystem::exists(
              config.data_directory / storage::local_deployment_probe_name));
        }
    } catch (...) {
        failure = std::current_exception();
    }
    co_await root.remove();
    if (failure) std::rethrow_exception(failure);
}
