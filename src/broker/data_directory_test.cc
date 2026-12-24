#include "src/broker/data_directory.h"

#include <seastar/core/abort_source.hh>
#include <seastar/core/coroutine.hh>
#include <seastar/testing/test_case.hh>

#include <boost/test/unit_test.hpp>
#include <sys/stat.h>

#include <chrono>
#include <filesystem>
#include <fstream>
#include <stdexcept>
#include <string>
#include <unistd.h>
#include <utility>
#include <vector>

namespace {

class temporary_directory final {
public:
    temporary_directory() {
        path_ = std::filesystem::temp_directory_path() /
            ("kwaque-data-test-" + std::to_string(::getpid()) + "-" +
             std::to_string(std::chrono::steady_clock::now()
                                .time_since_epoch()
                                .count()));
    }

    ~temporary_directory() {
        std::error_code ignored;
        std::filesystem::permissions(
          path_,
          std::filesystem::perms::owner_all,
          std::filesystem::perm_options::add,
          ignored);
        std::filesystem::remove_all(path_, ignored);
    }

    [[nodiscard]] const std::filesystem::path& path() const noexcept {
        return path_;
    }

private:
    std::filesystem::path path_;
};

using options = kwaque::broker::data_directory_options;
constexpr options existing{.require_mount_marker = false, .create = false};
constexpr options making{.require_mount_marker = false, .create = true};

seastar::future<> prepare(
  std::filesystem::path path, options wanted, seastar::abort_source& abort) {
    std::vector<std::filesystem::path> made;
    co_await kwaque::broker::prepare_data_directory(
      std::move(path), wanted, abort, made);
}
seastar::future<>
prepare(std::filesystem::path path, options wanted = existing) {
    seastar::abort_source abort;
    co_await prepare(std::move(path), wanted, abort);
}

} // namespace

// A start creates no directory: a missing one is the configuration's to fix.
SEASTAR_TEST_CASE(data_directory_start_refuses_a_missing_path) {
    temporary_directory directory;
    const auto nested = directory.path() / "nested" / "data";
    std::string message;
    try {
        co_await prepare(nested);
    } catch (const kwaque::broker::data_directory_refused& refused) {
        message = refused.what();
    }
    BOOST_CHECK(message.starts_with("data directory is missing"));
    BOOST_CHECK(message.find("--initialize-store") != std::string::npos);
    BOOST_CHECK(!std::filesystem::exists(directory.path()));
}

SEASTAR_TEST_CASE(
  data_directory_initialization_creates_missing_path_and_leaves_no_probe) {
    temporary_directory directory;
    const auto nested = directory.path() / "nested" / "data";

    seastar::abort_source abort;
    std::vector<std::filesystem::path> made;
    co_await kwaque::broker::prepare_data_directory(
      nested, making, abort, made);

    BOOST_REQUIRE(std::filesystem::is_directory(nested));
    BOOST_CHECK(std::filesystem::is_empty(nested));
    // Each one it made is told, outermost first, for a run that is refused
    // later to remove.
    BOOST_CHECK(
      made
      == (std::vector<std::filesystem::path>{
        directory.path(), nested.parent_path(), nested}));
}

// The probe has one fixed name: one a crash left is replaced and removed,
// never accumulated.
SEASTAR_TEST_CASE(data_directory_replaces_a_leftover_probe) {
    temporary_directory directory;
    std::filesystem::create_directories(directory.path());
    const auto probe = directory.path()
                       / std::string{kwaque::broker::data_directory_probe_name};
    std::ofstream(probe) << "left by a crash";
    co_await prepare(directory.path());
    BOOST_CHECK(std::filesystem::is_empty(directory.path()));
}

SEASTAR_TEST_CASE(data_directory_accepts_writable_existing_path) {
    temporary_directory directory;
    std::filesystem::create_directories(directory.path());
    co_await prepare(directory.path());
    BOOST_CHECK(std::filesystem::is_directory(directory.path()));
}

SEASTAR_TEST_CASE(data_directory_rejects_read_only_path) {
    if (::geteuid() == 0) {
        // A privileged process can write a 0555 directory.
        co_return;
    }
    temporary_directory directory;
    std::filesystem::create_directories(directory.path());
    ::chmod(directory.path().c_str(), 0555);

    std::string message;
    try {
        co_await prepare(directory.path());
    } catch (const kwaque::broker::data_directory_refused& error) {
        message = error.what();
    }
    BOOST_CHECK(message.starts_with("data directory is not writable"));
    BOOST_CHECK(std::filesystem::is_empty(directory.path()));
}

// An initialization that cannot make the data directory under a parent it
// may not write is refused as a start's root would be, what no restart
// changes, and leaves no part it made.
SEASTAR_TEST_CASE(data_directory_initialization_refused_by_its_parent) {
    if (::geteuid() == 0) {
        // A privileged process writes a 0555 directory.
        co_return;
    }
    temporary_directory directory;
    std::filesystem::create_directories(directory.path());
    BOOST_REQUIRE_EQUAL(::chmod(directory.path().c_str(), 0555), 0);
    const auto nested = directory.path() / "nested" / "data";
    seastar::abort_source abort;
    std::vector<std::filesystem::path> made;
    std::string message;
    try {
        co_await kwaque::broker::prepare_data_directory(
          nested, making, abort, made);
    } catch (const kwaque::broker::data_directory_refused& refused) {
        message = refused.what();
    }
    BOOST_CHECK_MESSAGE(
      message.starts_with(
        "data directory cannot be made: " + nested.string() + " ("),
      message);
    BOOST_CHECK(made.empty());
    BOOST_CHECK(!std::filesystem::exists(directory.path() / "nested"));
}

SEASTAR_TEST_CASE(data_directory_creates_an_owner_only_directory) {
    temporary_directory directory;
    const auto created = directory.path() / "nested";
    co_await prepare(created, making);
    const auto permissions = std::filesystem::status(created).permissions();
    BOOST_CHECK(
      (permissions & std::filesystem::perms::all)
      == std::filesystem::perms::owner_all);
}

SEASTAR_TEST_CASE(data_directory_abort_before_start_creates_nothing) {
    temporary_directory directory;
    seastar::abort_source abort;
    abort.request_abort();
    bool canceled = false;
    try {
        co_await prepare(directory.path(), existing, abort);
    } catch (const seastar::abort_requested_exception&) {
        canceled = true;
    }
    BOOST_CHECK(canceled);
    BOOST_CHECK(!std::filesystem::exists(directory.path()));
}

SEASTAR_TEST_CASE(data_directory_abort_during_io_precedes_probe_validation) {
    temporary_directory directory;
    std::filesystem::create_directories(directory.path());
    BOOST_REQUIRE_EQUAL(::chmod(directory.path().c_str(), 0555), 0);
    seastar::abort_source abort;
    auto preparing = prepare(directory.path(), existing, abort);
    // Native work is pending: the next step must observe the stop.
    BOOST_REQUIRE(!preparing.available());
    abort.request_abort();
    bool canceled = false;
    try {
        co_await std::move(preparing);
    } catch (const seastar::abort_requested_exception&) {
        canceled = true;
    }
    BOOST_CHECK(canceled);
    BOOST_CHECK(std::filesystem::is_empty(directory.path()));
}

SEASTAR_TEST_CASE(data_directory_mount_marker_is_optional_and_never_created) {
    temporary_directory directory;
    co_await prepare(directory.path(), making);
    BOOST_CHECK(
      !std::filesystem::exists(directory.path() / ".kwaque_data_dir"));
}

SEASTAR_TEST_CASE(data_directory_missing_mount_marker_precedes_mutation) {
    temporary_directory directory;
    bool rejected = false;
    try {
        co_await prepare(
          directory.path(), {.require_mount_marker = true, .create = true});
    } catch (const kwaque::broker::data_directory_refused&) {
        rejected = true;
    }
    BOOST_CHECK(rejected);
    BOOST_CHECK(!std::filesystem::exists(directory.path()));
}

SEASTAR_TEST_CASE(data_directory_accepts_preexisting_mount_marker) {
    temporary_directory directory;
    std::filesystem::create_directories(directory.path());
    const auto marker = directory.path() / ".kwaque_data_dir";
    std::ofstream(marker).close();
    co_await prepare(
      directory.path(), {.require_mount_marker = true, .create = false});
    BOOST_CHECK(std::filesystem::exists(marker));
    BOOST_CHECK_EQUAL(std::filesystem::file_size(marker), 0U);
}
