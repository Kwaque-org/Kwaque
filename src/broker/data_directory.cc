#include "src/broker/data_directory.h"

#include "src/broker/directory_sync.h"
#include "src/broker/start_verdict.h"
#include "src/runtime/file_error_internal.h"

#include <seastar/core/coroutine.hh>
#include <seastar/core/file.hh>
#include <seastar/core/seastar.hh>

#include <exception>
#include <stdexcept>
#include <string>
#include <system_error>
#include <utility>

namespace kwaque::broker {

namespace {

// What a storage device's root would answer for the same failure: refused, as
// what no restart changes, or the start's own failure.
[[noreturn]] void
refuse_as_root(const std::system_error& error, std::string text) {
    text += " (" + error.code().message() + ")";
    if (
      start_error_action(
        runtime::detail::map_file_operation_error(error.code()),
        start_call::root)
        .action
      == start_action::not_configured) {
        throw data_directory_refused(text);
    }
    throw std::runtime_error(text);
}

} // namespace

seastar::future<> prepare_data_directory(
  std::filesystem::path path,
  data_directory_options options,
  seastar::abort_source& abort,
  std::vector<std::filesystem::path>& made) {
    abort.check();
    const std::string directory = path.string();
    if (options.require_mount_marker) {
        const auto marker = (path / data_directory_marker_name).string();
        const bool exists = co_await seastar::file_exists(marker);
        abort.check();
        if (!exists) {
            throw data_directory_refused(
              "data directory mount marker is missing; verify the expected "
              "filesystem is mounted: "
              + marker);
        }
    }
    if (!co_await seastar::file_exists(directory)) {
        abort.check();
        if (!options.create) {
            throw data_directory_refused(
              "data directory is missing: " + directory
              + "; a start creates no directory: run kwaque "
                "--initialize-store");
        }
        // An existing directory keeps the permissions its operator chose.
        try {
            co_await make_directories(path, made);
        } catch (const std::system_error& error) {
            refuse_as_root(
              error, "data directory cannot be made: " + directory);
        }
    }
    abort.check();

    seastar::stat_data status;
    try {
        status = co_await seastar::file_stat(directory);
    } catch (const std::system_error& error) {
        refuse_as_root(error, "data directory cannot be read: " + directory);
    }
    abort.check();
    if (status.type != seastar::directory_entry_type::directory) {
        throw data_directory_refused(
          "data directory path is not a directory: " + directory);
    }
    // One fixed name, which a store root admits as the broker's: a probe a
    // crash left is truncated by the next one, never accumulated.
    const std::string probe = (path / data_directory_probe_name).string();

    // Creating a file is the writability test: permission bits alone do not
    // decide it, for example for a privileged process or a read-only mount.
    seastar::file file;
    try {
        file = co_await seastar::open_file_dma(
          probe,
          seastar::open_flags::wo | seastar::open_flags::create
            | seastar::open_flags::truncate);
    } catch (const std::system_error& error) {
        refuse_as_root(error, "data directory is not writable: " + directory);
    }

    std::exception_ptr failure;
    try {
        co_await file.close_checked();
        abort.check();
    } catch (...) {
        failure = std::current_exception();
    }
    // Removed even after a failed close; another probe of the same name may
    // have removed it first.
    try {
        co_await seastar::remove_file(probe);
    } catch (const std::system_error& error) {
        if (error.code() != std::errc::no_such_file_or_directory && !failure) {
            failure = std::current_exception();
        }
    } catch (...) {
        if (!failure) {
            failure = std::current_exception();
        }
    }
    if (failure) {
        std::rethrow_exception(failure);
    }
    co_await sync_directory_checked(directory);
    abort.check();
}

} // namespace kwaque::broker
