#include "src/broker/storage_directories.h"

#include "src/base/error.h"
#include "src/broker/off_shard_call.h"
#include "src/runtime/file_error.h"
#include "src/runtime/file_error_internal.h"
#include "src/storage/device_placement.h"
#include "src/storage/local_paths.h"

#include <seastar/core/coroutine.hh>
#include <seastar/core/file.hh>
#include <seastar/core/seastar.hh>

#include <cerrno>
#include <filesystem>
#include <memory>
#include <optional>
#include <string>
#include <system_error>
#include <utility>

namespace kwaque::broker {

runtime::result<runtime::file_path>
device_root(const std::filesystem::path& configured) {
    std::error_code error;
    const auto absolute = std::filesystem::absolute(configured, error);
    if (error)
        return runtime::failure(
          runtime::operation_error{
            errc::invalid_argument, runtime::operation_kind::file});
    auto normal = absolute.lexically_normal().native();
    while (normal.size() > 1 && normal.back() == '/')
        normal.pop_back();
    return runtime::file_path::make(normal);
}

std::optional<std::pair<std::size_t, std::size_t>>
overlapping_roots(std::span<const runtime::file_path> roots) noexcept {
    for (std::size_t i = 0; i < roots.size(); ++i)
        for (std::size_t j = 0; j < i; ++j)
            if (
              runtime::path_covers(roots[i].value(), roots[j].value())
              || runtime::path_covers(roots[j].value(), roots[i].value()))
                return std::pair{j, i};
    return std::nullopt;
}

namespace {
runtime::operation_error wrong() {
    return runtime::operation_error{
      errc::wrong_context, runtime::operation_kind::file};
}
runtime::operation_error gone() {
    constexpr auto detail = runtime::file_failure_detail::device_gone;
    return runtime::make_file_error(runtime::file_failure_code(detail), detail);
}
// The status of `path`, not following links, as a result.
seastar::future<runtime::result<seastar::stat_data>> stat_of(std::string path) {
    try {
        co_return co_await seastar::file_stat(
          std::move(path), seastar::follow_symlink::no);
    } catch (const std::system_error& error) {
        co_return runtime::failure(
          runtime::detail::map_file_operation_error(error.code()));
    }
}
// Whether the spec's root is the directory it names, through no link, and
// holds its marker; or the call that failed. The host checks read the root
// before this, so a part of its path that is not there now went with its
// device.
seastar::future<std::optional<device_lock_failure>>
check_directory(const device_lock_spec& spec) {
    const auto& root = spec.root.value();
    std::size_t end = 1;
    for (;;) {
        const auto stated = co_await stat_of(root.substr(0, end));
        if (!stated)
            co_return device_lock_failure{
              start_call::root,
              stated.error().code() == errc::not_found ? gone()
                                                       : stated.error()};
        if (
          stated->type != seastar::directory_entry_type::directory
          || (end == root.size() && (stated->device_id != spec.directory.device || stated->inode_number != spec.directory.inode)))
            co_return device_lock_failure{start_call::root, wrong()};
        if (end == root.size()) break;
        const auto next = root.find('/', end + 1);
        end = next == std::string::npos ? root.size() : next;
    }
    if (spec.mount_marker) {
        const auto marker = storage::local_child_path(
          spec.root, *spec.mount_marker);
        if (!marker)
            co_return device_lock_failure{
              start_call::mount_marker, marker.error()};
        const auto stated = co_await stat_of(marker->value());
        if (!stated)
            co_return device_lock_failure{
              start_call::mount_marker, stated.error()};
        if (
          stated->type != seastar::directory_entry_type::regular
          || stated->device_id != spec.directory.device)
            co_return device_lock_failure{start_call::mount_marker, wrong()};
    }
    co_return std::nullopt;
}
// What the attempt failed with, as a file's error; nothing when it holds the
// lock.
std::optional<runtime::operation_error>
pid_file_error(const pid_file_attempt& attempt) {
    switch (attempt.failed()) {
    case pid_file_attempt::failure::none:
        return std::nullopt;
    case pid_file_attempt::failure::system:
        // A link where the file belongs.
        if (attempt.error() == ELOOP) return wrong();
        return runtime::detail::map_file_operation_error(
          std::error_code{attempt.error(), std::generic_category()});
    case pid_file_attempt::failure::locked:
    case pid_file_attempt::failure::not_regular:
    case pid_file_attempt::failure::hard_linked:
    case pid_file_attempt::failure::replaced:
        return wrong();
    }
    return wrong();
}
} // namespace

seastar::future<device_locks> storage_directories::lock(
  std::span<const device_lock_spec> specs,
  std::span<const pid_file* const> borrowed,
  seastar::abort_source* abort) {
    device_locks output;
    output.failed.resize(specs.size());
    output.unlocked.resize(specs.size());
    // The whole device set before even a broker-owned PID file changes.
    bool only_devices = true;
    for (std::size_t i = 0; i < specs.size(); ++i) {
        output.failed[i] = co_await check_directory(specs[i]);
        if (const auto& failed = output.failed[i])
            only_devices = only_devices && storage::fails_device(failed->error);
    }
    if (!only_devices) co_return output;
    auto made = std::unique_ptr<storage_directories>{new storage_directories};
    made->entries_.reserve(specs.size());
    for (std::size_t i = 0; i < specs.size(); ++i) {
        auto& failed = output.failed[i];
        if (failed) continue;
        entry locking{specs[i], {}, nullptr};
        const auto path = std::filesystem::path{specs[i].root.value()}
                          / std::string{storage::local_pid_file_name};
        // The lock it borrows is the same file, however either path names
        // it: a relative or aliased data directory names it differently.
        if (const auto stated = co_await stat_of(path.string()))
            for (const auto* existing : borrowed)
                if (
                  existing != nullptr
                  && existing->identity()
                       == pid_file_identity{
                         stated->device_id, stated->inode_number})
                    locking.lock = existing;
        if (locking.lock == nullptr) {
            off_shard_call<pid_file_attempt> attempt{path};
            co_await attempt.run(abort);
            if (attempt->failed() == pid_file_attempt::failure::locked)
                throw pid_file_locked(path);
            if (const auto error = pid_file_error(*attempt)) {
                // A file system with no room for the file gives no lock
                // there: the device is held by its root and marker alone,
                // which every validate() checks as for any other.
                if (storage::refuses_space(*error)) {
                    output.unlocked[i] = *error;
                    made->entries_.push_back(std::move(locking));
                } else {
                    failed = device_lock_failure{start_call::lock, *error};
                }
                continue;
            }
            locking.owned = std::make_unique<pid_file>(path, *attempt);
            locking.lock = locking.owned.get();
        }
        if (const auto checked = co_await made->check_locked(locking); !checked)
            failed = device_lock_failure{start_call::lock, checked.error()};
        else
            made->entries_.push_back(std::move(locking));
    }
    output.held = std::move(made);
    co_return output;
}
seastar::future<runtime::result<void>>
storage_directories::validate(const storage::local_device_spec& spec) {
    for (const auto& entry : entries_) {
        if (entry.spec.root != spec.root) continue;
        if (
          entry.spec.directory != spec.directory
          || entry.spec.mount_marker != spec.mount_marker)
            break;
        co_return co_await check_locked(entry);
    }
    co_return runtime::failure(wrong());
}
void storage_directories::keep_files() noexcept {
    for (const auto& entry : entries_)
        if (entry.owned) entry.owned->keep();
}
seastar::future<runtime::result<void>>
storage_directories::check_locked(const entry& entry) const {
    // What is no longer there, or no longer what was locked, went with its
    // device; what cannot be read failed as it says.
    const auto answered = [](const runtime::operation_error& error) {
        return runtime::failure(
          error.code() == errc::not_found || error.code() == errc::wrong_context
            ? gone()
            : error);
    };
    if (const auto failed = co_await check_directory(entry.spec))
        co_return answered(failed->error);
    if (entry.lock == nullptr) co_return runtime::result<void>{};
    const auto stated = co_await stat_of(entry.lock->path().string());
    if (!stated) co_return answered(stated.error());
    if (
      stated->type != seastar::directory_entry_type::regular
      || pid_file_identity{stated->device_id, stated->inode_number}
           != entry.lock->identity())
        co_return answered(wrong());
    co_return runtime::result<void>{};
}
} // namespace kwaque::broker
