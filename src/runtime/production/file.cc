#include "src/runtime/production/file.h"

#include "src/base/invariant.h"
#include "src/runtime/directory_cursor_internal.h"
#include "src/runtime/file_error.h"
#include "src/runtime/file_error_internal.h"
#include "src/runtime/production/clocks.h"

#include <seastar/core/coroutine.hh>
#include <seastar/core/file-types.hh>
#include <seastar/core/file.hh>
#include <seastar/core/reactor.hh>
#include <seastar/core/seastar.hh>
#include <seastar/util/defer.hh>

#include <sys/statvfs.h>

#include <algorithm>
#include <cstdint>
#include <functional>
#include <memory>
#include <new>
#include <optional>
#include <string_view>
#include <system_error>
#include <utility>
#include <vector>

namespace kwaque::runtime::production {

namespace {

operation_error file_system_error(errc code) noexcept {
    return operation_error{code, operation_kind::file};
}

operation_error file_system_error_from_exception(std::exception_ptr exception) {
    try {
        std::rethrow_exception(std::move(exception));
    } catch (const kwaque::runtime::detail::file_operation_exception& error) {
        return error.error();
    } catch (const seastar::cancelled_error&) {
        return file_system_error(errc::aborted);
    } catch (const std::system_error& error) {
        return kwaque::runtime::detail::map_file_operation_error(error.code());
    }
}

seastar::open_flags native_open_flags(const file_open_options& options) {
    seastar::open_flags flags = seastar::open_flags::ro;
    switch (options.access) {
    case file_access::read_only:
        flags = seastar::open_flags::ro;
        break;
    case file_access::write_only:
        flags = seastar::open_flags::wo;
        break;
    case file_access::read_write:
        flags = seastar::open_flags::rw;
        break;
    }
    if (options.create) {
        flags |= seastar::open_flags::create;
    }
    if (options.exclusive) {
        flags |= seastar::open_flags::exclusive;
    }
    if (options.truncate) {
        flags |= seastar::open_flags::truncate;
    }
    if (options.synchronous) {
        flags |= seastar::open_flags::dsync;
    }
    return flags;
}

std::optional<file_kind>
native_file_kind(seastar::directory_entry_type type) noexcept {
    switch (type) {
    case seastar::directory_entry_type::regular:
        return file_kind::regular;
    case seastar::directory_entry_type::directory:
        return file_kind::directory;
    case seastar::directory_entry_type::unknown:
        return std::nullopt;
    case seastar::directory_entry_type::block_device:
    case seastar::directory_entry_type::char_device:
    case seastar::directory_entry_type::fifo:
    case seastar::directory_entry_type::link:
    case seastar::directory_entry_type::socket:
        return file_kind::other;
    }
    return std::nullopt;
}

} // namespace

struct directory_cursor::state final : shard_affine {
    state(
      seastar::lw_shared_ptr<runtime::detail::directory_cursor_memory> budget,
      operation_statistics_owner metrics,
      file_flight_ptr order)
      : memory(std::move(budget))
      , statistics(std::move(metrics))
      , flight(std::move(order)) {}

    ~state() {
        assert_current();
        KWAQUE_INVARIANT(
          invariant_id{"KQ-DIRECTORY-CLOSED"},
          !directory && !busy && !closing,
          "directory cursor destroyed before joined close");
    }

    seastar::future<result<directory_page>> read_page(
      directory_page_limits limits,
      seastar::semaphore_units<> reservation,
      seastar::gate::holder holder) {
        busy = true;
        // A listing is read-side: no flight.
        [[maybe_unused]] file_operation metric{statistics.get(), nullptr};
        auto idle = seastar::defer([this] noexcept { busy = false; });
        static_cast<void>(holder);
        try {
            seastar::chunked_vector<directory_entry> entries;
            std::uint64_t name_bytes = 0;
            while (!end && entries.size() < limits.maximum_entries.value()) {
                if (!lookahead) lookahead = co_await (*lister)();
                if (!lookahead) {
                    end = true;
                    break;
                }
                const auto current_name_bytes = lookahead->name.size();
                if (current_name_bytes > maximum_file_name_bytes) {
                    failed = file_system_error(errc::out_of_range);
                    co_return failure(*failed);
                }
                if (
                  current_name_bytes
                  > limits.maximum_name_bytes.value() - name_bytes) {
                    if (entries.empty())
                        co_return failure(
                          file_system_error(errc::resource_exhausted));
                    break;
                }
                auto name = file_name::make(
                  std::string_view{
                    lookahead->name.data(), lookahead->name.size()});
                if (!name) {
                    failed = name.error();
                    co_return failure(*failed);
                }
                auto kind = lookahead->type ? native_file_kind(*lookahead->type)
                                            : std::optional<file_kind>{};
                if (!kind) {
                    const auto status = co_await seastar::file_stat(
                      directory, lookahead->name, seastar::follow_symlink::no);
                    kind = native_file_kind(status.type);
                }
                if (!kind) {
                    failed = file_system_error(errc::io_failure);
                    co_return failure(*failed);
                }
                entries.push_back(
                  directory_entry{.name = std::move(*name), .kind = *kind});
                name_bytes += current_name_bytes;
                lookahead.reset();
            }
            auto listing = directory_listing::make(
              std::move(entries),
              {.maximum_entries = limits.maximum_entries,
               .maximum_name_bytes = limits.maximum_name_bytes});
            if (!listing) {
                failed = listing.error();
                co_return failure(*failed);
            }
            co_return directory_page{
              std::move(*listing), end, memory, std::move(reservation)};
        } catch (...) {
            try {
                failed = file_system_error_from_exception(
                  std::current_exception());
            } catch (...) {
                exception = std::current_exception();
                throw;
            }
            co_return failure(*failed);
        }
    }

    seastar::future<result<void>> sync_directory(seastar::gate::holder holder) {
        busy = true;
        auto idle = seastar::defer([this] noexcept { busy = false; });
        static_cast<void>(holder);
        file_operation metric{statistics.get(), flight.get()};
        try {
            co_await directory.flush();
            metric.progressed();
        } catch (...) {
            try {
                failed = file_system_error_from_exception(
                  std::current_exception());
            } catch (...) {
                exception = std::current_exception();
                throw;
            }
            co_return failure(*failed);
        }
        co_return result<void>{};
    }

    seastar::future<result<void>> drain() {
        closing = true;
        // A close is read-side: it waits for a listing held by one bad
        // sector, which ends nothing.
        [[maybe_unused]] file_operation metric{statistics.get(), nullptr};
        co_await operations.close();
        // No generator awaiter or relative stat can still borrow this frame/fd.
        lister.reset();
        lookahead.reset();
        try {
            co_await directory.close_checked();
        } catch (...) {
            if (!exception && !failed) {
                try {
                    failed = file_system_error_from_exception(
                      std::current_exception());
                } catch (...) {
                    exception = std::current_exception();
                }
            }
        }
        directory = {};
        memory = {};
        closing = false;
        if (exception) std::rethrow_exception(exception);
        if (failed) co_return failure(*failed);
        co_return result<void>{};
    }

    seastar::lw_shared_ptr<runtime::detail::directory_cursor_memory> memory;
    operation_statistics_owner statistics;
    // The order its device's operations are kept in, when one is.
    file_flight_ptr flight;
    seastar::file directory;
    std::optional<seastar::list_directory_generator_type> lister;
    std::optional<seastar::directory_entry> lookahead;
    seastar::gate operations;
    std::optional<operation_error> failed;
    std::exception_ptr exception;
    bool busy{false}, closing{false}, end{false};
};

directory_cursor::directory_cursor(std::unique_ptr<state> value) noexcept
  : state_(std::move(value)) {}
directory_cursor::directory_cursor(directory_cursor&& other) noexcept {
    if (other.state_) other.state_->assert_current();
    state_ = std::move(other.state_);
}
directory_cursor&
directory_cursor::operator=(directory_cursor&& other) noexcept {
    if (state_) state_->assert_current();
    if (other.state_) other.state_->assert_current();
    if (this != &other) state_ = std::move(other.state_);
    return *this;
}
directory_cursor::~directory_cursor() = default;

seastar::future<result<directory_page>>
directory_cursor::next(directory_page_limits limits) {
    if (!state_)
        return seastar::make_ready_future<result<directory_page>>(
          failure(file_system_error(errc::closed)));
    auto& state = *state_;
    state.assert_current();
    auto reject = [&state](operation_error error) {
        state.statistics.get().reject();
        return seastar::make_ready_future<result<directory_page>>(
          failure(std::move(error)));
    };
    if (auto valid = limits.validate(); !valid) return reject(valid.error());
    if (!state.directory || state.closing)
        return reject(file_system_error(errc::closed));
    if (state.exception)
        return seastar::make_exception_future<result<directory_page>>(
          state.exception);
    if (state.failed) return reject(*state.failed);
    auto reservation = seastar::try_get_units(state.memory->page, 1);
    if (state.busy || !reservation)
        return reject(make_file_error(
          errc::queue_full, file_failure_detail::admission_not_dispatched));
    // The first page takes the cursor's listing slot, kept until the cursor
    // and every page it returned are gone.
    if (state.memory->handle.count() == 0) {
        auto slot = seastar::try_get_units(*state.memory->pool, 1);
        if (!slot)
            return reject(make_file_error(
              errc::queue_full, file_failure_detail::admission_not_dispatched));
        state.memory->handle = std::move(*slot);
    }
    auto holder = state.operations.hold();
    return state.read_page(limits, std::move(*reservation), std::move(holder));
}

seastar::future<result<void>> directory_cursor::sync() {
    if (!state_)
        return seastar::make_ready_future<result<void>>(
          failure(file_system_error(errc::closed)));
    auto& state = *state_;
    state.assert_current();
    auto reject = [&state](operation_error error) {
        state.statistics.get().reject();
        return seastar::make_ready_future<result<void>>(
          failure(std::move(error)));
    };
    if (!state.directory || state.closing)
        return reject(file_system_error(errc::closed));
    if (state.exception)
        return seastar::make_exception_future<result<void>>(state.exception);
    if (state.failed) return reject(*state.failed);
    if (state.busy)
        return reject(make_file_error(
          errc::queue_full, file_failure_detail::admission_not_dispatched));
    return state.sync_directory(state.operations.hold());
}

seastar::future<result<void>> directory_cursor::close() {
    if (!state_)
        return seastar::make_ready_future<result<void>>(result<void>{});
    auto& state = *state_;
    state.assert_current();
    if (state.closing)
        return seastar::make_ready_future<result<void>>(failure(make_file_error(
          errc::queue_full, file_failure_detail::admission_not_dispatched)));
    if (!state.directory) {
        if (state.exception)
            return seastar::make_exception_future<result<void>>(
              state.exception);
        return seastar::make_ready_future<result<void>>(
          state.failed ? result<void>{failure(*state.failed)} : result<void>{});
    }
    return state.drain();
}

seastar::future<result<directory_cursor>>
file_system::open_directory(file_path path) {
    assert_current();
    [[maybe_unused]] auto metric = admit_read();
    // Opening takes no listing slot: an open directory is a descriptor bounded
    // by its holder's handle credits.
    auto memory
      = seastar::make_lw_shared<runtime::detail::directory_cursor_memory>(
        cursor_slots_);
    auto state = std::make_unique<directory_cursor::state>(
      std::move(memory), statistics_owner_, flights_.under(path.value()));
    std::exception_ptr exception;
    try {
        state->directory = co_await seastar::open_directory(path.value());
        opened();
        state->lister.emplace(state->directory.experimental_list_directory());
    } catch (...) {
        exception = std::current_exception();
    }
    if (exception) {
        if (state->directory) {
            try {
                co_await state->directory.close_checked();
            } catch (...) {
                // Construction failed first; cleanup must not replace it.
            }
            state->directory = {};
        }
        auto error = file_system_error_from_exception(exception);
        open_refused(error);
        co_return failure(std::move(error));
    }
    co_return directory_cursor{std::move(state)};
}

seastar::future<result<file>>
file_system::open(file_path path, file_open_options options) {
    assert_current();
    if (auto valid = options.validate(); !valid) {
        statistics_->reject();
        co_return failure(valid.error());
    }
    // Only an open that creates or truncates writes.
    [[maybe_unused]] auto metric = options.create || options.truncate
                                     ? admit(path)
                                     : admit_read();
    try {
        seastar::file_open_options native_options;
        native_options.create_permissions
          = static_cast<seastar::file_permissions>(options.permissions);
        native_options.durable = true;
        auto native = co_await seastar::open_file_dma(
          path.value(), native_open_flags(options), native_options);
        opened();
        co_return file{
          std::move(native),
          file_io_limits{},
          statistics_owner_,
          flights_.under(path.value())};
    } catch (const std::bad_alloc&) {
        throw;
    } catch (...) {
        auto error = file_system_error_from_exception(std::current_exception());
        open_refused(error);
        co_return failure(std::move(error));
    }
}

seastar::future<result<bool>> file_system::exists(file_path path) {
    assert_current();
    [[maybe_unused]] auto metric = admit_read();
    try {
        co_return co_await seastar::file_exists(path.value());
    } catch (const std::bad_alloc&) {
        throw;
    } catch (...) {
        co_return failure(
          file_system_error_from_exception(std::current_exception()));
    }
}

seastar::future<result<file_status>> file_system::stat(file_path path) {
    assert_current();
    [[maybe_unused]] auto metric = admit_read();
    try {
        const auto native = co_await seastar::file_stat(
          path.value(), seastar::follow_symlink::no);
        const auto kind = native_file_kind(native.type);
        if (!kind) {
            co_return failure(file_system_error(errc::io_failure));
        }
        co_return file_status{
          .kind = *kind,
          .size = byte_count{native.size},
          .device = native.device_id,
          .inode = native.inode_number,
          .allocated = byte_count{native.allocated_size}};
    } catch (const std::bad_alloc&) {
        throw;
    } catch (...) {
        co_return failure(
          file_system_error_from_exception(std::current_exception()));
    }
}

void file_system::open_refused(const operation_error& error) noexcept {
    if (
      !descriptor_short_since_
      && file_detail(error) == file_failure_detail::descriptor_limit)
        descriptor_short_since_ = monotonic_clock::now();
}

bool file_system::device_queue(std::uint64_t device) const noexcept {
    assert_current();
    return seastar::engine().try_get_io_queue(static_cast<dev_t>(device))
           != nullptr;
}

seastar::future<result<file_system_space>> file_system::space(file_path path) {
    assert_current();
    [[maybe_unused]] auto metric = admit_read();
    try {
        const auto native = co_await seastar::engine().statvfs(path.value());
        co_return file_system_space::from_blocks(
          native.f_frsize,
          native.f_blocks,
          native.f_bfree,
          native.f_bavail,
          (native.f_flag & ST_RDONLY) != 0,
          native.f_files,
          native.f_favail);
    } catch (const std::bad_alloc&) {
        throw;
    } catch (...) {
        co_return failure(
          file_system_error_from_exception(std::current_exception()));
    }
}

seastar::future<seastar::file>
file_system::open_clocked(const file_path& path) {
    try {
        auto directory = co_await seastar::open_directory(path.value());
        opened();
        co_return directory;
    } catch (...) {
        open_refused(
          file_system_error_from_exception(std::current_exception()));
        throw;
    }
}

seastar::future<result<directory_listing>>
file_system::list(file_path path, directory_listing_limits limits) {
    assert_current();
    if (auto valid = limits.validate(); !valid) {
        statistics_->reject();
        co_return failure(valid.error());
    }
    [[maybe_unused]] auto metric = admit_read();

    seastar::file directory;
    seastar::chunked_vector<directory_entry> entries;
    std::optional<operation_error> rejected;
    std::optional<operation_error> operational_failure;
    std::exception_ptr exception;
    auto record_failure = [&](std::exception_ptr failure) noexcept {
        try {
            auto error = file_system_error_from_exception(failure);
            if (!operational_failure) {
                operational_failure = std::move(error);
            }
        } catch (...) {
            if (!exception) {
                exception = std::current_exception();
            }
        }
    };
    try {
        directory = co_await open_clocked(path);
        std::uint64_t name_bytes = 0;
        {
            auto lister = directory.experimental_list_directory();
            while (auto native = co_await lister()) {
                if (entries.size() == limits.maximum_entries.value()) {
                    rejected = file_system_error(errc::resource_exhausted);
                    break;
                }
                const auto current_name_bytes = static_cast<std::uint64_t>(
                  native->name.size());
                if (current_name_bytes > maximum_file_name_bytes) {
                    rejected = file_system_error(errc::out_of_range);
                    break;
                }
                if (
                  current_name_bytes
                  > limits.maximum_name_bytes.value() - name_bytes) {
                    rejected = file_system_error(errc::resource_exhausted);
                    break;
                }

                auto name = file_name::make(
                  std::string_view{native->name.data(), native->name.size()});
                if (!name) {
                    rejected = name.error();
                    break;
                }

                auto kind = native->type ? native_file_kind(*native->type)
                                         : std::optional<file_kind>{};
                if (!kind) {
                    const auto status = co_await seastar::file_stat(
                      directory, native->name, seastar::follow_symlink::no);
                    kind = native_file_kind(status.type);
                }
                if (!kind) {
                    rejected = file_system_error(errc::io_failure);
                    break;
                }

                name_bytes += current_name_bytes;
                entries.push_back(
                  directory_entry{
                    .name = std::move(*name),
                    .kind = *kind,
                  });
            }
        }
    } catch (...) {
        record_failure(std::current_exception());
    }

    if (directory) {
        try {
            co_await directory.close_checked();
        } catch (...) {
            // A refused listing failed first.
            if (!rejected) record_failure(std::current_exception());
        }
    }
    if (exception) {
        std::rethrow_exception(exception);
    }
    if (operational_failure) {
        co_return failure(std::move(*operational_failure));
    }
    if (rejected) {
        co_return failure(std::move(*rejected));
    }
    co_return directory_listing::make(std::move(entries), limits);
}

seastar::future<result<void>> file_system::create_directories(file_path path) {
    assert_current();
    // The walk reads: only what it creates is in its device's flight.
    [[maybe_unused]] auto metric = admit_read();
    try {
        // Every prefix that ends at a component, shortest first. A relative
        // path starts at the working directory, which exists.
        const std::string_view value = path.value();
        std::vector<std::string_view> prefixes;
        for (std::size_t at = 0; at < value.size();) {
            const auto next = value.find('/', at);
            const auto end = next == std::string_view::npos ? value.size()
                                                            : next;
            if (end != at) prefixes.push_back(value.substr(0, end));
            at = end + 1;
        }
        // The deepest prefix that exists; every later one is missing.
        auto present = prefixes.size();
        for (; present != 0; --present) {
            const auto type = co_await seastar::file_type(
              prefixes[present - 1]);
            if (!type) continue;
            if (*type != seastar::directory_entry_type::directory)
                co_return failure(make_file_error(
                  errc::not_a_directory, file_failure_detail::unknown));
            break;
        }
        // Creation only: a new entry is durable once the caller syncs its
        // directory. Seastar's recursive_touch_directory also syncs every
        // existing ancestor.
        if (present != prefixes.size()) {
            const file_flight::entry creating{flights_.under(value).get()};
            for (auto next = present; next < prefixes.size(); ++next)
                co_await seastar::touch_directory(prefixes[next]);
        }
        co_return result<void>{};
    } catch (const std::bad_alloc&) {
        throw;
    } catch (...) {
        co_return failure(
          file_system_error_from_exception(std::current_exception()));
    }
}

seastar::future<result<void>> file_system::remove_file(file_path path) {
    assert_current();
    [[maybe_unused]] auto metric = admit(path);
    try {
        co_await seastar::unlink_file(path.value());
        co_return result<void>{};
    } catch (const std::bad_alloc&) {
        throw;
    } catch (...) {
        co_return failure(
          file_system_error_from_exception(std::current_exception()));
    }
}

verified_directories::verified_directories()
  : groups_(std::make_unique<std::array<group, sets>>()) {}

namespace {
std::size_t verified_set(std::string_view path, std::size_t sets) noexcept {
    return std::hash<std::string_view>{}(path) % sets;
}
} // namespace

bool verified_directories::contains(std::string_view path) const noexcept {
    if (path.empty() || path.size() > longest) return false;
    const auto& group = (*groups_)[verified_set(path, sets)];
    return std::any_of(
      group.entries.begin(), group.entries.end(), [path](const entry& held) {
          return std::string_view{held.path.data(), held.length} == path;
      });
}

void verified_directories::insert(std::string_view path) noexcept {
    if (path.empty() || path.size() > longest || contains(path)) return;
    auto& group = (*groups_)[verified_set(path, sets)];
    auto& held = group.entries[group.next];
    group.next = static_cast<std::uint8_t>((group.next + 1) % ways);
    held.length = static_cast<std::uint16_t>(path.size());
    std::copy(path.begin(), path.end(), held.path.begin());
}

void verified_directories::forget(std::string_view path) noexcept {
    for (auto& group : *groups_)
        for (auto& held : group.entries) {
            const std::string_view value{held.path.data(), held.length};
            if (
              held.length != 0 && value.starts_with(path)
              && (value.size() == path.size() || path.ends_with('/')
                  || value[path.size()] == '/'))
                held.length = 0;
        }
}

seastar::future<result<void>> file_system::remove_directory(file_path path) {
    assert_current();
    verified_.forget(path.value());
    [[maybe_unused]] auto metric = admit(path);
    try {
        co_await seastar::remove_directory(path.value());
        co_return result<void>{};
    } catch (...) {
        co_return failure(
          file_system_error_from_exception(std::current_exception()));
    }
}

seastar::future<result<void>> file_system::rename(
  file_path source, file_path destination, file_rename_policy policy) {
    assert_current();
    verified_.forget(source.value());
    verified_.forget(destination.value());
    [[maybe_unused]] auto metric = admit(source);
    try {
        if (
          policy != file_rename_policy::replace
          && policy != file_rename_policy::no_replace)
            co_return failure(make_file_error(
              errc::invalid_argument,
              file_failure_detail::admission_not_dispatched));
        co_await seastar::rename_file(
          source.value(),
          destination.value(),
          policy == file_rename_policy::no_replace
            ? seastar::rename_flags::noreplace
            : seastar::rename_flags::none);
        co_return result<void>{};
    } catch (const std::bad_alloc&) {
        throw;
    } catch (...) {
        co_return failure(
          file_system_error_from_exception(std::current_exception()));
    }
}

seastar::future<result<void>> file_system::sync_directory(file_path path) {
    assert_current();
    auto metric = admit(path);
    first_failure failed;
    seastar::file directory;
    const auto remember = [&failed](std::exception_ptr exception) {
        if (failed.failed()) return;
        try {
            failed.observe(file_system_error_from_exception(exception));
        } catch (...) {
            failed.observe(std::current_exception());
        }
    };
    try {
        directory = co_await open_clocked(path);
        co_await directory.flush();
        metric.progressed();
    } catch (...) {
        remember(std::current_exception());
    }
    // Closed after a failed flush too.
    if (directory) {
        try {
            co_await directory.close_checked();
        } catch (...) {
            remember(std::current_exception());
        }
    }
    co_return failed.outcome();
}

} // namespace kwaque::runtime::production
